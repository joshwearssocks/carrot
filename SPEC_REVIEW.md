# Specification review — comprehensiveness, consistency, and design options

Companion to `FINDINGS.md`. This reviews the three specifications *as specifications*,
against the stated goals (lightweight, many-to-many, maximum-latency QoS, always-on
observability, embedded-friendly, no allocator/OS), and answers the feedback-channel
question (multicast ACKs vs. per-participant TCP).

Verdict: the overall architecture is coherent and the fixed-buffer/transport-boundary
design is genuinely good. But the spec has one **architectural inconsistency at its core**
(ACK-driven recovery assumes unicast while the headline goal is many-to-many), a set of
**normative holes** (timer ownership, session restart, duplicate-window sizing, trust
model) that the implementation has each filled differently or not at all, and several
**dead or malformed features**. Optimizations are listed at the end, including the
recommended answer to the TCP question: unicast UDP feedback before TCP.

## 0. Resolutions log

Walkthrough decisions are recorded here as they are agreed, for transcription into the
specifications (every spec change requires human review per AGENTS.md; each resolution
below needs a P model update as well).

**Standing P-verification obligation (agreed 2026-02-07):** every resolution must be
fully modeled in the P reference (`models/PSrc/`) with comprehensive positive and
negative scenarios from multiple angles — including boundary, wrap, multi-participant,
and adversarial-interleavings — before any Rust implementation changes begin, per
AGENTS.md. Each resolution below either enumerates its P scenario matrix or will gain
one during its walkthrough, and `requirements.csv` gains matching `REQ-*` rows.

### R1 — Recovery model split by observability mode (resolves §1; resolves F14; drives transport feedback design)

**Status: agreed 2026-02-07.** Spec revision + P model pending.

- **Reliable operation (TX/hybrid + retry preset): per-receiver (N-participant)
  accounting is mandatory before clearing retained buffers.** The sender maintains a
  bounded receiver table keyed by acknowledging-receiver participant ID, holding each
  receiver's cumulative ACK watermark. A retained frame is released only when every
  tracked receiver's watermark is at or past that frame's sequence. "Retries until ACK"
  becomes "retries until acknowledged by every tracked receiver."
- **Feedback for these modes is unicast on the Ethernet/UDP profile.** ACK/NACK frames
  travel receiver→sender directly (`FEEDBACK_MODE=UNICAST`), using the
  participant→transport-address mapping learned passively from the source address of the
  sender's data frames (§2.2 already grants this hook). **No core wire-format change is
  required** — ACK frames are already addressed by participant ID.
- **RX observability mode: NACK-driven many-to-many stays on the bus, unaccounted.**
  Retransmissions go to the group, duplicates are free, the retry cache is bounded and
  best-effort, and RX mode makes no delivery or recovery promises beyond observability.
  This is written down normatively so nobody reads RX retry as a reliability mechanism.
- **Retransmission addressing is an implementation option:** recovery correctness comes
  from the per-receiver release rule, not from retransmit addressing. A sender in a
  unicast-feedback mode MAY unicast a retransmission to only the requesting receiver(s)
  or MAY resend to the group.
- **Observability aggregation becomes well-defined:** `tx_unconfirmed` = max across
  tracked receivers of (queued − watermark); per-receiver counters are exposed in the
  `ObservabilityStats` snapshot.
- **TCP feedback** remains a documented future profile for WAN-class links only.

Consequences to draft into the specs: core §7 matrix TX/Hybrid rows rewritten around
per-receiver watermarks; new receiver-set section; new config value for max tracked
receivers; UDP profile gains `FEEDBACK_MODE` and mapping rules; conformance scenarios
for multi-receiver release and for a receiver joining mid-test.

Two open sub-questions for the spec edit:

1. **Receiver-set membership.** Recommendation: implicit join — a receiver enters the
   tracked set on its first ACK/NACK for that sender, plus explicit interest via
   discovery announcements; bounded table with an overflow policy that must notify the
   application (overflow silently weakening the reliable contract is unacceptable).
2. **Silent-receiver eviction.** A tracked receiver that stops feeding back blocks
   release forever. Recommendation: no automatic eviction (preserves the preset's
   semantics; the spec already concedes a reliable sender can wait forever), but the
   core MUST emit a receiver-liveness event after an application-configured timeout so
   the embedding application — not the protocol — decides whether to drop the receiver
   from the set and accept the weakened guarantee.

### R2 — Gap declaration semantics and the core timer contract (resolves F2, F9; closes SR§2.1; supersedes the F2 test expectations)

**Status: agreed 2026-02-07 (Option B + holdoff).** Spec revision + P model pending.
Clauses are tagged **[core]** / **[UDP profile]** so nothing transport- or
language-specific enters the core specification.

1. **[core] Unified timer contract.** The core exposes a single time-driven entry point
   (`poll(now)`, absorbing `retry_due`, reorder timeouts, message/reassembly timeouts,
   and discovery periods). The integrator MUST call it once per receive batch and at
   least once per configured poll-interval bound = `min(retry_period,
   reorder_timeout, discovery_retry_period)`. The spec states what is guaranteed per
   poll cadence and what degrades if the integrator polls slower. This makes every
   time-dependent normative rule in the spec actually reachable.
2. **[core] Gap declaration.** A gap is declared when the reorder window overflows or
   when `REORDER_TIMEOUT` expires without the missing frames arriving — per the existing
   §7.1 text, which becomes enforceable via clause 1. Benign in-window reordering
   emits no loss report and no gap event. One loss report per declared range; an
   unresolved range may be re-declared at most once per `REORDER_TIMEOUT`. A pending
   re-declaration is cancelled when a retransmission covering the range is received.
   The existing Rust test expectation (NACK at first out-of-order frame) is updated to
   match.
3. **[core] NACK report delay (holdoff), RX strategy only.** New config
   `NACK_REPORT_DELAY_US`, default `100`. Applies only to loss reports emitted under
   the RX strategy (shared group recovery, where one retransmission can serve every
   receiver and loss reports are group-visible). A receiver delays its report by a
   uniform-random value in `[0, effective_delay_max]`, where
   `effective_delay_max = min(NACK_REPORT_DELAY_US, LATENCY_DEADLINE ×
   NACK_DELAY_DEADLINE_FRACTION)`, with `NACK_DELAY_DEADLINE_FRACTION` defaulting to
   10 %. If a retransmission covering the declared range is received during the delay,
   the report is cancelled. TX/hybrid gap reports are emitted immediately: under R1
   they are per-receiver recovery requests, so delaying them adds latency without
   suppression benefit.
   - Rationale note: at LAN RTTs the holdoff guarantees storm *spreading*, not full
     suppression; the cancel-on-retransmit and re-declaration rules of clause 2 provide
     suppression beyond one round trip. RTT-adaptive tuning is explicitly out of scope
     for v0.3 (state + nondeterminism against a best-effort benefit).
   - The random source is application-supplied (ties into the D6 entropy decision); no
     core-owned entropy requirement is introduced.
4. **[core] Fragments beyond the window.** The window-overflow "declare and advance"
   path applies to fragments as well as unfragmented frames: when an arriving chunk
   lies beyond the reorder window, the core declares the gap, reports the in-flight
   assembly as incomplete (`MESSAGE_TIMEOUT` no longer required to unstick it), resets
   assembly state, and advances `expected`. No repeated gap reports for the same
   stale range (clause 2 bounds it).

### R3 — Retry pacing: one fast retransmit, then a strict floor (resolves F6)

**Status: agreed 2026-02-07 (Option B).** Spec revision + P model pending. **[core]**

- A loss report for an unacknowledged frame that has **never been retransmitted**
  (original sent) MAY trigger one immediate retransmission — a *fast retransmission*
  — exempt from the `RETRY_PERIOD` spacing floor. It sets `TX_RETRY`, increments the
  retry ordinal, and counts against `TOTAL_RETRIES` like any retry.
- **All** subsequent retransmissions of that frame, regardless of trigger (loss report
  or expiry), MUST be separated by at least `RETRY_PERIOD`. A second loss report for
  the same frame cannot purchase a second spacing exemption.
- Interaction notes recorded for the spec edit: R2 dedup bounds how often reports
  arrive; R3 bounds how fast a frame may be resent (≤ 2× per `RETRY_PERIOD` worst
  case); R1's per-receiver watermarks determine what is still eligible. `retry_due`
  semantics fold into the unified `poll(now)` from R2.
- Options rejected: A (strict floor for all triggers — costs up to one `RETRY_PERIOD`
  of recovery latency on every first loss, hostile to the latency-QoS goal) and C
  (separate `FAST_RETRY_PERIOD` config — a third timing knob that reintroduces the
  amplification question).

### R4 — Duplicate recognition: half-space rule, bounded history, release-assisting ACKs (resolves F7, SR§2.3; amends §7.4)

**Status: agreed 2026-02-07 (Option A + cumulative-ACK bonus).** Spec revision + P model pending. **[core]**

- **Never-deliver rule (no history required):** a valid-CRC frame whose sequence lies
  in the backward half-space of the receiver's `expected` (older than `expected`,
  within half the sequence space) MUST NOT be delivered as a new sequence, regardless
  of delivered-history contents. CRC-invalid frames are never ACKed (unchanged).
- **Release-assist ACKs:** such frames MUST be acknowledged so a sender's retained
  buffer can be released when the receiver holds the frame but the original ACK was
  lost:
  - TX strategy: frame ACK for that sequence (as §7.4 states today).
  - Hybrid strategy (and any R1 unicast-feedback mode): cumulative ACK at
    `expected − 1`. This is honest under watermark semantics — everything below
    `expected` is done with (delivered or permanently abandoned) — and releases a
    backlog of lost-ACK entries in one frame.
  - RX strategy: silent discard (RX has no positive ACK; unchanged).
- **History and its sizing rule:** a bounded delivered-history remains, and is needed
  only to distinguish "already delivered" from "permanently skipped, arrived late"
  under stale policy `ALL`. Normative minimum: history span ≥ `RETRY_WINDOW +
  REORDER_WINDOW + margin`. Below the minimum, late-arrival classification under `ALL`
  is explicitly unspecified; the ACK/release behavior above is NOT history-dependent.
  The spec defines behavior only; a sliding scoreboard bitmap is a conforming
  implementation strategy.
- **Late classification unchanged otherwise:** a backward-half-space frame is counted
  as duplicate-or-late; policy `ALL` may deliver it as late data at most once, never
  as a new sequence number.

#### R4 P-model obligations (comprehensive modeling and testing in P before Rust changes)

Per the standing rule (§0 preamble), the P model (`CoreNode.p`) and
`requirements.csv` gain a `REQ-DUP-*` family with at least these scenario angles:

1. Duplicate of a recently delivered frame — TX, hybrid, RX strategies (ACK shape per
   strategy; no re-delivery; correct counters).
2. Duplicate evicted from delivered-history but in the backward half-space — F7
   regression: TX frame-ACK and hybrid cumulative ACK still release the reliable
   sender (reliable no-progress monitor must pass).
3. Hybrid duplicate → cumulative ACK at `expected − 1` releases multiple unacked
   entries; per-receiver R1 accounting shows no double count.
4. Permanently-skipped frame arriving late under `DROP`, `ALL`, `LATEST`: delivery,
   single-delivery-once-under-ALL, and supersession behavior, including interaction
   with R2's window-overflow advance path.
5. Boundary arithmetic at the half-space edges (`expected ± 1`, `expected ± 32767`)
   across the 65535→0 wrap with `SEQUENCE_ROLLOVER` semantics.
6. Duplicate hitting the pending/reorder buffer (seq ≥ `expected`) — not
   double-buffered, ACKed per strategy.
7. CRC-invalid duplicate — error path only, no ACK (sender must keep retrying).
8. Same sequence numbers from two different senders classified independently
   (many-to-many).
9. Sizing-bound tightness: positive scenarios at the minimum history size must be
   classification-exact; a negative scenario below minimum demonstrates the
   documented `ALL`-policy ambiguity is real (documents why the bound exists).
10. R1 interaction: watermark monotonicity — a duplicate-triggered cumulative ACK
    never moves a receiver watermark backwards and never releases a frame another
    tracked receiver still needs (safety monitor).

New/updated monitors: no-duplicate-delivery (per sender, per sequence),
reliable-progress (no permanent stall when every frame reached every receiver),
watermark-monotonic.

### R5 — Session identity via sticky epoch bit + precise reset rules (resolves SR§2.2; reworks §5.2/§5.3; gate for F12 investigation)

**Status: agreed 2026-02-07, with user clarification. P GATE PASSED 2026-07-27:
modeled and proven in P (see §8 P-model results); the half-space/epoch scenario
matrix below runs green.**
**[core]**

1. **`SEQUENCE_ROLLOVER` semantics (sticky, per-frame).** The flag is `0` throughout
   a sender instance's first epoch and `1` on every frame of every subsequent epoch —
   i.e. "this instance is past its first epoch". It is set on all frames once the
   sequence has wrapped (not only the wrap frame), is preserved unchanged by retries,
   and returns to `0` only when the sender instance resets (new session or
   `initial_sequence` restart). `initial_wrapped=true` starts an instance with the bit
   already set (resumed-session use); modeled explicitly. A conforming sender's bit
   never transitions 1→0 within an instance.
2. **Receiver state is `(epoch_bit, expected)`.** Receivers MUST use the bit (new
   normative role — previously advisory):
   - bit `1→0` observed for an origin ⇒ definite new instance ⇒ MUST reset all slot
     state for that origin (`expected`, pending, assembly, duplicate history).
   - bit `0→1` ⇒ wrap of a continuing instance ⇒ shift epoch, continue.
   - bit unchanged, forward half-space ⇒ normal advance (wrap continuation included).
   - bit unchanged, backward half-space ⇒ R4 duplicate/late handling.
3. **Consecutive-run rule (same-sticky-state restart, the bit's blind spot).** Two or
   more consecutive non-retry data frames advancing forward within the backward
   half-space of `expected` ⇒ MUST treat as a new instance and reset the slot.
   `TX_RETRY` frames are exempt, so normal retransmission cannot drive the detector.
   Sound because a conforming sender's sequence is monotonic: an advancing run at
   already-accounted-for sequences can only mean stale receiver state.
4. **`ID_ESTABLISHED` for an origin ⇒ slot reset** (normative redundancy for the
   lost-first-frame case).
5. **No `NEW_SESSION` bit** — withdrawn; the existing flag earns the semantics (§15).
6. **Known corners (documented in spec, covered by P, not hidden):** double wrap during
   receiver silence reads as continuation (harmless post-idle reset); a restarted
   instance that wraps before the receiver ever saw it is indistinguishable from a
   wrap; replayed old streams can hijack receiver slots under the K=2 rule → trusted-
   link caveat (ties to D7); duplicate/release ACKs are only emitted when the frame's
   bit matches the tracked bit (stale-instance frames are discarded silently, so an
   old instance can never release a new instance's buffers).

#### R5 P-model obligations (completion gate — half-space behavior is subtler than the
rest of the spec and must be proven before this is considered done)

- Transition matrix sweep: `epoch_bit ∈ {0,1}` × frame position (before wrap, wrap
  boundary ±1, after wrap) × receiver state (fresh, mid-window, post-advance-past-gap,
  idle-across-wrap, idle-across-double-wrap) × `initial_sequence`/`initial_wrapped`
  configurations.
- Restart matrix: restart in first epoch, restart after N wraps (N=1,2), restart while
  receiver holds pending/reassembly, restart with ID reuse, restart with receiver
  mid-assembly, receiver restart vs sender restart.
- K=2 detector: positive detection latency ≤ K+1 frames (blackhole-freedom monitor:
  a restarted sender's in-window frames are delivered, never ACK-discarded for
  thousands); negative suppression (retries, reorders within window, and a lone
  backward frame must NOT trigger reset); threshold proof that K=1 is unsafe and K=2
  is minimal under the model's reordering bounds.
- Wrap arithmetic: half-space boundaries at `expected ± 32767/32768` with sticky bit;
  R4 duplicate ACKs emitted only under matching bit; cross-check R4 scenarios re-run
  with wraps.
- Multi-participant: multiple senders in different epochs simultaneously; many-to-many
  with one sender restarting while others continue; reset must be per-origin.
- New monitors: epoch-bit monotonicity per instance; slot-reset atomicity (no partial
  reset); no-cross-instance-buffer-release; blackhole-freedom; K=2 soundness
  (no reset triggered by any legitimate continuous-stream interleaving within the
  model's reordering bounds).
- F12 investigation attaches here: startup-race P scenarios (START/DATA/config-
  application interleavings during ramp) run against this session model; the
  reliable-progress monitor failing on a restart/ramp scenario is the intended
  discovery vehicle for the F12 root cause.

### R6 — Discovery package: strict arbiter rules, presence events, deterministic core, defined re-ID (resolves F3, SR§2.7, SR§2.8; closes open-decision #2)

**Status: agreed 2026-02-07 (all five items; item 3 amended with helper library).**
Spec revision + P model pending.

1. **[core] Response rules (normative, exhaustive).** A node responds to
   `ID_REQUEST` if and only if the announced ID equals an ID the node currently holds;
   the response is `ID_ESTABLISHED`. A node inside its own candidate window responds
   to nothing and never self-establishes by responding — establishment occurs only via
   window completion or static configuration. `ANNOUNCE_REQUEST` is answered by every
   established holder with `ID_ESTABLISHED` after a randomized jitter. (Deletes the
   respond-to-any-request behavior the bench exploited.)
2. **[core] Presence by events, no core state.** Core emits a `Discovery` event for
   every observed discovery frame (announcement, request, conflict). Core maintains no
   participant table and no staleness policy; applications/transports own peer tables.
   Sanctioned enumeration pattern: `ANNOUNCE_REQUEST` + harvest events during a window
   + refresh via periodic announcements.
3. **[core + helper crate] Deterministic core; caller-supplied randomness.** All
   randomized protocol behaviors — candidate-ID selection, candidate-reassignment
   backoff, announcement jitter, R2 NACK holdoff draws — take integrator-supplied
   values at the API call site. No core PRNG, no entropy-source requirement; the core
   is deterministic for any supplied input vector (large P/trace-conformance win).
   **Amendment (agreed):** a companion helper library, outside the protocol spec and
   outside `carrot-core`, auto-populates the random-draw parameters with
   appropriately distributed values and requires minimal integration boilerplate.
   Any single value MUST be overridable with a fixed value — e.g., a fixed candidate
   ID, zero jitter, or fixed backoff — so deterministic tests, static-ID deployments,
   and constrained targets without RNG access are first-class uses. The library is a
   language-binding concern and is referenced by binding documentation, never by
   normative protocol text.
4. **[core] Backoff config wired in.** Candidate conflict ⇒ abandon ⇒ randomized
   backoff in `[DISCOVERY_BACKOFF_MIN_US, DISCOVERY_BACKOFF_MAX_US]` (draw supplied
   per item 3) ⇒ new candidate ⇒ new window. §9.4 updated so the config knobs are
   normative; the fixed-100 ms bench retry is replaced.
5. **[core] Defined re-ID.** `change_id(new_id)` legal only at quiescence (empty queue
   and retry window); resets sender and receiver state; followed by the normal
   `ID_REQUEST`/`ID_ESTABLISHED` flow. `update_config`'s current participant-ID
   rejection becomes a documented restriction of this procedure. Post-establishment
   dynamic conflict: core reports the critical conflict event and stops using the
   conflicting ID; the application chooses re-ID or shutdown — stated normatively,
   closing open-decision #2.

Governing principle, to be stated once in §9/§10 normatively: *the core is a
deterministic arbiter with events; applications own policy, tables, and randomness.*

P obligations (`REQ-DISC-*`): request/response matrix (holder vs non-holder vs
candidate-window node × `ID_REQUEST`/`ANNOUNCE_REQUEST`/conflict); candidate lifecycle
with backoff bounds and jitter draws; simultaneous-startup races (two candidates,
same ID; static + dynamic collision); establishment-window completion vs lost frames;
re-ID quiescence enforcement (rejected when non-quiescent) and post-change sequence/
receiver reset; presence-event completeness (every wire frame ⇒ exactly one event).

**R6 addendum — same-ID data conflict (resolves F4; closes §9.3.4/§9.4.6 on the data
path).** **[core]** Received non-loopback-marked data or discovery frames with
`sender == own participant ID` MUST raise an ID-conflict detection event — never a
silent drop — and follow the §9.3.4/§9.4.6 conflict procedure (transmit `ID_CONFLICT`;
application resolves via the R6.5 re-ID procedure or shutdown; the core never silently
reassigns). The frame that revealed the conflict is still processed normally (delivery
effects are reported; the event reports the ID-safety violation). Local-origin frame
suppression uses the transport `SourceIdentity.loopback` indication (implemented in the
UDP profile per R10.6, which R1's address mapping requires anyway), so this rule only
fires on genuinely foreign same-ID traffic. Independent of R5: R5 resets receiver state
for new sessions; this clause reports the ID-safety violation itself. P: static +
dynamic conflict matrix on the data path, including conflict-event completeness with
normal delivery and the loopback-marked negative case.

### R7 — Delete `TIME_ANNOUNCE` (resolves F5, SR§2.6)

**Status: agreed 2026-02-07 (Option A).** Spec revision + P model pending.

- **[core]** Discovery flag bit 4 `TIME_ANNOUNCE` is removed; bits 4..7 are reserved
  (zero on transmit, reject-or-ignore semantics per existing reserved-bit rules — the
  current decoder already rejects nonzero reserved bits, so a `TIME_ANNOUNCE`-style
  frame becomes an invalid-flag rejection).
- **[core]** Restate normatively: the core NEVER changes `clock_sync`, its clock, or
  any time-related configuration as a side effect of receiving any frame.
  `TIME_MISALIGN` behavior (data/ack) is unchanged.
- **[profile note]** Coarse time distribution is an application-profile concern: every
  delivered frame already exposes `origin_ns` and the RX-ingress timestamp (§10.3),
  so an application-profile time protocol needs no core flag. Breadcrumb in the
  reserved-bits section: revisit a dedicated mechanism only via an extension frame
  with a concrete use case (§15).
- Spec transcription: remove `TIME_ANNOUNCE` from the §9.2 flag table, §9.4 step 8,
  §4.2 mentions, and §14 conformance list.
- P obligations: discovery scenario suite updated (time_announce paths removed);
  negative case — received discovery frame with bit 4 set ⇒ invalid-flag rejection,
  no clock/`clock_sync` side effect (assert via invariant monitor that `clock_sync`
  is writeable only by configuration).

### R8 — Batch hard-rules: implementation fixes to an already-correct spec + mismatch diagnostics (resolves F13, F1, S10)

**Status: agreed 2026-02-07 (items 1 + 2 as fixes with clarifying notes; 8b).**

1. **[UDP profile] Admission sizing.** With `BATCH_MODE=CARROT` the transport reports
   `max_carrot_frame_size = max_udp_payload − 8 − 2` (§6, already normative) and every
   downstream admission check — core `max_frame_size`, CLI single-frame validation —
   consumes that reported value. Clarifying note to add to §6: *the maximum reported to
   the core MUST be the value used by admission checks*; a frame admitted at the
   reported maximum MUST always be transmittable in a one-entry batch.
2. **[UDP profile + core boundary] Per-entry batch isolation (§4.2.2, already
   normative) with the failure split written down:**
   - *Structural* envelope failure (bad magic/version/flags/count, truncated entry,
     length beyond datagram, trailing bytes) ⇒ whole-datagram reject (unchanged).
   - *Semantic* entry failure (entry parses but fails core-frame rules, e.g. payload
     CRC) ⇒ discard that entry, surface a core error event for it (counted), and
     continue parsing subsequent entries. `frame_length` remains authoritative for
     skipping; recovery of the lost entry proceeds via normal gap/retry behavior.
3. **[UDP profile + bench app] Batch-mode mismatch (8b).** No auto-detection of
   interpretation (unchanged, §15). New permissive clause: a receiver MAY inspect
   leading bytes for the batch magic solely to produce a named diagnostic
   ("BATCH_MODE mismatch?") and MUST NOT alter interpretation based on it. Bench app
   treats a first-datagram decode failure at test start as an explicit configuration
   error with immediate exit, not a mid-stream fatal.
- P obligations (extend existing malformed/fanout/batching scenarios): (a) one
  semantically-corrupt entry in an N-entry batch ⇒ N−1 entries still delivered, error
  event counted for the bad entry; (b) structural-vs-semantic split boundary cases;
  (c) admission-boundary tests at exactly `max_udp_payload − 10` frame size (transmits
  in one-entry batch) and rejection one byte larger; (d) mismatch diagnostic does not
  change interpretation (negative).

### R9 — Retry clock from first transmission; per-entry send-state (resolves F8)

**Status: agreed 2026-02-07 (Option B).** Spec revision + P model pending. **[core]**

- Every tracked frame has explicit state `Queued → Sent`.
- **Timer start:** `last_sent_ns` is set at first successful handoff via `flush`. This
  timestamp is the single reference point for `RETRY_PERIOD` spacing and for the R3
  fast-retransmit precondition ("original sent, never retransmitted").
- **Eligibility gate:** entries in `Queued` are NEVER retry-eligible at any age;
  `poll(now)` skips them. A frame that never leaves the queue never generates retry
  traffic or `retries_sent` increments — a queue stall is a backpressure condition
  owned by the application, not a simulated loss.
- **Accounting vs timing are deliberately different (one normative sentence in §7):**
  retry-window admission/backpressure counts frames from queue time (a true bound on
  committed storage); retry timers count from first send.
- **Partial handoff:** a frame is first-sent when handed off by a successful flush;
  transport partial-send remainders are the transport's existing responsibility and do
  not revert a frame to `Queued`.
- P obligations: queue-without-flush + repeated poll ⇒ zero retry events (invariant
  monitor: no retry-flagged `Send` for a never-flushed frame); flush-at-period-boundary
  timing; R3 precondition interaction; partial-flush interleavings; reliable-mode
  window admission with queued-but-unsent entries; queue-stall-never-counted-as-loss.

### R10 — Closing bundle: atomicity, accounting, soundness, bench correctness, trust model, naming (resolves F10a–c, F11, F15; closes SR§2.4, §2.5, §2.9, §2.10, S1–S5, S8, S12)

**Status: agreed 2026-02-07 (all sub-items).** Spec revision + P model pending.

1. **[core] Per-input-frame atomicity (F10a).** All core state changes resulting from
   one received input frame are all-or-nothing: if any event push overflows
   (`EventQueueFull`), processing of that input frame aborts with an error and no
   state commits — no ACK, no `expected` advance, no delivery marking — leaving the
   frame recoverable through the peer's normal retry. Integrator duty stated once:
   drain the event queue before accepting further frames beyond the sizing bound.
   P: invariant monitor — every ACKed sequence is eventually app-delivered, or the
   core errored and the sequence remains re-servable.
2. **[core] Watermark deltas in the sender's own space (F10b).** Cumulative-ACK frame
   counts are computed relative to the sender's own first-sent sequence, never
   absolute sequence space; one sentence in §7.2. P: `initial_sequence ≠ 0` accounting
   case.
3. **[bench app] Unsafe pool removal (F10c).** Refactor `PayloadPool` to an
   index/handle-based slot API — no `&'static mut` escapes. Wherever `unsafe` must
   survive (borrowed-buffer lifetimes through the core), confine it to a single
   documented module with stated invariants, and add Miri to CI for that module's
   tests. `carrot-core` remains 100 % safe Rust.
4. **[bench app] Correctness batch.**
   (a) Server latency/ACK metrics follow the START setup's `clock_sync` /
   `latency_metrics` bits (QoS travels in START), not only server CLI flags (F11).
   (b) Loss display: read-mode client reports `n/a` with `loss_ratio_valid=false`,
   never a valid-looking zero; echo-mode client surfaces its own sent-count baseline
   alongside the server aggregate when they diverge (F15, S11).
   (c) Document that control retransmissions (START/STOP) are new frames with new
   sequence numbers, not Carrot retries (S5).
   (d) STATS teardown uses unicast feedback plus additional retries when R1 unicast
   feedback is active.
   (e) Bound session-lifetime tracking structures (`seen`, `original_send_times`) or
   document a session-size limit (F10 leftover).
   (f) Set socket buffers after `bind` and report effective-versus-requested sizes
   (F10 leftover; diagnostic for the pps-loss regime).
5. **[core] Trust model section (SR§2.5).** Normative: the core provides no origin
   authentication and assumes a trusted link segment; enumerate what degrades under
   spoofing (latency statistics, discovery arbitration, R5 K=2 session resets,
   NACK-driven retransmission load — R2 dedup and R3 pacing bound but do not eliminate
   amplification). Frame type `3` stays reserved with a pointer: first claim on it is
   a future authentication/extension profile, specified only with a concrete use case.
6. **[core + spec editorial] Normative error-code table and naming batch (SR§2.9).**
   Publish `CoreEvent::Error` reason codes as a named, stable, grouped table (today's
   codes exist only in Rust; cross-language trace conformance is impossible without
   this). Same batch: unify on `flush` (S3); define a protocol-level `reset` operation
   and remove "test reset" phrasing (S2); drop `median` from core §12 to match the
   five reported statistics (S1); origin timestamps are units of the application
   clock, Unix epoch demoted to reference-transport convention (S8); note the
   ACK word-0/word-1 order as deliberate (S12); tighten §8 stale-data policy text to
   message granularity (SR§2.10).
7. **[core] Combined window arithmetic (SR§2.4).** Normative constraint: sender
   retention span (`RETRY_WINDOW`) + receiver reorder span (`REORDER_WINDOW`) +
   maximum loss-report/retry sojourn must remain below 32768; expressed as a
   configuration validation or documented constraint with the derivation shown.
   P: half-space-boundary scenario at the combined limit (integrates with the R4/R5
   boundary matrix).

#### Open decisions (carried, not resolved here)

- Message total-length declaration in the first chunk (S7) — wire change needing its
  own design pass.
- Future of reserved frame type `3` (first claim: authentication/extension profile
  per R10.5).

---

## 1. Architectural consistency: ACK-driven recovery contradicts many-to-many

This is the most important issue to resolve before fixing F12/F14.

Carrot's sender state (retry window, `frames_acked`, cumulative-ACK watermark) is
**per-sender-global**, not per-receiver. Consequences, straight from the normative text:

- §7.2(5)/§7.3(6): "A cumulative or frame acknowledgement releases the corresponding
  sender buffer entries" — and §7.4: "Already acknowledged frames are not retried."
  In a group of three receivers, the *healthy* receiver's ACK releases the frame from
  the retry cache; the *lossy* receiver's NACK that arrives afterward can never be
  satisfied. Retry therefore systematically fails for exactly the receivers that need
  it, and the effect worsens with receiver count and ACK path health. The spec does not
  acknowledge this trade; it presents TX/hybrid retry as if it were per-connection.
- ACK accounting (§7.2 `ObservabilityStats`) is likewise receiver-agnostic: the
  implementation ends up tracking the *best-served* receiver (ACKs from a second
  receiver with an older watermark are deduplicated), so `tx_unconfirmed` in a group is
  optimistically wrong. The spec never defines how N receivers' feedback aggregates.
- Hybrid ACKs scale as O(senders × receivers) on one shared multicast group; every
  participant hears every ACK (spec deliberately chose this so a sniffer sees
  everything, but it is also the WiFi collapse mechanism seen in FINDINGS F14).

The classic design point: **NACK-based shared recovery** (SRM/RM-style) is the correct
model for group communication; ACK-based reliability is the correct model for unicast.
Carrot currently specifies ACK semantics inside a group protocol without stating which
model each mode is.

Recommendation (spec change, pick explicitly):

1. Define TX/hybrid release semantics per receiver-set: retain retransmission candidates
   until the **minimum** cumulative watermark across tracked receivers (bounded
   receiver table; receivers are already observable via discovery/data ingress), or
   until a bounded hold time after the first ACK (cheap heuristic — retain ACK'd frames
   in the cache for one additional `RETRY_PERIOD` so late NACKs from other receivers
   can still be served).
2. Or declare TX/hybrid retry a *pairwise* mechanism and say so in Goals: RX/NACK is the
   group model; TX/hybrid is for one-dominant-receiver channels (file transfer). Either
   answer is fine; the current silence is not, because the conformance tests and the
   P model must encode one behavior.
3. Define observability aggregation with N receivers (per-receiver counters keyed by
   acknowledging receiver ID, or min/max rules) so `tx_unconfirmed` is well-defined.

Related observation: NACKs themselves are also only processed by the origin sender
(§6.3) — correct — but since retransmissions go to the whole group, receivers could
exploit a **NACK holdoff** (see §4 optimizations) rather than each NACKing independently.

## 2. Missing normative contracts (holes the implementation filled differently)

### 2.1 Timer ownership / time model

The core has no clock of its own but four time-dependent behaviors: retry period,
reorder timeout, message (reassembly) timeout, and discovery announce/retry periods.
The spec never says who drives them or when:

- `reorder_timeout()` and `message_timeout()` exist as core APIs; **no reference
  integration ever calls them** (verified: zero callers in `carrot-bench`). So the
  spec's normative gap-declaration rule — "a gap is reported when the reorder window is
  exceeded **or when `REORDER_TIMEOUT` expires**" (§7.1) — is half-dead: the timeout
  path never runs in the reference stack. The implementation substituted *immediate*
  NACKs on any reordering (FINDINGS F2) to get fast loss reporting, which the spec text
  forbids. Two documents and the code now describe three different behaviors.
- §7.1's rule and §7's matrix should be unified into an explicit "Time model" section:
  `clock_tick(now)` + `poll_timers(now)` (or equivalent) as a normative polling
  contract, with worst-case detection latency for gaps declared by timeout vs. by
  window overflow, and a statement of what happens if the integrator never polls.

### 2.2 Session restart / sequence epoch

Nothing on the wire says "this sender started fresh". A restarted sender (sequence
back to `initial_sequence`, receiver still holding old window state) is indistinguishable
from a wrap or an ancient replay; the reference app papers over it with an application
`test_id` and by resetting the receiver between tests. The spec should define either:

- a session/new-start signal (e.g., `ID_ESTABLISHED` or a data-flag that tells receivers
  to reset their slot state for that origin), or
- a normative requirement that receivers resynchronize on plausible fresh streams,
  with rules (e.g., sustained frames near `initial_sequence` + no frames near `expected`
  for X ms ⇒ reset slot).

Without this, dynamic-ID reuse after restart plus old receiver state is undefined
behavior across implementations. Open decision list doesn't include it.

### 2.3 Duplicate-detection window sizing rule

§7.4 bases duplicate detection on "the sender, sequence number, and receiver window"
and *requires* TX/hybrid to ACK duplicates so reliable senders can release (the F7
scenario). But no minimum size is specified for the delivered-history. A receiver with
history < sender retry window + reorder window + lifetime of in-flight retries cannot
satisfy the §7.4 contract — the reliable preset can then retry forever for a frame the
receiver holds. Add a normative bound, e.g. `delivered_history ≥ RETRY_WINDOW +
REORDER_WINDOW + max_retries × N` or, better, define duplicate recognition by the same
half-space arithmetic used elsewhere (sequence older than expected but within window ⇒
ACK-and-discard instead of error).

### 2.4 Combined-window arithmetic

§4.1 bounds `RETRY_WINDOW < 32768` and `REORDER_WINDOW < 32768` independently. 16-bit
half-space arithmetic is only unambiguous when the *sum* of outstanding spans across
sender and receiver stays under 32768 (sender window + reorder window + NACK/retry
sojourn). With both at defaults this is fine; with both near 30 000 it is not. Specify
the combined constraint.

### 2.5 Trust model / spoofing

The wire format has zero origin authentication and several easily-abused semantics:
`TIME_ANNOUNCE` (FINDINGS F5), `ID_CONFLICT` injection, forged NACKs driving
retransmission amplification (made worse by F6: no minimum retry spacing), and forged
data frames that poisoning a sender's `RETRY_EXHAUSTED` stream. The spec should contain
a normative threat-model paragraph: state explicitly that the core assumes a trusted
link, and enumerate which mechanisms become advisory under spoofing (latency stats,
discovery arbitration, retry pacing). Optionally reserve the reserved frame type `3`
for an authentication/extension profile instead of declaring it purely reserved "until a
future revision" — §15's "no speculative reservation" principle argues for deciding
this now if security is on the roadmap.

### 2.6 `TIME_ANNOUNCE` is malformed as specified

§4.2/§9.4 give it a flag, a "may be used for coarse external synchronization" sentence,
and no procedure: no authority model, no offset computation, no interaction rule with
`TIME_MISALIGN`, no receiver-side acceptance criteria. The Rust implementation invented
an (incorrect) one: flip `clock_sync` and overwrite `now_ns`. Either specify a minimal
normative procedure (e.g., "a receiver MAY adjust its application clock by
`origin_timestamp_ns − rx_ingress_timestamp_ns` and MAY set `clock_sync` if |offset|
exceeds an application threshold; the core itself never changes `clock_sync`") or drop
the flag from v0.3.

### 2.7 Discovery backoff is dead; peer enumeration is unspecified

- `DISCOVERY_BACKOFF_MIN_US`/`MAX` (§4.1) are described as the "randomized reassignment
  backoff" for candidate re-selection, but §9.4's flow never mentions them, the core
  never uses them (verified: config-only), and the bench uses a fixed 100 ms retry.
  Either wire them into §9.4 step 3 (abandon candidate → back off → new candidate) or
  remove them.
- §9.4 only arbitrates IDs. There is no specified way to *learn the participant set*
  (the bench exploits the implementation's respond-to-any-`ID_REQUEST` bug to enumerate
  peers). If peer presence is a desired feature (it seems implicit in "always-on
  observability" and many-to-many goals), specify it: `ANNOUNCE_REQUEST` semantics on a
  not-yet-established node, periodic-announcement-driven peer tables, and staleness
  expiry. Otherwise add a normative "a node responds to `ID_REQUEST` only when it holds
  that ID", which fixes FINDINGS F3 by making the requirement unambiguous.
- "Select a random 14-bit participant ID" should say from what (uniform over
  0..16383 using an application-supplied PRNG); no core entropy source is specified or
  implied, and the implementation's low-nanosecond-bit choice invites collisions.

### 2.8 Re-ID has no defined procedure

§2.2/§9.1 say "any ID change requires a channel reset and sequence-number reset", and
static conflict resolution is "the application must resolve" it — but the core API
actively forbids changing `participant_id` (`update_config` rejects it). Specify the
mechanism (recreate-with-config? explicit `change_id()` with reset semantics? what
happens to receiver slots and peer state?) or state normatively that re-ID means
re-instantiating the core, and that discovery conflict callbacks must lead there.

### 2.9 Error event codes are undefined

`CoreEvent::Error { reason }` uses numeric codes (1, 2, 3, 4, 5, 6, 8, 10, 11, 20, 21
in the implementation) that exist only in Rust code. The conformance story (§14,
trace schema) is language-neutral, so these codes MUST be a normative table — otherwise
no other implementation can pass trace conformance on error paths, and the stale-policy
rejections (20/21) are invisible to spec readers.

### 2.10 Stale-data policy wording mixes granularities

§8 says policies are "defined at message granularity" but `DROP`'s row mixes chunk-level
behavior ("Do not deliver a partial message after a late chunk" — late chunk, or late
assembled message? `LATEST`'s "when older messages are still buffered" presumes a
receiver message buffer that no other section sizes). Tighten to message-level events
and cross-reference the reassembly buffer sizing (below).

## 3. Smaller inconsistencies and drift

| # | Where | Issue |
|---|-------|-------|
| S1 | core §12 vs bench §7 | Core requires median latency; bench spec and implementation report only min/mean/p95/p99/max. Pick one. |
| S2 | core §7.2(4) | "unacknowledged entries remain until an ACK **or test reset**" — test-harness language in normative protocol text; likewise §7.2 "Counters are reset with the other per-test protocol state." Define reset as a protocol operation or move to conformance. |
| S3 | core §10.1 vs bench spec §8 | `send_ready` vs `flush` naming drift for the same operation. |
| S4 | core §2.2 vs `carrot-udp` | `SourceIdentity`/loopback-suppression and "transport-assigned participant ID" are `MAY`-features with no reference implementation (`SourceIdentity` is always `none/false`), so the ID-precedence rule is untestable end-to-end. |
| S5 | bench spec §5 | "START and STOP ... retransmitted a configurable number of times" — the implementation retransmits by queueing *new frames with new sequence numbers* (hence DATA starting at seq 3). Say this explicitly so a conforming impl doesn't try Carrot-retry. |
| S6 | bench spec §6 | "auto-negotiates an ID ... with ... randomized backoff" — implementation uses fixed 100 ms; see §2.7. |
| S7 | core §5.4 | Chunking has no message-length or chunk-count field anywhere, so receivers cannot pre-validate reassembly capacity; `MESSAGE_TIMEOUT` measures from last-chunk receipt, which stalls forever if the integrator never calls `message_timeout()` (§2.1). Consider "first chunk declares total length" as a v0.3 candidate — cheap, and enables buffer-full rejection before assembly starts. |
| S8 | core §4.2 | Timestamp unit is normatively "nanoseconds since the Unix epoch", which forces RTC-equipped nodes and maximizes `TIME_MISALIGN` churn on embedded targets. Define origin timestamps as units of any monotonic clock; Unix epoch is a reference-transport convention. |
| S9 | core §7.1 | "A higher sequence number is initially treated as potentially out of order" vs §7 matrix "gap/NACK reports ... for declared gaps": define "declared" once, normatively, and make the P baseline follow the spec, not the current tests (see FINDINGS Part 3.4). |
| S10 | transport §3 | Batch mode mismatch yields silent misinterpretation (observed as a fatal `InvalidBatch` crash mid-run). Spec-allowed, but consider mandating either first-datagram magic probing as a *rejection* aid, or at minimum a normative "mismatch is unrecoverable; the transport MUST fail at bind/first-receive, not mid-stream." |
| S11 | bench §7 | `lost_messages` via max(sequence, gaps, retry-loss) can still under-report (client read-mode "0.00%, valid" next to server 4.7%, F15). The spec should define the client read-mode loss as `unknown` (`n/a`), not a valid zero. |
| S12 | core §6.3 | Acknowledging receiver's ID in word 0 while origin ID in word 1 inverts the data-frame convention (sender first). Harmless but invites codec copy/paste errors; note deliberately. |

## 4. Optimization opportunities

### 4.1 Feedback channel (the multicast-ACK-spam question)

The current design — every ACK/NACK to the shared group — costs O(N) bandwidth per ACK,
and on WiFi is sent at the low multicast rate (FINDINGS F14: retry mode performed 45×
*worse* than no retry on a path where RX mode lost nothing). Options, in ascending
complexity:

1. **Cheap spec-level tuning (keep multicast):**
   - Hybrid as the *default* for TX/hybrid-capable channels; per-frame TX ACKs only by
     explicit opt-in.
   - Delayed/jittered ACKs (interval-ACK in the style of TCP delayed ACKs; random jitter
     to break synchronized ACK bursts after loss).
   - Piggyback ACKs on reverse data (echo/broadcast modes have reverse traffic).
   - **NACK holdoff with retransmit-watching**: before sending a NACK, wait a short
     randomized interval; if a retransmission covering the gap (triggered by another
     receiver's NACK, which everyone hears) arrives, skip yours. Since retransmissions
     are group-wide and duplicates are free by design, this is sound and cuts duplicate
     NACKs *and* duplicate retransmits quadratically in receiver count. Pair with the
     normative minimum retry spacing (fix for F6).
   - Cap duplicate-ACK responses (once per duplicate, only while sender may still hold).
2. **Unicast feedback over UDP (recommended structural fix):**
   ACK/NACK frames go *directly to the sender's transport address*, learned passively
   from the source address of the sender's own data frames — the transport already
   "may maintain participant-to-address mappings" (§2.2 gives the hook; the UDP profile
   just needs to use it). No core wire change at all: ACK frames are already addressed
   by participant ID. This removes group-wide ACK flooding, gets unicast-rate/rate-adapted
   delivery and MAC-level reliability on WiFi (which alone would fix the F14 collapse),
   and keeps the sniffer story mostly intact (data stays multicast; profile can define a
   debug mode that mirrors feedback to the group). The transport spec should add a
   `FEEDBACK_MODE = GROUP | UNICAST` option with the participant→endpoint mapping rules
   and fallback behavior for transports without unicast.
3. **TCP web of connections (the proposal):** feasible — the core is unaffected (TCP is
   a transport-profile concern), and it would make the ACK path reliable (removing ACK
   loss entirely, which simplifies the reliable preset's teardown story) while
   eliminating group feedback. But it is the heaviest option and mostly solves problems
   that unicast UDP already solves at 10% of the complexity:
   - O(N²) connection lifecycle per participant: connect storms at startup (thundering
     herd exactly when discovery is also storming), reconnect/backoff state machines,
     half-open detection, per-node listen ports and firewall surface on flat LANs.
   - TCP's own retransmission adds unbounded feedback latency during loss bursts (RTO
     hundreds of ms), which interacts badly with `RETRY_PERIOD` in the low-ms range —
     Carrot would see "ACK loss" as multi-hundred-ms silence and retry-storm anyway
     unless retry pacing becomes TCP-aware.
   - Head-of-line blocking: one slow connection stalls a shared send loop unless each
     connection gets its own buffer/poll path.
   - It contradicts the §15 compactness/spirit and the "no per-connection machinery"
     simplicity that makes the core embedded-friendly.
   **Recommendation:** do not add TCP now. Do (1) immediately and (2) as the v0.3
   transport-profile change. Keep TCP (or any stream feedback, e.g. QUIC-style
   unreliable datagrams with a reliable control stream) as a listed future profile for
   WAN or cross-subsite links where unicast UDP feedback itself is lossy. If a reliable
   preset is ever made "guaranteed", that is the moment to revisit TCP — with per-peer
   lazy connect, idle teardown, and ACK-over-TCP removing the Carrot-level ACK-loss
   retry loops.

### 4.2 Sender/receiver efficiency

- **Pacing:** the bench rate limiter sleeps per message (fine at low rates, CPU-bound at
  900k pps); batch pacing (compute burst quota per interval) would raise the pps ceiling.
- **Syscall batching:** `recvmmsg`/`sendmmsg` for the RX/TX loops; the batch envelope
  already amortizes framing, so this is the remaining pps bottleneck behind F/T3 losses.
- **RX ingress timestamps:** the Linux transport timestamps *after* `recvfrom` returns;
  `SO_TIMESTAMPING` (hardware where available, software otherwise) would make the
  spec's RX-ingress semantics actually mean something at µs claims and would let
  latency benchmarks separate skew from queuing (see F12b/T12b: the 17 ms "latency" is
  skew, but socket-queue delay is also invisible today).
- **Retransmit coalescing:** multiple overlapping NACK ranges currently schedule
  per-entry retry events; coalescing into one flush/batch per `retry_due` pass reduces
  retransmit datagrams (and batch-loss amplification, once F1 is fixed).
- **Adaptive retry spacing:** exponential backoff per frame after successive failed
  retries (bounded by config) instead of a fixed period; standard, cheap, and reduces
  storms in the F14 regime.
- **CRC:** slice-by-8 or table-less word-wise CRC for high-throughput receivers; current
  byte-wise table is fine but is measurable at 900k pps.
- **Config/capacity formula:** the spec should give the event-queue sizing formula the
  bench derived by hand (`1 gap event + ceil(max_gap/255) NACKs + deliveries + retry
  events`), plus a note that reassembly buffer ≥ largest intended message or streaming
  mode is required (§5.4).

### 4.3 Protocol-level headroom

- The 14-bit ID space and 16-bit sequences are appropriate for the stated scope; no
  change recommended (per §15's anti-speculative-expansion principle).
- Reserved frame type `3`: decide now whether it is the security/auth profile or the
  extension frame (§2.5), rather than leaving both unclaimed.

## 5. Do the specs make sense? — short answer

Yes in intent, mostly yes in text, but not yet implementable to interoperability by two
teams without the clarifications above. The two questions that *had* to precede the
bug-fixing work are both settled in the §0 resolutions log (R1–R10):

1. §1 — per-receiver vs global recovery/release semantics (group vs unicast model).
   **Resolved by R1.**
2. §2.1 — the timer/polling contract and what "declared gap" means.
   **Resolved by R2**, which also settles FINDINGS F2 as an implementation bug: the
   code violates the semantics the spec now re-affirms.

Then the malformed items that currently describe nonexistent behavior: discovery
backoff (§2.7), `TIME_ANNOUNCE` (§2.6), timeout-driven gap/reassembly paths (§2.1), and
the undefined error-code table (§2.9). The TCP idea is sound in spirit (feedback should
not be group-spammed) but unicast UDP delivers ~90% of the benefit at a fraction of the
state, failure modes, and spec surface — recommend unicast feedback in the UDP profile
now, TCP profile only when a WAN-class reliable preset is on the table.

## 6. Coverage matrix — every finding to its resolution

| Finding | Resolution | Note |
| ------- | ---------- | ---- |
| F1 batch aborts on one bad entry | R8.2 | spec already correct; impl fix + failure-split note |
| F2 NACK on benign reorder | R2 | impl bug confirmed against re-affirmed spec |
| F3 discovery request/response inverted | R6.1 | |
| F4 same-ID data silently dropped | R6 addendum | uses `SourceIdentity.loopback` (R10.6/S4) |
| F5 `TIME_ANNOUNCE` authority | R7 | flag deleted |
| F6 NACK bypasses retry period | R3 | one fast retry, strict floor after |
| F7 duplicate ACK beyond history | R4 | half-space rule removes history dependence |
| F8 retry clock from queue time | R9 | `Queued → Sent` state |
| F9 fragments beyond window | R2.4 | declare-and-advance extended to chunks |
| F10a acknowledged-loss on event overflow | R10.1 | per-input-frame atomicity |
| F10b cumulative-ACK accounting | R10.2 | own-space deltas |
| F10c unsafe pool | R10.3 | handle API + Miri CI |
| F10d negotiate-id entropy | R6.3 | caller-supplied draws + helper library |
| F10e unbounded bench structures | R10.4(e) | |
| F10f socket buffer timing/diagnostics | R10.4(f) | |
| F11 server ignores START clock-sync bits | R10.4(a) | |
| F12 startup retry-exhaustion race | R5 (attached) | root-caused via P session/restart scenarios + reliable-progress monitor |
| F13 batch admission MTU | R8.1 | reported-max = admission-max |
| F14 WiFi ACK storm | R1 (+R2 holdoff, R3 pacing) | unicast feedback |
| F15 client loss display | R10.4(b) | |
| SR§1 group-vs-unicast recovery | R1 | |
| SR§2.1 timer contract | R2 | |
| SR§2.2 session/epoch | R5 | sticky epoch bit + K=2 + ESTABLISHED |
| SR§2.3 duplicate window | R4 | |
| SR§2.4 combined window arithmetic | R10.7 | |
| SR§2.5 trust model | R10.5 | |
| SR§2.6 `TIME_ANNOUNCE` | R7 | |
| SR§2.7 discovery backoff/enumeration | R6.2, R6.4 | |
| SR§2.8 re-ID procedure | R6.5 | |
| SR§2.9 error-code table | R10.6 | |
| SR§2.10 stale-policy wording | R10.6 | |
| S1 median drift | R10.6 | |
| S2 "test reset" phrasing | R10.6 | protocol `reset` operation |
| S3 flush naming | R10.6 | |
| S4 dead `SourceIdentity` | R10.6 + R6 addendum + R1 | needed for unicast mapping and conflict detection |
| S5 control retransmission semantics | R10.4(c) | |
| S6 bench fixed backoff | R6.4 | |
| S7 chunk total-length | Open decision | wire change, separate design pass |
| S8 Unix-epoch mandate | R10.6 | |
| S9 "declared gap" definition | R2 | |
| S10 batch-mode mismatch UX | R8.3 | diagnostic-only sniff (8b) |
| S11 client loss-ratio validity | R10.4(b) | |
| S12 ACK word order | R10.6 | |
| §4.1 feedback channel | R1 | TCP retained as future profile |
| §4.2 pacing, recvmmsg, SO_TIMESTAMPING, retransmit coalescing, adaptive backoff, CRC speed | Implementation backlog (§7) | non-normative performance work |
| §4.3 reserved type `3` | R10.5 + open decision | |

## 7. Execution plan (agreed 2026-02-07)

1. **P first (standing gate, §0 preamble).** Start with the R4/R5 half-space +
   sticky-epoch model and its monitors (transition-matrix sweeps, restart matrix,
   K=2 soundness/minimality, blackhole-freedom, watermark monotonicity) — the hardest
   semantics, and the intended tripwire for the F12 root-cause investigation. Then the
   remaining scenario families for R1–R3 and R6–R10, extending `run_pex.sh` and
   `requirements.csv`. No Rust changes before this gate passes.
2. **Spec transcription.** Rewrite `carrot_core.md`,
   `udp_multicast_transport.md`, and `performance_benchmark_tool.md` per resolution
   number order; every spec change goes through human review per AGENTS.md.
3. **Rust implementation** follows the updated specs; regenerate conformance fixtures
   from new P traces; bench changes per R10.4; pool refactor per R10.3 with Miri in
   CI.
4. **Re-run the FINDINGS Part 2 benchmark matrix** to verify: no startup retry
   exhaustion (F12), no `MtuExceeded` at max admitted size (F13), WiFi TX/hybrid no
   longer collapses under unicast feedback (F14), and loss displays match reality
   (F15).

## 8. P-model results (2026-07-27) — gate passed

`models/` now implements the full R1–R10 behavior set in `PSrc/CoreNode.p`
(half-space duplicate recognition, sticky epoch bit + K=2 consecutive-run rule,
unified `poll(now)` gap/holdoff/REORDER_TIMEOUT timer, fast-retransmit pacing,
Queued→Sent retry clock, per-receiver reliable accounting + receiver liveness,
deterministic discovery arbiter with presence/conflict events, TIME_ANNOUNCE
removed from the codec, per-entry batch isolation, combined window-arithmetic
constraint) with resolution monitors in `PSpec/ResolutionSafety.p` and 34
scenario drivers in `PTst/ResolutionDrivers.p`.

Verification run: **80/80 PEx test drivers pass with 0 bugs** (the full original
baseline suite plus every resolution scenario, parameterized boundary sweeps
included — late-policy ×3, half-space base sequence {0, 65436}, MTU/loss/batch
matrix, QoS policy matrix). Monitors follow strict safety (non-hot asserts) or
progress (hot, Done-on-event) patterns so unfulfilled obligations surface as
liveness bugs at quiescence.

Findings that came out of modeling (model behavior is normative for the spec
transcription step):

- Stale pre-wrap retransmissions carry the inherited epoch bit, so a receiver
  past the wrap must treat a bit-mismatched **retry** as backward-half-space
  stale evidence, never as 1→0 new-instance evidence (R5.1/R5.2 interaction;
  caught as a spurious slot-reset + duplicate delivery in the model).
- Release-assist ACKs remain epoch-bit-gated (R5 corner 6): a stale instance
  can never release a current instance's buffers.
- Reliable senders join receivers on first feedback and via establishment
  announcements; a tracked receiver that goes quiet raises a liveness event
  instead of blocking release silently (R1 open question 2 resolved by event).
- The REORDER_TIMEOUT declaration path (R2 option B, timer branch) was
  implemented explicitly: a silent in-window hole declares its gap at the
  `poll(now)` past REORDER_TIMEOUT, then reports behind the NACK holdoff.

`requirements.csv` gained `REQ-R1-001` … `REQ-R10-001` rows mapping each
resolution to its P scenarios, marked "PEx passed; Rust implementation pending".
F12 tripwire: the epoch/K=2 scenarios (`tcEpochRestart`, `tcK2Detect`,
`tcK2Suppress`, `tcMultiSenderRestart`, `tcInitialSeqAccounting`) prove the
fixed startup-identity semantics is sound (no false resets, no permanent black
hole) before any Rust change.

Next: step 2 — spec transcription per resolution, for human review.

## 9. Spec transcription (2026-07-27)

All ten resolutions (plus the R6 same-ID addendum) were transcribed into
`specifications/carrot_core.md`, `specifications/udp_multicast_transport.md`,
and `specifications/performance_benchmark_tool.md` in resolution-number order,
with every clause tagged **[core]**, **[UDP profile]**, or **[bench app]**.
TIME_ANNOUNCE was deleted from the wire spec; `poll(now)` became the single
time contract; §7.4–7.6 now describe half-space duplicate recognition, the
Queued→Sent retry clock, fast-retransmit pacing, and the reliable receiver
tracking set; §9.5 became the deterministic arbiter rules. Review was waived
for this autonomous run (user instruction); the P model
(`models/`, 80/80 PEx scenarios) remains the executable normative reference.

## 10. Rust implementation and integration verification (2026-07-27)

`carrot-core` was rewritten against the P model: `poll(now)` (R2/R3/R9),
sticky epoch bit + K=2 consecutive-run reset + half-space duplicate handling
(R4/R5), per-receiver tracking table with coverage-mask release,
`receiver_liveness` events and `tx_unconfirmed` (R1), discovery arbiter with
presence events, strict response matrix, `change_id` and `RebindNeeded`
(R6), TIME_ANNOUNCE removal (R7), per-entry batch isolation with CRC deferred
to the core (R8), per-input-frame event reserve, `reset()` and error codes
(R10). `carrot-udp` gained post-bind socket buffers with requested-versus-
effective reporting, passive unicast feedback routing, semantic-error counts
and loopback source marking; `carrot-bench` gained `--feedback group|unicast`
and `--socket-buffer`.

Conformance fixtures were regenerated from the P trace models (no
TIME_ANNOUNCE; malformed baseline now expects reason-1 core reporting for
CRC-corrupt batch entries). Full suites green: 36 carrot-core tests,
5 conformance, 11+13 bench, clippy clean.

Wired integration (ai/zen, 1 GbE):

| scenario | result |
|---|---|
| read, TX reliable, group feedback, 20 000×512 B | 0 % loss, 32 retries recovered, `tx_unconfirmed=0` |
| read, TX reliable, **unicast feedback** | 0 % loss, 1.0002 ACK/frame, `tx_unconfirmed=0` |
| read, **hybrid** reliable, 20 000×512 B | 0 % loss, watermark-ACK release, `tx_unconfirmed=0` |
| broadcast RX, 1024 B | 888 Mbps server-side, 0 % loss, 1706 NACK reports |
| broadcast RX 128 B, client buffer-capped host | client loss = kernel `rmem_max` cap, confirmed by `UdpRcvbufErrors` and by the same host losing 0 % as server |
| echo + dynamic discovery (no `--id`) | 300/300 echoes, RTT table, 0 % loss |
| broadcast RX with **unicast NACKs** | 4215 loss reports received over unicast path |

Environment finding: zen's `net.core.rmem_max=212992` caps the post-bind
4 MiB request at 416 KiB (now visible via the startup requested-vs-effective
report); high-packet-rate broadcast RX loss there is a host-capacity limit,
not protocol behavior — the same host takes the identical stream at 0 % loss
with an 8 MiB effective buffer. Reliable receiver-liveness events fire for
discovery-announced peers with no data traffic; that is the R1 membership
rule working as specified.

### WiFi client path (this laptop, `wlo1`, two wired servers)

| scenario | result |
|---|---|
| broadcast RX, ai(id 2)+zen(id 3) flood, 1024 B | client took ~95 Mbps of ~2 Gbps offered; 90 % loss honestly reported; **0 false duplicates from two simultaneous servers** (per-`(sender, sequence)` tracking); zen STATS datagram lost in teardown congestion under default retries (survives with more retries) |
| broadcast RX, single server, 1400 B | ~94 Mbps downlink, 89.7 % loss, server-side 0 % |
| read, **TX reliable**, WiFi uplink → ai | 10 000/10 000, 32 retries, final 0 % at both ends, `tx_unconfirmed=0`; throughput RTT-bound at ~13 Mbps |
| read, **hybrid reliable**, WiFi uplink → zen | 10 000/10 000, 40 retries, watermark-ACK release, final 0 %, `tx_unconfirmed=0` |
| read, RX strategy + retry, 1024 B, → ai | 196 Mbps uplink, server 0 % loss; client retry cache evicted 9 992 entries before NACKs returned — the specified bounded best-effort RX cache behavior, not exhaustion |
| echo, dynamic discovery (no `--id`) | 185/200 echoes back over WiFi, 7.5 % loss reported, RTT table printed |

Observations: this WiFi link sustains ≥95 Mbps multicast receive and ~196 Mbps
unicast-ish multicast send to wired hosts (better than the <40 Mbps planning
note). Reliable presets behave identically over WiFi and wire (zero final
loss), at the cost of RTT-bounded throughput because the default retry window
is small relative to the ~10 ms WiFi RTT. RX-strategy senders intentionally
cannot recover on high-RTT paths because their bounded cache has evicted the
reported sequences — matches the spec's "RX retry is best-effort only".
`kube` remained unreachable throughout and stays untested.

### kube (WiFi client) integration, two wired servers (2026-07-27)

| scenario | result |
|---|---|
| broadcast RX, ai flood 1024 B → kube | 62 Mbps, 93 % loss reported, 0 false duplicates |
| broadcast RX, ai+zen flood 1400 B → kube | 150 Mbps, 87 % loss, 0 duplicates, both server aggregates collected with `--stats-retries 12` |
| read, **TX reliable, two tracked receivers** (ai+zen) over kube's lossy uplink | **both servers 5 000/5 000, 0 % final**; 1 686 retries (~34 % of frames retransmitted); `ACKs=13326` ≈ 2 ACKs/frame + retry re-ACKs; `tx_unconfirmed=0` — R1 coverage-mask release across two receivers verified end-to-end |
| kube as broadcast **sender** → laptop client | kube multicast TX capped ~103 Mbps server-side (0 % at sender), laptop received 64.5 Mbps with 37 % wireless-hop loss |
| echo, dynamic discovery, kube → ai | exposed two defects (below), fixed; after fix both runs show `Start missing: false`, 42 % echo RTT success, honest 57.5 % client loss on the client's own sent baseline |

Two real defects surfaced only on kube's bursty WiFi uplink and fixed:

1. **START retransmissions were back-to-back and hard-coded (3 copies).**
   Burst loss destroyed all copies together; the server never activated and
   entire echo runs died. START is now retransmitted `--start-retries`
   (default 5) times at `--start-retry-ms` (default 20 ms) spacing, matching
   the spec's "retransmitted a configurable number of times". Server
   duplicate-START idempotence re-confirmed.
2. **Loss validity was wrong for baseline-less runs.** `loss_ratio_valid`
   was computed `denominator > 0 || lost == 0`, so a read client (and an
   echo client whose STATS never arrived) printed a valid-looking `0.00 %`.
   Now `denominator > 0 && (has_receive_baseline || lost > 0)`: read clients
   print `Loss: n/a` (send-side losses still appear as nonzero
   `lost_messages`), and the echo client seeds its own sent-count baseline
   per spec. Verified: reliable read client prints `Lost: 0  Loss: n/a`
   while both servers print `0.00 %`.
