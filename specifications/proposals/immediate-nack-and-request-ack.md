# Proposal: immediate gap reporting on detection, and a REQUEST_ACK data flag

Status: **accepted and transcribed** into `specifications/carrot_core.md`
(5.2 `REQUEST_ACK`, 6.1/6.2/6.4 flow control, 7 matrix, 7.1
detection + reliable watermark clause, 7.3, 7.5, 4.1
`FLOW_CONTROL_ADVERTISE`, 14 checklist 6/8/9). P model updates are the next
obligation; the uncommitted Rust working-tree experiments are completed to
match and committed only after the P suite is green.
Motivating measurements: `PERF_PROGRESS.md` (2026-07 bulk-transfer session).

## Summary

Two changes to the core specification, one behavioral and one wire-visible:

1. **Gap reporting on detection.** A receiver reports a skipped sequence range
   as soon as a forward jump is observed, under every observability strategy.
   RX, TX, and hybrid share one detection mechanism; the strategies remain
   strictly additive (TX adds per-frame ACKs, hybrid adds cumulative ACKs;
   neither changes *when* gaps are reported). Today a gap is reported only
   when it is *declared* — on reorder-window overflow or after
   `REORDER_TIMEOUT` — so the first recovery request for an in-window hole can
   lag the loss by the full timeout. TCP does the opposite (a duplicate ACK
   fires on first out-of-order sight), and that is the whole reason TCP heals
   lossy-path holes in one RTT while a Carrot bulk stream stalls.

2. **`REQUEST_ACK` data flag (bit 4).** Selective acknowledgement urgency for
   individual frames: the receiver must not defer acknowledgement of a
   flagged frame for interval/teardown batching. This lets hybrid keep
   10-frame cumulative ACKs for bulk data while small control-carrying
   messages (session start, terminal messages) still get prompt release.

A third, dependent clause (watermark safety under the reliable preset) is
included because it is what makes immediate-NACK *sufficient* for reliable
bulk transfer. A fourth change — `FLOW_CONTROL_PRESENT`, a receiver-headroom
advertisement in acknowledgements (the `rwnd` analogue) — was decided during
review and is specified here as Change 4.

## Motivation (measured)

Reliable hybrid file transfer (A/B depth = 2 × `HYBRID_ACK_INTERVAL`):

| Path | Result |
| --- | --- |
| Wired 1 GbE, interval 10 / depth 20 | 162 Mbps, **0 retries**, stable across runs |
| WiFi, same configuration | ~1 Mbps: every loss stalls the window until the 25 ms retry tick, and up to the declare timeout for the abandonment path |
| TCP baseline, same paths | 935 Mbps / 125 Mbps |

Wired proves the pipeline is otherwise at parity; WiFi exposes the missing
fast-recovery trigger. With report-on-detection, the hole is NACKed the moment
the next frame arrives, the existing fast-retransmit exemption (7.4, first
spacing-exempt retransmit) fires, and recovery costs ~1 RTT instead of the
retry-period/timeout ladder.

During measurement a second hazard was confirmed: once a hole *is* declared,
`expected` advances past it ("permanently abandoned"), and the next hybrid
cumulative watermark ACK at `expected − 1` **releases the sender's entry for a
frame the receiver never got**. Subsequent gap re-reports are then unsatisfiable
and the transfer delivers corrupt output (observed as end-to-end digest
mismatch). Immediate-NACK makes declaration rare; the reliable-preset clause
below makes the remaining case impossible.

## Change 1 — report gaps on detection (spec 7.1, 7.2, 7.3 tables)

Insert in 7.1, replacing the sentence "A higher sequence number is initially
treated as potentially out of order. A gap is **declared** when…" and
"Benign in-window reordering is silent: no gap event, no loss report.":

> A valid data frame arriving with a sequence number ahead of `expected`
> **detects** the range `[expected, sequence)` — a set of frames not (yet)
> received. Detection immediately produces a loss report under every
> strategy, subject to the reporting bounds below, and does **not**:
>
> - advance `expected`,
> - count a gap metric event,
> - mark any frame late, abandoned, or delivered.
>
> A detected range is resolved silently when the last missing frame of the
> range arrives; resolution cancels any pending (unfired) RX holdoff report
> and any scheduled re-report.
>
> Reporting bounds for a detected range: exactly one report, then at most one
> re-report per `REORDER_TIMEOUT` while the range remains unresolved (the
> existing bound is shared with declared ranges). A detected range whose
> frames all arrive before `REORDER_TIMEOUT` never becomes a declared gap:
> pure reordering still produces no gap event, no late counting, and no
> abandonment — only the single early loss report.
>
> Gap **declaration** (7.1 in current text) is unchanged as the permanence
> mechanism: reorder-window overflow, or `REORDER_TIMEOUT` expiry with the
> range still unresolved (evaluated in `poll(now)`). A detected range that
> later declares does not purchase a fresh report beyond the shared
> re-report bound.

Rationale for keeping RX holdoff exactly as written: the holdoff exists so a
many-to-many channel does not stampede on benign reordering, and a covering
retransmission (or natural reorder arrival) cancels the held report. Moving
detection earlier gives the holdoff a *starting point at detection time*,
which is when it does the most good. TX and hybrid keep immediate reporting
(existing rule: holdoff is RX-only); their reports are per-receiver recovery
requests, and a spurious duplicate retransmission caused by benign reordering
is explicitly harmless under the existing duplicate clause.

Strategy table (7.1 overview / 7.2 / 7.3) row updates — receiver column, all
three rows append: "loss reports for **detected** ranges immediately (RX
behind holdoff), and for declared gaps under the shared re-report bound."
Sender columns are unchanged: 7.4 fast retransmit already acts on loss
reports; no new sender mechanism.

## Change 2 — `REQUEST_ACK` data flag (spec 5.1/5.2, 6.3, 7.3)

Wire: data flags bit 4 (was reserved) becomes:

| Bit | Flag | Meaning |
| --- | ---- | ------- |
| 4 | `REQUEST_ACK` | The receiver must acknowledge this frame immediately on acceptance, bypassing strategy batching. |
| 5..7 | Reserved | Must be zero. |

Normative clauses (insert after the 5.2 flag table; summarize in 6.3 and 7.3):

> A receiver that accepts a data frame with `REQUEST_ACK` set — as a new
> frame, or as a duplicate eligible for release-assist — emits its strategy
> acknowledgement without waiting for `HYBRID_ACK_INTERVAL`, teardown flush,
> or any other batching condition. Emission obeys the same epoch-bit match
> rule as release-assist: a bit-mismatched stale retry never triggers it.
>
> - TX strategy: unchanged behavior (frame ACK already immediate per frame).
> - Hybrid strategy: emits the cumulative watermark ACK at once. Several
>   flagged frames accepted within one processing pass MAY be covered by a
>   single watermark ACK. The interval counter resets as if the interval had
>   elapsed.
> - RX strategy: emits one frame acknowledgement (`RX_OK`) for the flagged
>   frame. This is an explicit, application-opt-in exception to "RX has no
>   positive data ACK"; unflagged RX data stays silent. RX still cannot use
>   the reliable preset (release accounting remains TX/hybrid-only).
>
> `REQUEST_ACK` is preserved unchanged on retransmissions of the frame, so a
> lost acknowledgement self-heals on the next retry, mirroring TCP behavior.
> The queue API accepts it as a per-message option, default false.

Wire compatibility: bit 4 was reserved-MUST-be-zero, so a pre-change receiver
*rejects* a flagged frame (code 14). This is a wire-semantics change requiring
the normal revision process; mixed populations must not emit flagged frames.
Flagged frames must be rare and small (control messages); receivers need no
new buffers because the ACK is generated from existing state.

## Change 3 — reliable preset never abandons through the watermark
(dependent clause; 7.1 + 7.5)

> Under the reliable preset, timeout declaration MUST NOT advance `expected`
> past unresolved holes: the receiver keeps the hole detected (re-reporting
> under the bound) and its cumulative ACK watermark stays below the oldest
> unresolved detected or declared position. The reorder-window **overflow**
> branch keeps its declare-and-advance behavior: it is a capacity condition,
> and reliable configurations MUST make it unreachable by sizing
> (`REORDER_WINDOW ≥ RETRY_WINDOW + sender burst margin`, per 7.3's local
> window clause).

Without this, a detected hole that survives to timeout still converts into a
watermark release of an undelivered frame — the corruption mode measured this
session. With Change 1, timeout-declared in-window holes become the residual
"sender died mid-stream" signal (application idle/liveness rules govern), not
a data path.

## Change 4 (accepted) — `FLOW_CONTROL_PRESENT` ACK option (spec 6.1, 6.2, 6.4)

Human decision: acknowledgement flags bit 6 becomes `FLOW_CONTROL_PRESENT`.
When set, two u16 fields are appended after the optional RX ingress receive
timestamp, in fixed option order (timestamp, then flow control):
free reorder slots and free reassembly bytes **in 256-byte units,
saturating** (u16 raw bytes would cap advertisement at 64 KiB, far below real
reassembly buffers). Resulting legal frame lengths: **8, 12 (flow control
only), 16 (timestamp only), 20 (both)** — length MUST equal
`8 + 8·TS + 4·FC`, checked against the presence flags (code 14).

Accepted semantic refinements (recorded because they make the mechanism
sound rather than merely present):

- **Atomic with coverage:** headroom is measured at the instant the ACK's
  coverage is computed; senders interpret (watermark, headroom) as one
  snapshot and clamp *unacknowledged-beyond-watermark* frames/bytes. This is
  what keeps hybrid's interval batching conservative instead of optimistic.
- **Absent = unconstrained:** no bit 6 forever means no clamp (RX, old
  implementations, `FLOW_CONTROL_ADVERTISE=false`); no version negotiation.
- **Reliable preset only:** senders MUST NOT act on flow control outside the
  reliable preset; per-receiver minimums across the tracked set.
- **Zero-headroom probe = `REQUEST_ACK`:** a stalled sender polls blocked
  receivers with a small flagged frame — the TCP zero-window-probe analogue,
  composed from Changes 2 and 4 with no new mechanism.
- **Flag-bit budget:** bit 7 is now the last unassigned ACK flag bit; noted
  normatively in 6.2.

Downsides accepted with eyes open: another reserved-bit redefinition (same
mixed-population migration note as bit 4), headroom staleness bounded by ACK
cadence (conservative by construction), and slowest-receiver pacing of
issuance under reliable — stated as policy, consistent with
release-requires-all-receivers.

## P model and conformance obligations (before any Rust commit)

- `Codec.p`: data flags — bit 4 defined, reserved mask `0xE0`; round-trip and
  reject tests for bits 5..7.
- `CoreNode.p`: detection branch in data acceptance (report on forward jump,
  RX holdoff from detection time, resolution cancels pending reports);
  reliable no-advance-on-timeout; flagged-frame ACK emission per strategy.
- `PSpec`: new safety properties —
  S: detected range emits ≤ 1 immediate report + ≤ 1 re-report per
  `REORDER_TIMEOUT`; resolved-before-timeout detection never advances
  `expected` and never counts late;
  S: `REQUEST_ACK` accepted ⇒ strategy ACK within the same/next poll;
  S: reliable hybrid cumulative ACK watermark is never at or past an
  unresolved hole;
  S: RX strategy otherwise emits no positive data ACK.
- `PTst`: drivers for reordering-with-detection (single NACK, no declaration),
  loss-then-fast-retransmit on one RTT, flagged frames in all three modes,
  reliable stall-then-recover across a simulated timeout.
- Conformance: regenerate affected baseline fixtures; extend checklist items
  6/8 (§11) with detection-time reporting and `REQUEST_ACK`.
- Metrics table (5.2 flags) and transport profiles: no layout change; the
  unicast/multicast profiles inherit the flag unchanged.

## Experimental Rust state (uncommitted, working tree only)

Implemented and measured in the working tree, pending this review: the
`REQUEST_ACK` bit (encoder/decoder mask `0xE0`, queue API, immediate
watermark ACK), and the Change-3 watermark cap (`ack_floor`) with the
file-transfer digest-mismatch regression as evidence. **Change 1
(report-on-detection) is not yet implemented even experimentally** — the
measured WiFi stall (1 Mbps) is the expected pre-change behavior, and the
fast-NACK experiment should follow spec approval to keep Rust, spec, and P in
lockstep.
