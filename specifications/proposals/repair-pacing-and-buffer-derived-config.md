# Proposal: repair pacing, window slow-start, and buffer-derived configuration

Status: **accepted and transcribed (2026-12-29)**, with two design
revisions forced by P verification (recorded below and transcribed):
(1) D6 gates EGRESS, not queue admission — queued frames remain in
storage while the effective window is full, exactly like a socket buffer
ahead of a congestion window; (2) expiry-driven retransmissions add a
per-frame exponential backoff (`RETRY_PERIOD x 2^min(k,6)`), which is
what actually bounds duplicate volume and makes the D7 1:2 geometry hold
under a long receiver stall. Targets: `carrot_core.md` 4.1 (derived
configuration values), 7.4 (repair pacing), 7.5 (reliable slow-start), and
`file_transfer_tool.md` (buffer-derived default strategy). P model is the
executable normative reference; scenarios below are the verification
obligation before any Rust change.
Motivating measurements: `PERF_PROGRESS.md` sessions 5–6; the kernel-TX
stuffing attempt of 2026-07 (window > 120 collapse).

## Summary

Three changes that together turn "retry everything everywhere" into a
self-limiting recovery loop and remove configuration guesswork:

1. **D5 Repair pacing [core].** Timeout-driven retransmissions share a
   per-`RETRY_PERIOD` budget of `max(1, RETRY_WINDOW div 4)` frames, sent
   oldest-sequence-first. NACK-driven (requested) retransmissions are exempt:
   they are demand-driven by the receiver and are the recovery fast path.
   Deferred timeout entries remain due and drain on following periods.

2. **D6 Window slow-start [core, reliable preset].** The reliable preset
   admits against an `effective_window` that starts at
   `max(1, RETRY_WINDOW div 4)`, doubles per `RETRY_PERIOD` that shows
   acknowledgement progress and zero retransmissions, and halves (bounded
   below by the start) on any period in which the sender retransmitted.
   `RETRY_WINDOW` remains the hard cap and the eviction-cache semantics of
   RX mode are unchanged.

3. **D7 Buffer-derived configuration [application].** Applications that own
   a socket-buffer-bounded transport (UDP unicast/multicast profiles) derive
   their configuration from the *effective* buffer sizes the transport
   reports after bind (kernel caps included), instead of shipping magic
   numbers:

   ```
   buffer_frames = min(send_effective_bytes, recv_effective_bytes) div frame_bytes
   RETRY_WINDOW  = max(16, buffer_frames div 2)
   REORDER_WINDOW = 2 × RETRY_WINDOW
   repair budget = max(1, RETRY_WINDOW div 4)     (D5, derived, not configured)
   slow-start floor = RETRY_WINDOW div 4          (D6, derived, not configured)
   ```

   User-provided values override the derivation; the derived values are the
   defaults.

## Motivation (measured)

The kernel-TX-stuffing experiment (`PERF_PROGRESS.md` session 6) collapsed at
`RETRY_WINDOW ≥ 256` with the following positive-feedback loop, measured on
real hardware (308k retries, 7.5 M receiver `RcvbufErrors`, receiver stalled
at zero delivered bytes):

```
large window -> whole-ring periodic retry (window/RETRY_PERIOD frames)
-> receiver CPU pressure -> brief receiver stall
-> kernel receive buffer (416 KB, non-root cap) drains in ~3.5 ms at 950 Mbps
-> kernel drops bursts of thousands of frames
-> hole span exceeds REORDER_WINDOW
-> R2 declare-and-advance marks the hole permanently unrecoverable
-> sender retransmits a frozen ring forever
```

Two structural facts follow:

- The retry storm is the amplifier. Today a full ring retransmits **every
  entry every period** (up to `RETRY_WINDOW` frames per `RETRY_PERIOD`);
  the recovery traffic itself guarantees the receiver starvation that causes
  the next, larger drop burst.
- Kernel-buffer overflow — the loss generator — is bounded by the
  receiver's *drain latency × path rate*, which is bounded by the
  application's willingness to leave headroom in the buffer. A window of at
  most half the buffer capacity leaves headroom for one paced repair period
  plus in-flight duplicates.

## Change 1 — D5: repair pacing [core]

Normative text (7.4 addition):

- Timeout-driven retransmissions (7.4, unacknowledged after
  `RETRY_PERIOD`) are issued oldest-sequence-first, at most
  `REPAIR_BUDGET = max(1, RETRY_WINDOW div 4)` frames per period per
  sender.
- Frames still due when the budget is exhausted remain in the retry ring
  with their due state unchanged and are re-considered on the next
  `poll(now)` past the period boundary.
- Requested (NACK/fast) retransmissions are **not** subject to the repair
  budget; the existing single fast-retransmit exemption rules apply
  unchanged.
- Pacing applies to every retry mode (non-reliable bounded and reliable);
  exhaustion accounting is unaffected.
- The repair budget is not a configuration option; it is derived from
  `RETRY_WINDOW`.

Consequences: worst-case ring drain under pure timeout recovery is
4 periods; head-of-line progress is guaranteed by oldest-first selection;
recovery traffic cannot exceed 25 % of the window per period.

## Change 2 — D6: window slow-start [core, reliable preset]

Normative text (7.5 addition):

- A reliable-preset sender admits new frames while
  `unacknowledged_frames < effective_window`.
- `effective_window` initializes to `max(1, RETRY_WINDOW div 4)`.
- At each `RETRY_PERIOD` boundary observed by `poll(now)`:
  - if the sender retransmitted at least one frame during the period
    (timeout or requested), `effective_window` becomes
    `max(floor, effective_window div 2)`;
  - else if the sender received acknowledgement advance during the period,
    `effective_window` becomes `min(RETRY_WINDOW, effective_window × 2)`;
  - otherwise `effective_window` is unchanged.
- `RETRY_WINDOW` remains the hard cap; reliable backpressure (queue reject)
  uses `effective_window` as the gate. RX-mode eviction semantics do not use
  `effective_window`.
- `effective_window` transitions are observable (integration event) so
  applications can report pipeline state.

Consequences: a cold start cannot burst a full window into an unprepared
receiver path; the window probes upward exactly while the path confirms it;
one loss event halves pipeline depth (TCP-style congestion response) without
any new timers or wire fields.

## Change 3 — D7: buffer-derived configuration [application]

Normative text (`file_transfer_tool.md`; transport profiles add the
effective-buffer reporting requirement):

- The transport profiles MUST report the effective send and receive socket
  buffer sizes after bind, after any kernel clamping.
- The application derives defaults as:

  ```
  buffer_frames  = min(effective_send_bytes, effective_recv_bytes) div frame_bytes
  RETRY_WINDOW   = max(16, buffer_frames div 2)
  REORDER_WINDOW = 2 × RETRY_WINDOW
  ```

  where `frame_bytes` is the transport maximum datagram size.
- Explicit user configuration overrides any derived value.
- On the reference Linux hosts (416 KB effective buffers, 1496-byte
  datagrams): `buffer_frames = 278`, `RETRY_WINDOW = 139`,
  repair budget 34, slow-start floor 34.

Margin rationale: during a receiver stall the receive backlog holds at most
`effective_window` originals plus up to one period of paced repairs
(`RETRY_WINDOW div 4`) plus in-flight duplicates; `buffer_frames div 2`
keeps that sum below kernel capacity for stalls of at least four
`RETRY_PERIOD`s, which is the measured starvation class. The P geometry
scenarios below certify this margin.

## Verification obligation (P scenarios, no integration tests touched)

The P model adds an explicit receiver-buffer model in `UdpTransport`: a
per-destination queue with a configurable capacity and an explicit drain
event; enqueueing beyond capacity forces a drop burst (the kernel overflow
model), and a stall control zeroes the drain rate. Geometry drivers then
certify:

1. `GeomLossWithinReorder` — a forced burst smaller than `REORDER_WINDOW`
   heals: full delivery, no declaration.
2. `GeomLossBeyondReorder` — a burst beyond `REORDER_WINDOW` is declared
   unrecoverable (documents the cliff the margin must stay clear of).
3. `GeomSafeStallNoLoss` — window = capacity div 2, paced repair, four-period
   stall: zero buffer drops, full delivery.
4. `GeomUnsafeStallDrop` — window = capacity, same stall: drops occur
   (the amplifier is visible in the model).
5. `GeomRepairPacing` — reliable sender under sustained loss: every period
   emits ≤ budget timeout retransmissions (monitor), full delivery still
   completes.
6. `GeomSlowStartGrow` — clean path: `effective_window` doubles per period
   to the cap.
7. `GeomSlowStartShrink` — loss event halves the window, transfer completes.
8. `GeomDerivedConfig` — D7 formula instantiated from buffer capacity:
   zero drops and full delivery under the stall model.

## Non-goals / open items

- Multicast per-receiver buffer heterogeneity: D7 uses the *local* view;
  senders adopt the minimum over receivers only via the existing D4
  flow-control clamp, unchanged.
- `HYBRID_ACK_INTERVAL` tuning is unchanged.
- Root-level `rmem_max`/`wmem_max` sizing remains deployment guidance; D7
  makes the application auto-consume whatever buffers exist.
