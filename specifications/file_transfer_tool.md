# Carrot file transfer tool (`carrot-sync`)

Status: reviewed 2026-02-08 (open decisions resolved below); implementation
pending.

`carrot-sync` is a reference application layered on the Carrot core exactly
like the benchmark application: it uses DATA messages on one logical channel,
the reliable sender strategy (per-receiver watermarks, unicast feedback), the
unified `poll(now)` timer, and receiver-liveness reporting. No core, codec,
or frame-format change is required.

Verification scope for this tool: unit tests for the header codec and state
machine, plus real-network integration tests. P models cover the core and
transports only; `carrot-sync` is intentionally lightweight on top of the
core and adds no new protocol state for the core to model.

## 1. Goals

- Transfer an arbitrary file, sender-initiated, to one receiver per logical
  channel, byte-exact, over lossy networks, without application-level
  per-chunk round trips (the core's reliability does that job).
- Survive mid-transfer sender or receiver loss with an explicit outcome on
  both sides — never silently truncate.
- Bound memory: fixed send arena and fixed receive path independent of file
  size; the file streams from disk.

Non-goals for V1: resume after an aborted transfer, directory trees,
compression, deduplication, authentication (frame type `3` remains reserved
for a future auth profile). Multiple concurrent transfers per channel are a
non-goal too, but the wire design already supports them (transfers are keyed
by `transfer_id`), so enabling them later needs no protocol change.

## 2. Transfer identity and framing

A transfer is identified by `transfer_id` (64-bit, sender-chosen random).
`transfer_id` is an internal protocol detail: it appears on the wire but
never in user-facing status output. All messages are ordinary Carrot DATA
payloads beginning with a fixed binary header. Three message kinds:

- `FT_START` — `transfer_id`, total file size, chunk size, digest algorithm
  id (1 = SHA-256), filename (length-prefixed, sanitized basename only).
- `FT_DATA` — `transfer_id`, chunk index, chunk bytes. The chunk index plus
  the fixed chunk size places the bytes at `index × chunk_size`; the final
  chunk may be short. Chunks are normal DATA messages: sequence numbers,
  fragmentation, retransmission, ACKs, and reordering all follow core rules
  unchanged.
- `FT_END` — `transfer_id`, chunk count, file digest.

The receiver accepts `FT_DATA`/`FT_END` only after a matching `FT_START`;
unknown `transfer_id` values produce the same duplicate/idle accounting as
any duplicate DATA and never start a transfer. Re-sending `FT_START` with
the same `transfer_id` is idempotent (reconnect of the same transfer); a
different `transfer_id` while one is active replaces it only if the prior
transfer is complete or has been aborted by policy, otherwise it is a
sender-side error (one active transfer per channel). A completed transfer
does not require teardown: a new `transfer_id` begins the next transfer on
the same channel.

## 3. Send flow

1. The sender transmits `FT_START` repeatedly until any receiver response
   is observed or a configured retry budget with spaced attempts expires
   (same spaced-retry pattern as the benchmark START rule: spacing, not
   bursts; the `FT_END`/`FT_OK` handshake shares the same spacing
   parameter).
2. Data chunks are enqueued as `FT_DATA` messages as fast as the reliable
   TX window allows. In-flight capacity is `min(retry_window, arena slots)`;
   chunk payloads are copied from a rolling disk read buffer. The sender
   paces to `--rate-megabits-per-sec` when set.
3. `poll(now)` drives retries exactly as for any reliable sender. The
   sender watches `ReceiverLiveness`: a tracked receiver that goes quiet
   past the liveness timeout marks that receiver failed; the transfer
   outcome for it is `receiver_lost`.
4. When every chunk is enqueued, the sender waits for the core to report
   the transfer window fully acknowledged (watermark complete,
   `tx_unconfirmed == 0`), then sends `FT_END` (repeated with spacing until
   `FT_OK` or timeout).
5. `FT_OK` from the receiver completes the transfer. Timeout without
   `FT_OK` is reported as `unconfirmed` — the file may be intact remotely
   but the sender MUST NOT claim success.

## 4. Receive flow

1. On `FT_START`, the receiver opens `<output-dir>/<sanitized-name>.part`
   (refuse if it exists unless overwrite is enabled) and records the
   declared size and chunk size. A declared size above `--max-size` is
   refused with an error status.
2. Each `FT_DATA` is written at its computed offset (`pwrite` semantics);
   holes from reordering are simply filled later — the file is sparse
   until complete.
3. On `FT_END`, the receiver verifies chunk count and file size, then
   computes the file digest with a **final pass** over the completed file
   (simple, only linear I/O; an incremental watermark-ordered hash is a
   possible later optimization, not V1). Match: rename `.part` to the
   final name and reply `FT_OK`. Mismatch: reply `FT_FAIL` with the reason
   and keep the `.part` file for diagnosis.
4. Duplicate chunks (core may deliver a retransmit before a delayed ACK
   releases) are harmless: same bytes, same offset.

## 5. Status reporting

`transfer_id` is never printed; humans identify transfers by filename.

**Progress.** Both roles print one status update per second to **stderr**
while a transfer is active. Each update reports role, filename, bytes
completed, elapsed time, and current throughput.

- When stderr is an interactive terminal, each update MUST overwrite the
  previous one on the same line (carriage return, no newline while the
  transfer is running) so progress advances visibly without scrolling.
- When stderr is not a terminal (pipe, redirected to a file), each update
  MUST be printed as one complete line per second.

**Final summary.** Printed once at completion to **stdout** (never
stderr), so `carrot-sync ... > result.txt` captures only the result. The
summary contains: filename, bytes, elapsed, average throughput, outcome
(`ok | digest_mismatch | receiver_lost | unconfirmed | refused | timeout`),
and the core observability counters (ACKs, retries sent, retry exhausted,
evicted, data dropped, `tx_unconfirmed`). JSON output mode, where offered,
is likewise stdout-only.

## 6. Sizing guidance

Chunk size defaults to one Carrot frame payload at the negotiated MTU so
each chunk is one unfragmented frame. Send window and arena MUST satisfy
`retry_window × chunk_size ≤ arena_bytes`; the CLI refuses combinations
that cannot hold at least one window.

Default retry window (buffer-derived): after the transport binds, the CLI
reads the effective socket buffers (`SO_SNDBUF`/`SO_RCVBUF` as actually
applied by the kernel, not the request), computes the number of whole
wire frames each holds, and defaults the retry window to

    retry_window = clamp(min(send_frames, recv_frames) / 2, 16, max_supported)

The 1:2 rule keeps the sender's worst-case in-flight footprint (one full
window of originals plus the bounded per-period repair budget of the core
spec, §7.4) inside the smaller of the two socket buffers. Slow-start
(core spec §7.5) opens at the window floor and ramps, so the derived
value is a ceiling, never an initial burst. Receiver-advertised headroom
(core spec §6.4) enforces the true receiver limit when the two hosts
differ. An explicit `--retry-window` overrides the derivation and is
clamped to implementation capacity like before. Reorder window and
half-space guidance from the core spec apply unchanged (the tool keeps
reorder window = 2 × retry window).

## 7. Resolved decisions (reviewed 2026-02-08)

1. Digest: **final-pass** file hash for V1.
2. `FT_START` retries use the spaced-attempt pattern; feedback addressing
   needs nothing special (moot on the unicast profile).
3. `FT_END`/`FT_OK` retries share the same spacing parameter.
4. A second transfer on the same channel after completion: **yes**, keyed
   by `transfer_id`, no teardown required — this prepares for future
   concurrent transfers without major changes or additional channels.
5. Crate shape: **one `carrot-sync` crate** with a library component
   (header codec + transfer state machine, the file-transfer semantics) and
   a binary component (CLI and interactive progress output). Carrot is a
   communication protocol; this tool is a reference application on top of
   it, kept lightweight.
6. Verification: unit + integration tests; P remains reserved for the core
   and transports.
