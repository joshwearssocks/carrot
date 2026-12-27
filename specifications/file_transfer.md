# Carrot file transfer protocol (draft)

Status: DRAFT for review. Not yet normative.

`carrot-file` is a reference application protocol layered on the Carrot core
exactly like the benchmark application: it uses DATA messages on one logical
channel, the reliable sender strategy (per-receiver watermarks, unicast
feedback), the unified `poll(now)` timer, and receiver-liveness reporting.
No core, codec, or frame-format change is required.

## 1. Goals

- Transfer an arbitrary file, sender-initiated, to one receiver per logical
  channel, byte-exact, over lossy networks, without application-level
  per-chunk round trips (the core's reliability does that job).
- Survive mid-transfer sender or receiver loss with an explicit outcome on
  both sides — never silently truncate.
- Bound memory: fixed send arena and fixed receive path independent of file
  size; the file streams from disk.

Non-goals for V1: resume after an aborted transfer, multiple concurrent
transfers per channel, directory trees, compression, deduplication,
authentication (frame type `3` remains reserved for a future auth profile).

## 2. Transfer identity and framing

A transfer is identified by `transfer_id` (64-bit, sender-chosen random).
All messages are ordinary Carrot DATA payloads beginning with a fixed binary
header. Three message kinds:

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
sender-side error (one active transfer per channel).

## 3. Send flow

1. The sender transmits `FT_START` repeatedly until any receiver response
   is observed or a configured retry budget with spaced attempts expires
   (same pattern as the benchmark START rule: spacing, not bursts).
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
   ( refuse if it exists unless overwrite is enabled ) and records the
   declared size and chunk size. A declared size above `--max-size` is
   refused with an error status.
2. Each `FT_DATA` is written at its computed offset (`pwrite` semantics);
   holes from reordering are simply filled later — the file is sparse
   until complete. Payload digest state is maintained by hashing chunks in
   chunk-index order as watermarks commit them; alternatively (reference
   choice) the digest is computed by a final pass over the completed file,
   which is simpler and only linear I/O.
3. On `FT_END`, the receiver verifies chunk count, file size, and digest.
   Match: rename `.part` to the final name and reply `FT_OK`. Mismatch:
   reply `FT_FAIL` with the reason and delete or keep the `.part` file per
   policy (default keep for diagnosis).
4. Duplicate chunks (core may deliver a retransmit before a delayed ACK
   releases) are harmless: same bytes, same offset.

## 5. Status reporting

Both sides print a completion line: `transfer_id`, filename, bytes,
elapsed, throughput, outcome (`ok | digest_mismatch | receiver_lost |
unconfirmed | refused | timeout`), and the core observability counters
(ACKs, retries sent, retry exhausted, evicted, data dropped,
`tx_unconfirmed`). `FT_OK`/`FT_FAIL` are small DATA payloads subject to the
same reliability and retransmission rules.

## 6. Sizing guidance

Chunk size defaults to one Carrot frame payload at the negotiated MTU so
each chunk is one unfragmented frame. Send window and arena MUST satisfy
`retry_window × chunk_size ≤ arena_bytes`; the CLI derives a safe
`retry_window` from `--arena-mb` and chunk size, and refuses combinations
that cannot hold at least one window. Reorder window and half-space
guidance from the core spec apply unchanged.

## 7. Open decisions for review

1. Digest pass location: final-pass file hash (simple, extra read pass) vs
   incremental watermark-ordered hash (no extra pass, more state). Proposal:
   final pass for V1.
2. `FT_START` before or after transport-level feedback learning: proposal —
   same as bench, START announces, feedback map learns from the first frame;
   on the unicast profile this is moot.
3. Receiver should probably rate-limit `FT_OK`-pending `FT_END` retries
   identically to START (spacing parameter shared).
4. Should a receiver be allowed to accept a second concurrent transfer from
   the same sender on the same channel after the first completes without
   STOP? Proposal: yes, distinguished by `transfer_id`, no teardown needed.
5. Crate shape: new `carrot-xfer` library (no_std core logic: header codec +
   state machine) plus `carrot-file` std binary driving it with the chosen
   transport. Alternative: fold everything into one binary. Proposal:
   library + binary, mirroring core/bench separation, so the state machine
   can be unit-tested against the P model traces like conformance does.
