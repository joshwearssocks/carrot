# Carrot Communication Protocol

**Status:** v0.3.0 working draft
**Scope:** Carrot core protocol and transport-independent APIs. The Ethernet/UDP multicast wire format is specified separately in [`ethernet_udp_multicast_spec.md`](./ethernet_udp_multicast_spec.md).

Carrot is a lightweight communication protocol built around maximum-latency QoS and always-on observability. This document defines the core protocol independently of any particular socket, bus, operating system, or application payload format.

The keywords **MUST**, **MUST NOT**, **SHOULD**, **MAY**, and **SHOULD NOT** are normative.

## 1. Goals and principles

1. Participants communicate over logical channels.
2. A channel may use a many-to-many transport such as UDP multicast or CAN bus.
3. Participants may use statically assigned or dynamically discovered participant IDs.
4. A Carrot data frame contains at most one payload chunk. A message may be split across multiple data frames.
5. Every channel has a QoS configuration, including a maximum acceptable latency.
6. Observability is always available:
   - **RX-side observability** is performed by receivers using sequence numbers and receive timestamps.
   - **TX-side observability** uses acknowledgements from receivers.
7. Retry is an independent, optional recovery control and may be used with any observability mode. **Reliable** is a preset, not a fourth observability mode: it requires TX or hybrid observability, enables retry, retries until acknowledgement, and applies backpressure rather than silently dropping frames.
8. Serialization and compression of application payloads are not part of Carrot. Applications choose their own algorithms.
9. Carrot can operate without clock synchronization. Clock synchronization is required only for end-to-end latency measurements and latency-based QoS decisions.
10. The core is suitable for single-threaded and one-thread-per-channel implementations. It does not require heap allocation or an operating system.

## 2. Architecture and transport boundary

### 2.1 Carrot core

The Carrot core owns:

- Carrot frame serialization and parsing.
- Participant sequence numbers and duplicate suppression.
- Payload chunking and reassembly.
- RX/TX/hybrid observability state machines.
- Retry and retransmission state.
- QoS and stale-data policy decisions.
- Participant discovery state.
- RX ingress observability metrics.

The core does **not** own sockets, IP addresses, multicast groups, ports, routing tables, operating-system threads, or application payload serialization.

### 2.2 Upstream transport

An upstream transport is registered with the core for each logical channel. The transport boundary is defined by the following capabilities:

- Report the maximum Carrot frame size supported by the transport.
- Send a Carrot frame byte slice on a channel, optionally to an opaque transport-specific destination.
- Receive a Carrot frame byte slice on a channel, with its source address and ingress timestamp when available.
- Preserve frame boundaries. A transport MUST NOT concatenate or split Carrot frames unless it explicitly implements a transport-specific framing layer outside the core wire format.

The transport may maintain participant-to-address mappings. The core must not depend on IP addresses, TCP connections, socket types, or other transport-specific representations.

Upstream registration MAY provide an opaque source identity, a loopback-suppression indication, and an optional stable transport-assigned participant ID. Participant ID precedence is: an explicit static Carrot configuration ID overrides any transport-assigned ID; otherwise a stable transport-assigned ID is used; otherwise dynamic discovery applies. Transport source identity and loopback handling remain transport responsibilities. Any ID change requires a channel reset and sequence-number reset.

A transport may capture the receive timestamp as early as possible and pass it to the core. If it cannot, the core captures the timestamp immediately upon entry to the upstream-to-core receive API. In either case, the timestamp is an **RX ingress timestamp**, not a timestamp taken after application callback processing.

### 2.3 Logical channels

A logical channel has its own QoS configuration and transport registration. The channel identifier is a core/transport configuration value and is not included in the Carrot wire header. For Ethernet, the UDP multicast group and port identify the channel.

Discovery uses a separate logical discovery channel. Its transport mapping is transport-specific.

## 3. Core ABI and serialization rules

### 3.1 Host-side core ABI

The core API and core data structures MUST use fixed-width integer types for protocol values:

- `u8`, `u16`, `u32`, and `u64` for wire values.
- `usize` only for host-side buffer lengths and sizes, never for wire fields.

The core MUST NOT use native-endian struct casts, packed structs, or compiler bitfields to represent wire data. In particular, a byte buffer MUST NOT be cast directly to a data-frame structure.

Core API values use host byte order. The frame codec converts to and from big-endian wire order using explicit byte operations such as `to_be_bytes` and `from_be_bytes`. This keeps the core ABI independent of host endianness and alignment.

A future C ABI, if required, must be specified separately. It must not expose packed wire structures or bitfields.

### 3.2 Common wire encoding

All multibyte wire integers are **big endian**.

The first two bytes of every Carrot frame contain:

| Bits | Field |
| ---- | ----- |
| 15..14 | Frame type |
| 13..0 | Participant identifier |

Frame types are:

| Value | Meaning |
| ---- | ------- |
| 0 | Data |
| 1 | Acknowledgement or loss report |
| 2 | Discovery |
| 3 | Reserved |

Participant identifiers are 14-bit values throughout this specification. Where an existing field requires a 16-bit container, the upper two bits MUST be zero and the participant ID occupies bits 13..0.

Reserved flag bits MUST be zero when transmitted. Receivers MUST NOT interpret reserved bits as defined semantics.

### 3.3 Payload checksum

The payload checksum covers **only the payload chunk bytes in the current data frame**. It does not cover any header field, including the sequence number, chunk number, flags, timestamp, or payload length.

The v0.2 wire algorithm is **CRC-16/CCITT-FALSE**:

- Polynomial: `0x1021`
- Initial value: `0xFFFF`
- Input and output reflection: false
- Final XOR: `0x0000`
- Check value for ASCII `123456789`: `0x29B1`

The checksum is stored as a big-endian `u16`. The CRC of an empty payload is `0xFFFF`.

A receiver MUST discard a data frame with a checksum mismatch. It MUST NOT acknowledge that frame as received.

### 3.4 Frame lengths and payload limits

The upstream transport reports its maximum supported Carrot frame size. The core uses that value when chunking; the core does not hard-code an Ethernet MTU.

For a data frame:

```text
24 + payload_chunk_size <= upstream_max_frame_size
```

The payload length is the exact number of payload bytes following the 24-byte data header. There is no Carrot padding. If a transport requires padding, the transport must remove it before passing the frame to the core.

## 4. Configuration

### 4.1 Core configuration

| Option | Type | Default | Meaning |
| ------ | ---- | ------- | ------- |
| `LATENCY_METRICS` | boolean | `false` | Enable RX latency samples and receive timestamps in acknowledgement frames. |
| `OBSERVABILITY_STRATEGY` | `RX`, `TX`, or `HYBRID` | `RX` | Select receiver feedback: gap/NACK reports, per-frame ACKs, or cumulative ACKs. This does not by itself enable retransmission. |
| `RETRY_ENABLED` | boolean | `false` | Enable retransmission. RX retry is NACK-driven only; TX/hybrid retry also uses ACK/timeout-driven retransmission. |
| `RELIABLE` | boolean | `false` | Enable the reliable preset. Valid only with `TX` or `HYBRID` and `RETRY_ENABLED=true`; retry until ACK and apply backpressure instead of dropping on a full window/pool. |
| `LATENCY_DEADLINE` | `u32` microseconds | `1_000_000` us (1 s) | Maximum acceptable end-to-end latency. |
| `STALE_DATA_POLICY` | `DROP`, `ALL`, or `LATEST` | `DROP` | Determine handling of late and superseded data. |
| `RETRY_PERIOD` | `u32` microseconds | `10_000` us (10 ms) | Minimum time between retries of an unacknowledged frame. |
| `TOTAL_RETRIES` | `u16` | `3` | Maximum retries per original frame in non-reliable retry mode; the original transmission is not counted. The reliable preset retries until ACK and does not exhaust this budget. |
| `HYBRID_ACK_INTERVAL` | `u32` frames/chunks | `8` | Number of newly received frames/chunks between periodic hybrid ACKs. |
| `RETRY_WINDOW` | `u16` frames | `8` | Maximum number of unacknowledged frames retained by a sender. In RX retry mode this is a bounded, best-effort retransmission cache; oldest entries are evicted when full. |
| `REORDER_WINDOW` | `u16` frames | `8` | Maximum sequence span buffered by a receiver before a gap is declared. |
| `REORDER_TIMEOUT` | `u32` microseconds | `50_000` us (50 ms) | Time allowed for out-of-order frames and retries before a gap is considered permanent. |
| `FLOW_CONTROL_ADVERTISE` | `bool` | `false` | Receiver appends the flow-control block (6.1) to every acknowledgement it emits (6.4). Acted on only by reliable-preset senders. |
| `MESSAGE_TIMEOUT` | `u32` microseconds | `1_000_000` us (1 s) | Maximum time allowed to complete an incomplete fragmented message. |
| `DISCOVERY_WINDOW_US` | `u32` microseconds | `1_000_000` us | Dynamic candidate discovery window. |
| `DISCOVERY_ANNOUNCE_PERIOD_US` | `u32` microseconds | `1_000_000` us | Established announcement period; `0` disables periodic re-announcements. |
| `DISCOVERY_RETRY_PERIOD_US` | `u32` microseconds | `200_000` us | Discovery retransmission period. |
| `DISCOVERY_MAX_RETRIES` | `u16` | `2` | Retries after the original discovery transmission. |
| `DISCOVERY_BACKOFF_MIN_US` | `u32` microseconds | `100_000` us | Minimum randomized reassignment backoff. |
| `DISCOVERY_BACKOFF_MAX_US` | `u32` microseconds | `900_000` us | Maximum randomized reassignment backoff. |
| `NACK_REPORT_DELAY_US` | `u32` microseconds | `100` us | Maximum RX-strategy loss-report holdoff (see 7.1). TX/hybrid loss reports are not delayed. |
| `NACK_DELAY_DEADLINE_FRACTION` | percent | `10` % | Caps the effective RX loss-report holdoff at this fraction of `LATENCY_DEADLINE` (see 7.1). |
| `MAX_TRACKED_RECEIVERS` | `u16` | `16` | Reliable preset: maximum receivers held in the sender's per-receiver release table (see 7.6). |
| `RECEIVER_LIVENESS_TIMEOUT_US` | `u32` microseconds | `1_000_000` us | Reliable preset: a tracked receiver that has not fed back within this interval raises a receiver-liveness event (see 7.6). `0` disables the event. |
| `POLL_INTERVAL_US` | `u32` microseconds | derived | Upper bound the integrator MUST honor between `poll(now)` calls: `min(RETRY_PERIOD, REORDER_TIMEOUT, DISCOVERY_RETRY_PERIOD)` (see 4.3). |

`HYBRID_ACK_INTERVAL`, `RETRY_WINDOW`, `REORDER_WINDOW`, `REORDER_TIMEOUT`, and `MESSAGE_TIMEOUT` apply to the corresponding hybrid/RX state machines. `STALE_DATA_POLICY=ALL` does **not** implicitly enable retry or the reliable preset; those controls are independent.

**Combined window arithmetic (normative).** Sender retention and receiver reorder buffering share one 16-bit sequence space whose unambiguous half is 32768. A conforming configuration MUST satisfy

```text
RETRY_WINDOW + REORDER_WINDOW < 32768
```

so that a retained frame and a reordered frame for the same sender can never occupy opposite sides of the half-space boundary and be misclassified. Larger spans require a loss-report/retry sojourn argument documented against the specific deployment; the reference validation rejects any configuration violating the inequality above.

These are v0.2 defaults, not compile-time constants. Every value is an ordinary per-channel `CoreConfig` field and can be overridden by the embedding application. A discovery announcement period of `0` suppresses only periodic re-announcements; the initial establishment announcement and responses to explicit `ANNOUNCE_REQUEST` messages are still sent. The discovery retry ordinal increments modulo 256 for each discovery transmission and resets when a new participant ID is assigned.

The core does not own an allocator or implement a cache policy. The firmware integrator supplies every buffer and buffer pool, including retry/reorder/reassembly state and header/scratch storage, and controls placement, alignment, cache/DMA attributes, and lifetime. Carrot uses the provided memory as supplied; it does not allocate, cache, align, or relocate it on its own. TCM placement and flags such as `no_cache` are firmware/transport concerns, not core configuration. Any copy required by an explicit assemble/chunk API is separate from memory management and must be documented. No hidden heap allocation is permitted.

Durations in configuration are microseconds unless explicitly stated otherwise. Wire timestamps are nanoseconds since the Unix epoch. Conversions between the two MUST use a `u64` intermediate to avoid overflow.

### 4.2 Time

A data frame's `origin_timestamp_ns` is supplied by the application when the payload is submitted. Its unit is **nanoseconds since the Unix epoch**. If the application omits the timestamp for a sample, the core samples its own clock when the message is queued and uses that value. Application-provided timestamps, including hardware event-capture timestamps, are preserved unchanged. All chunks and retries of one message use the same selected origin timestamp.

The core does not synchronize or correct clocks. The clock source is supplied by the embedding application or transport; sampling the core clock does not imply cross-node clock synchronization.

A node's clock-synchronization state is outside the core. A node MAY set `TIME_MISALIGN` when it cannot provide a usable synchronized timestamp. A receiver sets `TIME_MISALIGN` in an acknowledgement when it cannot validate the origin timestamp or compute a valid latency.

The core NEVER changes its clock, its clock-synchronization state, or any time-related configuration as a side effect of receiving a frame. Clock state is only ever changed by explicit configuration through the embedding API.

Without synchronized clocks:

- Sequence observability, duplicate suppression, retries, and discovery continue to operate.
- Origin-to-receive latency is reported as unavailable.
- Latency-based deadline enforcement cannot be performed.

#### Randomness supplied by the caller

The core contains no PRNG and imposes no entropy-source requirement. Every randomized protocol behavior — dynamic candidate ID selection, candidate-reassignment backoff, announcement jitter, and the RX loss-report holdoff draw (7.1) — takes its value from the integrator at the API call site or from a registered draw callback. For any supplied vector of draw values the core is fully deterministic. A companion helper library outside the core MAY auto-populate these values with appropriate distributions; every individual value MUST remain overridable with a fixed value (a fixed candidate ID, zero jitter, a fixed backoff) so deterministic tests and RNG-less targets are first-class uses. The helper library is a binding concern and is never referenced by normative protocol text.

### 4.3 Time model and the unified poll contract

The core has no clock of its own. All time-dependent protocol behavior — retry pacing (7.4), gap declaration by reorder timeout (7.1), message assembly timeout (5.4), discovery windows, backoffs and periodic announcements (9), and reliable receiver liveness (7.6) — is driven through a single time entry point:

```text
poll(now)
```

where `now` is a monotonically nondecreasing value on the same microsecond time base as the configured timeouts and the timestamps passed to the send/receive APIs.

The integrator MUST call `poll(now)`:

1. once after each receive batch, and
2. at least once per `POLL_INTERVAL_US = min(RETRY_PERIOD, REORDER_TIMEOUT, DISCOVERY_RETRY_PERIOD)` whenever frames are in flight.

Per call, the core guarantees to: evaluate retry eligibility (7.4), declare and (re-)report gaps whose timers have expired (7.1), expire stalled assemblies (5.4), advance discovery state machines (9), and evaluate receiver liveness (7.6). If the integrator polls slower than `POLL_INTERVAL_US`, exactly this behavior degrades — retries, gap reports, timeouts, and liveness events fire late — while data-path processing of arriving frames remains unaffected. No time-dependent normative rule elsewhere in this document may assume any time-driven core action outside `poll(now)`.

## 5. Data frames

### 5.1 Wire layout

A data frame has a 24-byte header followed by its payload chunk.

| Byte offset | Size | Field |
| ---------- | ---- | ----- |
| 0 | 2 | Frame type `0` in bits 15..14; sender participant ID in bits 13..0 |
| 2 | 2 | `sequence_number` |
| 4 | 1 | `data_flags` |
| 5 | 1 | `subsequence_number` |
| 6 | 2 | Payload chunk CRC16 |
| 8 | 8 | `origin_timestamp_ns` |
| 16 | 4 | `payload_chunk_size` |
| 20 | 4 | `chunk_number` (formerly `group_sequence_number`) |
| 24 | X | Payload chunk |

### 5.2 Data flags

| Bit | Flag | Meaning |
| --- | ---- | ------- |
| 0 | `TX_RETRY` | This is a retransmission of an earlier frame with the same sequence number. |
| 1 | `TIME_MISALIGN` | The sender cannot provide a usable synchronized origin timestamp. |
| 2 | `SEQUENCE_ROLLOVER` | Sticky epoch bit: this instance is past its first sequence epoch (see below). |
| 3 | `MORE_FRAMES_IN_GROUP` | At least one subsequent chunk belongs to the same message. |
| 4 | `REQUEST_ACK` | The receiver must acknowledge this frame immediately on acceptance, bypassing strategy batching (see below, 6.3, 7.3). |
| 5..7 | Reserved | Must be zero. |

**`SEQUENCE_ROLLOVER` is a sticky per-frame epoch bit, not a wrap event flag.** The bit is `0` on every frame of a sender instance's first epoch and `1` on every frame of every subsequent epoch — that is, on all frames once the sequence has wrapped, not only on the wrap frame. Rules:

- A retry preserves the bit unchanged from the retained original, even if the sender has since wrapped; a bit mismatch between a retry and the receiver's tracked bit therefore means *stale retransmission*, not a new instance.
- A conforming sender's bit never transitions `1 → 0` during an instance lifetime. It returns to `0` only when the sender instance resets (new session or `initial_sequence` restart). A participant configured to start past a wrap (`initial_wrapped`) begins with the bit already set.
- Receivers MUST use the bit for session identity per 5.3. A `1 → 0` transition observed on a non-retry frame is definite evidence of a new sender instance. A `1 → 0` bit on a retry frame is not: it is a stale pre-wrap retransmission and follows duplicate/late handling only.

For data frames, `subsequence_number` is the retry ordinal modulo 256. The original frame uses `0`; each retry increments it modulo 256. It is informational and MUST NOT be used for duplicate detection. Duplicate detection is based on the sender, sequence number, and receiver window.

**`REQUEST_ACK` is selective acknowledgement urgency.** A receiver that accepts a data frame with `REQUEST_ACK` set — as a new frame or as a duplicate eligible for release-assist (7.4) — emits its strategy acknowledgement covering that frame without waiting for `HYBRID_ACK_INTERVAL`, teardown flush, or any other batching condition. Acknowledgement emission obeys the same epoch-bit match rule as release-assist: a stale retransmission with a mismatched bit never triggers it. Under the TX strategy the flag changes nothing (frame ACKs are already immediate). Under hybrid the receiver emits the cumulative watermark ACK at once; several flagged frames accepted within one processing pass MAY be covered by a single watermark ACK, and the interval counter resets as if the interval had elapsed. Under the RX strategy the receiver emits a single frame acknowledgement (`RX_OK`) for the flagged frame — an explicit, application-opt-in exception to RX silence; unflagged RX data remains silent and RX still cannot use the reliable preset. `REQUEST_ACK` is preserved unchanged on retransmissions of the frame, so a lost acknowledgement self-heals on the next retry. The queue API accepts it as a per-message option (default false).

### 5.3 Sequence numbers and session identity

`sequence_number` identifies a frame from a particular sender, including a frame that contains only one chunk of a message.

For each new frame or chunk:

1. Use the next sequence number for that sender.
2. Increment the sequence number modulo 65536.
3. Retries reuse the original sequence number, payload, and epoch bit.

#### Receiver session state

Per origin, a receiver's tracking state is `(epoch_bit, expected)` plus the pending reorder buffer, assembly state, and bounded delivered history. Sequence comparisons use half-space arithmetic: a frame whose distance from `expected` (modulo 65536) is less than 32768 lies in the **forward** half-space (not yet accounted for); a distance of 32768 or more lies in the **backward** half-space (already accounted for by the current instance, whether delivered, buffered past, or permanently abandoned).

Receivers classify each valid data frame using the sticky epoch bit and the half-space rule, in this order:

1. **Epoch bit `1 → 0` on a non-retry frame** — definite new instance for that origin. The receiver MUST atomically reset all slot state for that origin (`expected`, pending buffer, assembly state, delivered history, gap state), taking the frame as the instance's first frame. A partial reset is non-conforming.
2. **Epoch bit `1 → 0` on a retry frame** — a stale retransmission of the previous epoch. Process as backward-half-space duplicate/late (below); never reset, never deliver as new.
3. **Epoch bit `0 → 1`** — wrap of the continuing instance. Shift the tracked bit and continue.
4. **Bit unchanged, forward half-space** — normal in-order/reorder processing.
5. **Bit unchanged, backward half-space** — duplicate-or-late handling per 7.4. One exception, the consecutive-run rule: two or more consecutive non-retry frames that each advance within the backward half-space (each exactly one past the previous) MUST be treated as a new instance and reset the slot. `TX_RETRY` frames are exempt, so ordinary retransmission cannot drive the detector. This covers a restarted instance inside the epoch bit's blind spot (restarted before ever wrapping). One backward frame alone MUST NOT reset.
6. **`ID_ESTABLISHED` observed for the origin** (discovery) — MUST NOT reset live per-origin state; periodic announcements would otherwise erase state on every hello. Observing it MAY pre-create a clean slot for an origin that has no state yet, and for a reliable sender it joins that origin to the tracked-receiver set (7.6). Slot resets arise only from rules 1 and 5; a receiver that misses the new instance's first frame is covered by the epoch-bit and consecutive-run rules, not by the announcement itself.

Duplicate/recognition and release-assist ACK emission per 7.4 apply only when the frame's epoch bit matches the receiver's tracked bit for that origin. A bit-mismatched stale frame is discarded silently under this rule — it can never release or reset the current instance's state.

Documented corners of this scheme: a sender that double-wraps while a receiver is idle reads as continuation (harmless — an idle slot reset is invisible); a restarted instance that wraps before the receiver ever sees it is indistinguishable from a wrap; and replayed old-instance streams can drive K=2 resets — see the trust model (12.1).

### 5.4 Chunking and message boundaries

In v0.2, `chunk_number` is a **one-based chunk ordinal**, not a total chunk count:

- `chunk_number = 0`: the frame contains a complete, unfragmented message.
- `chunk_number = 1`: first chunk of a multi-frame message.
- `chunk_number = n > 1`: subsequent chunk ordinal within the same message.
- `MORE_FRAMES_IN_GROUP = 1`: another chunk follows in the same message.
- `MORE_FRAMES_IN_GROUP = 0`: this is the final chunk, or the frame is unfragmented.

For example:

```text
seq=10 chunk=0 MORE=0    unfragmented message
seq=11 chunk=1 MORE=1    first chunk of a fragmented message
seq=12 chunk=2 MORE=0    final chunk of that message
seq=13 chunk=0 MORE=0    next unfragmented message
seq=14 chunk=1 MORE=1    next fragmented message
```

The next new message starts with `chunk_number` 0 or 1, and its first `sequence_number` is exactly one greater than the final chunk's sequence number. A new `chunk_number = 1` before the previous message has ended, or a message boundary with a non-consecutive sequence number, indicates an incomplete or invalid message.

A receiver MUST NOT deliver a partial fragmented message as a complete message. If sequence gaps make the message chunking indeterminate, the core reports an incomplete message and applies the configured reassembly policy.

When an arriving chunk lies beyond the reorder window — the same condition that declares a gap for unfragmented frames (7.1) — the receiver declares the gap, reports the in-flight assembly as incomplete immediately (without waiting for `MESSAGE_TIMEOUT`), resets assembly state, and advances `expected` to the new frame. An unresolved declared range is re-reported at most once per `REORDER_TIMEOUT` (7.1), so a stale boundary cannot produce repeated incomplete-message reports.

No total payload length is present in the Carrot data header. A core reassembly implementation therefore needs either:

- a sufficiently large caller-provided reassembly buffer, or
- a streaming mode in which the application consumes chunks as they arrive and tracks message completion itself.

An incomplete assembly is reported when a new message boundary is observed or when `MESSAGE_TIMEOUT` expires since the last received chunk, whichever comes first.

## 6. Acknowledgement and loss-report frames

### 6.1 Wire layout

An acknowledgement frame has an 8-byte base header, an optional 8-byte receive timestamp, and an optional 4-byte flow-control block. Options are appended in fixed order (timestamp, then flow control); when `RX_TIMESTAMP_PRESENT` is clear, the flow-control block begins at byte offset 8.

| Byte offset | Size | Field |
| ---------- | ---- | ----- |
| 0 | 2 | Frame type `1` in bits 15..14; acknowledging receiver participant ID in bits 13..0 |
| 2 | 2 | Origin participant ID, stored in the low 14 bits; upper bits zero |
| 4 | 2 | `origin_sequence_number` |
| 6 | 1 | `ack_flags` |
| 7 | 1 | `subsequence_number` |
| 8 | 8 | Optional RX ingress receive timestamp, nanoseconds since Unix epoch |
| 16 | 2 | Optional free reorder slots, present with `FLOW_CONTROL_PRESENT` after the timestamp |
| 18 | 2 | Optional free reassembly bytes in 256-byte units (saturating), same presence condition |

The presence flags are `RX_TIMESTAMP_PRESENT` and `FLOW_CONTROL_PRESENT`. The frame length MUST be exactly `8 + 8×RX_TIMESTAMP_PRESENT + 4×FLOW_CONTROL_PRESENT` bytes — 8, 12, 16, or 20. Any other length is a frame parse error (event code 14). `LATENCY_METRICS=true` causes compliant senders to set this flag and include the timestamp.

### 6.2 Acknowledgement flags

| Bit | Flag | Meaning |
| --- | ---- | ------- |
| 0 | `RX_OK` | The described frame, or cumulative range, was received successfully. |
| 1 | `RX_LATE` | The described frame exceeded the receiver's latency deadline. |
| 2 | `RX_SKIPPED` | This is a loss report for a missing sequence range. |
| 3 | `TIME_MISALIGN` | The receiver cannot validate timing or latency information. |
| 4 | `RX_TIMESTAMP_PRESENT` | The optional receive timestamp is present. |
| 5 | `ACK_CUMULATIVE` | The acknowledgement covers all frames through `origin_sequence_number`. |
| 6 | `FLOW_CONTROL_PRESENT` | The optional flow-control block is present (6.1, 6.4). |
| 7 | Reserved | Must be zero. This is the last unassigned acknowledgement flag bit; future ACK options require a layout change. |

### 6.3 Acknowledgement semantics

There are three kinds of acknowledgement/loss report:

1. **Frame acknowledgement** (`ACK_CUMULATIVE=0`, `RX_SKIPPED=0`):
   - `origin_sequence_number` identifies the received data frame.
   - `RX_OK` indicates successful receipt.
   - `RX_LATE` may be set in addition to `RX_OK`.

2. **Cumulative acknowledgement** (`ACK_CUMULATIVE=1`, `RX_SKIPPED=0`):
   - `origin_sequence_number` is the highest contiguous sequence number received from the origin participant.
   - It acknowledges every frame from the previous cumulative acknowledgement through that sequence number.
   - A cumulative acknowledgement with `RX_SKIPPED=1` is invalid; gap information is sent separately.

3. **Loss report** (`RX_SKIPPED=1`, `ACK_CUMULATIVE=0`):
   - `origin_sequence_number` is the **first missing sequence number**, not necessarily a received frame.
   - `subsequence_number` is the number of consecutive missing frames in this report, from 1 through 255.
   - If a gap contains more than 255 missing frames, the receiver sends multiple loss reports, each describing the next consecutive range.
   - `RX_OK` is not set on a loss report.

### 6.4 Receiver flow control advertisement

The flow-control block carries the receiving core's instantaneous capacity, measured at the moment the acknowledgement's coverage was computed: free reorder slots (frames still bufferable ahead of the receiver's position) and free reassembly bytes in 256-byte units, saturating. The block MAY appear on any acknowledgement kind, including loss reports; a sender refreshes its view of that receiver from the most recent acknowledgement carrying the block. Interpretation is **atomic with coverage**: the headroom is valid as of the acknowledgement's watermark/coverage point, and sender clamps count frames unacknowledged beyond that point.

Only the reliable preset (7.5) acts on advertisements. A sender clamps unacknowledged outstanding frames toward the tracked set to the minimum advertised free slots across tracked receivers that advertise, and outstanding unacknowledged payload bytes to the minimum advertised byte headroom. A receiver that never advertises (RX strategy, a pre-revision implementation, or `FLOW_CONTROL_ADVERTISE=false`) is treated as unconstrained within configured windows; no version negotiation is required. Senders MUST NOT act on flow control outside the reliable preset.

**Zero-headroom probe.** When release is blocked and the blocking tracked receivers advertise zero (or no) headroom, the sender MAY periodically queue a small frame with `REQUEST_ACK` to solicit a fresh acknowledgement carrying current headroom — the analogue of TCP's zero-window probe. Receiver liveness rules (7.6) bound how long a sender waits on a silent receiver.

The acknowledging receiver's participant ID is in the first word. The data sender's participant ID is in the origin participant ID field. On a many-to-many transport, other nodes MAY observe these frames, but only the origin participant identified by `origin_participant_id` processes an acknowledgement or loss report. Other participants MUST ignore it for recovery purposes. The transport profile may steer acknowledgement/loss frames point-to-point (unicast feedback); this requires no wire-format change because acknowledgement frames are already addressed by participant ID.

Acknowledgement frames are best-effort at the Carrot layer. In TX/hybrid retry mode their loss is handled by retry timers and subsequent loss reports; RX retry uses subsequent loss reports only and never timer-only retransmission. Carrot does not acknowledge acknowledgements.

## 7. Observability and recovery state machines

Observability, retry, and reliability are separate axes. The following matrix is normative:

| Observability mode | Receiver feedback | Sender behavior with `RETRY_ENABLED` | Window/pool behavior |
| ---- | ---- | ---- | ---- |
| RX | Gap/NACK reports for detected and declared gaps (7.1) under the RX holdoff, many-to-many on the channel, unaccounted; no positive data ACK except for `REQUEST_ACK`-flagged frames (5.2) | Retransmit only entries requested by a NACK when retry is enabled; never retransmit merely because a timer expired | Best-effort bounded retry cache; evict oldest entries when full and count `retry_evicted`. RX cannot use the reliable preset. |
| TX | Positive ACK for every valid received data frame, plus gap/NACK reports for detected and declared gaps; per-receiver release accounting (7.6) | Retransmit on NACK or after `RETRY_PERIOD` without ACK only when retry is enabled, paced per 7.4 | Non-reliable retry uses the bounded retry budget and explicit exhaustion handling. Reliable mode retries until every tracked receiver acknowledges and applies backpressure. |
| Hybrid | Periodic cumulative ACKs, final-chunk/teardown ACKs, immediate ACKs for `REQUEST_ACK`-flagged frames (5.2), plus gap/NACK reports for detected and declared gaps; per-receiver release accounting (7.6) | Retransmit on NACK or after `RETRY_PERIOD` without cumulative/frame ACK only when retry is enabled, paced per 7.4 | Same retry and reliable rules as TX. |

An observability mode alone never causes a retransmission. ACK and NACK reports are observability feedback in every mode and are emitted for detected and declared DATA-sequence gaps regardless of whether retry is enabled. Retry controls only whether the sender acts on a NACK or schedules timer-driven retransmission. A NACK reports an observed DATA gap, not a missing ACK: if DATA was received but its ACK was lost, no NACK is generated for that ACK loss. Conversely, enabling retry does not turn RX into TX: RX feedback remains untracked — no receiver tracking set, no per-receiver watermarks (7.6) — and the single unaccounted ACKs of `REQUEST_ACK`-flagged frames (5.2) do not change that, so RX cannot provide the ACK-driven release/backpressure guarantees of the reliable preset.

**Group semantics are explicit.** RX/NACK is the many-to-many model: reports and retransmissions are visible to the group, duplicates are free, and no delivery or recovery promise is made beyond observability. TX/hybrid reliability is per-receiver accounting over a shared channel (7.6): the release rule, not retransmission addressing, provides correctness. A sender using unicast feedback (transport profile) MAY unicast a retransmission to only the requesting receivers or resend to the group; both are conforming because retention is decided by the per-receiver watermarks.

### 7.1 RX-side observability

RX-side observability is always available, regardless of the selected acknowledgement strategy. "RX-side" here means *receiver-side* mechanics shared by all three strategies; reliable-preset carve-outs appear in this section because the preset constrains receiver-side behavior it defines — `expected` advance, declaration, and cumulative-ACK honesty — on the receivers of TX/hybrid links.

For each sender, a receiver maintains:

- The next expected sequence number.
- A bounded reorder buffer.
- Duplicate and gap state.
- Optional fragmented-message assembly state.
- RX ingress metrics.

A higher sequence number is initially treated as potentially out of order. A valid data frame arriving with a sequence number ahead of `expected` **detects** the range `[expected, sequence)` — frames not (yet) received. Detection immediately produces one loss report under every strategy (regardless of whether retry is enabled), subject to the reporting bounds below, and does **not** advance `expected`, count a gap metric event, or mark any frame late, abandoned, or delivered. A detected range is resolved silently when the last missing frame of the range arrives; resolution cancels a pending, unfired RX holdoff report and cancels scheduled re-reports.

A gap is **declared** when the reorder window overflows or when `REORDER_TIMEOUT` expires with the range still unresolved (evaluated in `poll(now)`, 4.3). Declaration produces the gap event under every strategy. Reporting bounds are shared across the detected and declared phases of one range: exactly one report, then at most one re-report per `REORDER_TIMEOUT` while unresolved; a detected range that later declares purchases no fresh report beyond that bound. A pending re-report is cancelled when a retransmission covering the declared range is received. Pure in-window reordering — every missing frame arrives before `REORDER_TIMEOUT` — never becomes a declared gap: no gap event, no late counting, no abandonment, and only the single early loss report at detection time.

**Loss-report holdoff (RX strategy only).** A gap detected or declared under the RX strategy delays its loss report by a uniform-random holdoff in `[0, effective_delay_max]`, where

```text
effective_delay_max = min(NACK_REPORT_DELAY_US, LATENCY_DEADLINE × NACK_DELAY_DEADLINE_FRACTION / 100)
```

The draw is integrator-supplied (4.2). If a retransmission covering the declared range arrives during the holdoff, the report is cancelled (the shared retransmission served everyone). Holdoff expiry is evaluated in `poll(now)`. TX and hybrid gap reports are emitted immediately with no holdoff: under 7.6 they are per-receiver recovery requests, so delaying them adds latency without suppression benefit. At LAN round-trip times the holdoff guarantees report-storm spreading, not full suppression; suppression beyond one round trip comes from the cancel-on-retransmit and re-report bounds above. RTT-adaptive tuning is out of scope for v0.3.

Any resulting duplicate retries are harmless and are ignored. Gap metric events are coalesced once per declared range; this does not change wire behavior — loss reports are still emitted for every consecutive 255-frame chunk, and receivers must not drop chunks to reduce event-queue pressure.

A missing frame that arrives after the gap was declared as permanent is counted as late and is not delivered as a new frame. If stale policy `ALL` accepts late data, the application MAY receive it as late data, but it MUST NOT be treated as a new sequence number.

**Reliable preset never abandons through the watermark.** A receiver operating under a reliable TX/hybrid configuration (7.5) applies a stricter declaration rule: timeout declaration MUST NOT advance `expected` past unresolved holes: the receiver keeps the range reported (re-reporting under the shared bound) and its cumulative ACK watermark stays strictly below the oldest unresolved detected-or-declared position, so no cumulative acknowledgement releases a sender entry for a frame the receiver has not received. The reorder-window **overflow** branch keeps declare-and-advance behavior: it is a capacity condition, and reliable configurations MUST size it out of reach (`REORDER_WINDOW` at least `RETRY_WINDOW` plus the sender's maximum burst ahead of cumulative ACKs).

### 7.2 TX-side observability

In `TX` mode:

1. The receiver sends a frame acknowledgement for every valid received data frame.
2. TX and hybrid tracking retains unacknowledged counts even when retry is disabled. Retained retransmission entries are required only when retry is enabled and must fit the configured window and fixed storage. With retry disabled, tracking is observational only: it does not retransmit, exhaust entries, or apply retry-window backpressure; sequence-based ACK accounting covers fixed-array overflow. ACK and loss-report counters are collected in every mode.
3. If retry is enabled and an acknowledgement is not received within `RETRY_PERIOD` measured from the frame's first transmission (see 7.4 retry clock), the sender retransmits the frame with the same sequence number, subject to the pacing rule in 7.4. In the reliable preset this continues until every tracked receiver acknowledges.
4. In non-reliable retry mode, a retry is sent at most `TOTAL_RETRIES` times. With retry disabled, retry timers do not retransmit or exhaust entries; unacknowledged entries remain until an ACK or a protocol `reset`. In reliable mode, entries are released per the per-receiver accounting of 7.6.
5. A cumulative or frame acknowledgement releases the corresponding sender buffer entries — in the reliable preset only when every tracked receiver's watermark is at or past the frame (7.6). Cumulative-ACK frame counts are computed relative to the sender's own first-sent sequence, never in absolute sequence space, so a sender with a non-zero `initial_sequence` accounts correctly.
6. Receivers still record RX ingress metrics; TX acknowledgements do not replace those metrics.

The core exposes an `ObservabilityStats` snapshot containing the strategy, retry and reliable state, ACK frames received, loss reports received, retries sent, retry exhaustions, RX retry-cache evictions, queued and acknowledged frame counts, and the current unacknowledged count. With the reliable preset the snapshot additionally exposes per-tracked-receiver entries (receiver ID, cumulative watermark, last-feedback time, liveness state). `tx_unconfirmed` is defined as the maximum across tracked receivers of (queued − watermark); with no tracked receivers it is the sender's own unacknowledged count. Exact and cumulative ACK handling suppresses duplicate accounting, including retry-array overflow and sequence wraparound. Counters are reset with the other protocol state by the `reset` operation (10.6).

### 7.3 Hybrid observability

`HYBRID` is intended for transfers that need reliability with lower acknowledgement overhead, such as file transfer.

In `HYBRID` mode:

1. A receiver sends a cumulative ACK every `HYBRID_ACK_INTERVAL` newly received frames/chunks from a sender, provided the highest contiguous sequence number has advanced since the previous cumulative ACK. A `REQUEST_ACK`-flagged frame (5.2) triggers the cumulative ACK immediately and resets the interval counter.
2. A receiver sends a cumulative ACK at the final chunk of a fragmented message. Unfragmented messages use the interval rule rather than forcing an ACK on every message; a final cumulative ACK is emitted at teardown for any remaining partial interval.
3. A receiver sends loss reports for detected and declared gaps (7.1) regardless of whether retry is enabled, without waiting for the periodic interval. These reports are observability feedback; the sender acts on them for recovery only when retry is enabled.
4. The sender retains a fixed window of at most `RETRY_WINDOW` unacknowledged frames when retry is enabled.
5. With retry enabled, the sender retries unacknowledged frames after `RETRY_PERIOD`, up to `TOTAL_RETRIES` in non-reliable mode and until ACK in reliable mode.
6. If the sender window is full during retry, transmission applies backpressure or returns a window-full error; the core MUST NOT silently overwrite an unacknowledged frame. Reliable mode requires the embedding application to wait/poll until an ACK releases space. Hybrid count tracking is active even when retry is disabled; only retransmission-entry retention, the retransmission action, and retry-window enforcement require retry to be enabled.
7. Receivers still record RX ingress metrics in every mode. The same `ObservabilityStats` snapshot exposes cumulative/frame ACK receipts, loss reports, retries sent, retry exhaustions, and unacknowledged frames to the embedding application.

The sender and receiver window sizes are local configuration values. A reliable hybrid application must configure compatible window and buffer limits; no window negotiation is implied by this draft.

### 7.4 Retries and duplicates

A retry MUST preserve:

- Sender participant ID.
- Sequence number.
- Chunk number.
- Payload bytes and payload length.
- Payload checksum.
- Origin timestamp.
- `MORE_FRAMES_IN_GROUP` and other original message semantics.
- The frame's sticky `SEQUENCE_ROLLOVER` epoch bit (5.2).

#### Send state and the retry clock

Every tracked (retained) frame has explicit send state `Queued → Sent`. `last_sent_ns` is set when the frame is first successfully handed off to the transport by a flush; that timestamp is the single reference point for `RETRY_PERIOD` spacing and for the fast-retransmit precondition below. Entries in state `Queued` are never retry-eligible at any age: `poll(now)` skips them, a frame that never leaves the queue never generates retry traffic or `retries_sent` increments, and a queue stall is an application-owned backpressure condition, not simulated loss. Window admission and backpressure deliberately count frames from queue time (a true bound on committed storage) while retry timers count from first send. A transport partial-send remainder does not revert a frame to `Queued`.

#### Acting on a loss report; fast retransmission

When retry is enabled, the sender retains retry candidates. On an `RX_SKIPPED` loss report, it schedules every retained frame in the reported missing range for retry, subject to the retry window and retry limits. Already acknowledged (reliably released) frames are not retried. In RX mode only these NACK-requested entries are eligible for retransmission; timer expiry alone is not eligible.

Retransmission pacing is exactly one fast retransmit per frame:

- A loss report for a frame whose original has been sent but which has **never been retransmitted** MAY trigger an immediate retransmission — the fast retransmission — exempt from the `RETRY_PERIOD` spacing floor. It sets `TX_RETRY`, increments the retry ordinal, and counts against `TOTAL_RETRIES` like any retry.
- All subsequent retransmissions of that frame, regardless of trigger (loss report or expiry), MUST be separated by at least `RETRY_PERIOD`. A second loss report for the same frame cannot purchase a second spacing exemption.

Together with the re-report bound of 7.1 this caps any frame at roughly two retransmissions per `RETRY_PERIOD` under adversarial reporting.

#### Exponential backoff for expiry-driven retransmissions

Time-driven (expiry) retransmission decisions use a per-frame backoff on top of the `RETRY_PERIOD` floor. For a frame retransmitted `k` times already, its next expiry is due only when at least `RETRY_PERIOD x 2^min(k,6)` has elapsed since its most recent transmission. The exponent counts that frame's retransmission attempts (any trigger) and is forgotten when the frame is released. Loss-report-driven decisions keep the flat `RETRY_PERIOD` floor rules above; a requested repair is never additionally delayed by this backoff. Backoff bounds duplicate volume toward a stalled receiver so that retained-but-unacknowledged frames cannot themselves flood the path or a receiver socket while they await repair.

#### Per-period timeout repair budget

Time-driven retransmissions are additionally bounded per sender per `RETRY_PERIOD`: within any period a sender emits at most `max(1, RETRY_WINDOW div 4)` expiry-driven retransmissions, selected oldest-sequence-first from the due set. Entries deferred by the budget stay due and are served in later periods. Retransmissions scheduled by loss reports (including the fast retransmission) neither consume nor reduce this budget. Period accounting resets at each `RETRY_PERIOD` boundary observed by `poll(now)` / retry evaluation.

Because RX has no positive ACK, its retry cache is best-effort: when `RETRY_WINDOW` is full, the oldest candidate is evicted, `retry_evicted` is incremented, and its payload may be released. Eviction is cache release, not a retry-exhaustion event, and a later NACK for an evicted frame cannot be satisfied.

Gap metric events are coalesced once per declared range. This does not change wire behavior: loss reports are still emitted for every consecutive 255-frame chunk, and receivers must not drop chunks to reduce event-queue pressure.

#### Duplicate recognition (half-space rule) and release-assist ACKs

A valid-CRC data frame whose sequence lies in the backward half-space of the receiver's `expected` (5.3) MUST NOT be delivered as a new sequence, regardless of delivered-history contents. Such frames are counted as duplicate-or-late.

Backward-half-space frames with an epoch bit matching the receiver's tracked bit MUST be acknowledged so a sender's retained buffer can be released when the original ACK was lost:

- TX strategy: a frame ACK for that sequence.
- Hybrid strategy: a cumulative ACK at `expected − 1`. Under watermark semantics this is honest — everything below `expected` is done with (delivered or permanently abandoned) — and a single frame releases a backlog of lost-ACK entries.
- RX strategy: silent discard (RX has no positive data ACK).

A receiver ACKs nothing for a CRC-invalid frame (3.3), so the sender keeps retrying it. TX_RETRY frames for sequences already delivered or buffered are never re-delivered or re-buffered.

A bounded delivered-history remains and is needed only to distinguish "already delivered" from "permanently skipped, arrived late" under stale policy `ALL`. Normative minimum: history span ≥ `RETRY_WINDOW + REORDER_WINDOW + margin`; below the minimum, late-arrival classification under `ALL` is explicitly unspecified, while the ACK/release behavior above is NOT history-dependent. The spec defines behavior only; a sliding scoreboard bitmap is a conforming implementation strategy.

A frame counted as late under policy `ALL` MAY be delivered as late data at most once and never as a new sequence number. A missing frame that arrives after the gap was declared permanent is counted as late and is not delivered as a new frame (7.1).

Retry period times total retries MAY exceed the latency deadline. The stale-data policy determines whether late data is delivered; it does not implicitly change the retry count or enable retry.

### 7.5 Reliable preset

The reliable preset is exactly `STRATEGY in {TX, HYBRID} AND RETRY_ENABLED AND RELIABLE`. It is invalid in RX and is rejected by configuration validation. In this preset:

- retransmission continues until every tracked receiver (7.6) acknowledges each frame; `TOTAL_RETRIES` does not cause exhaustion;
- a full retry window or caller-provided transmit pool causes backpressure or a window/buffer-full result, never silent overwrite or drop;
- unacknowledged outstanding frames and payload bytes toward the tracked set are clamped to the minimum advertised receiver headroom where advertised (6.4), and the watermark release rule of 7.1 (reliable preset never abandons through the watermark) applies;
- the embedding application MAY block and poll for ACKs/loss reports until space is available. The single-threaded core itself does not create threads or sockets;
- `retry_evicted` is not used for TX/hybrid reliable operation.
- **Slow-start egress window.** The reliable preset limits egress — frames actually transmitted and not yet acknowledged — by an effective window bounded by `floor = max(1, RETRY_WINDOW div 4)` and `RETRY_WINDOW`. The effective window starts at the floor. At each `RETRY_PERIOD` boundary observed by `poll(now)` / retry evaluation: if the completed period emitted any retransmission, the effective window halves (not below the floor); otherwise, if at least one retained frame was released by acknowledgement during it, the effective window doubles (not above `RETRY_WINDOW`); otherwise it holds. The window gates EGRESS only: a full effective window delays flush transmission of queued frames, it does NOT reject application writes — queue admission remains governed by `RETRY_WINDOW` and the transmit-pool bounds (7.4 retry clock), exactly like a socket buffer ahead of a congestion window. Retransmissions of already-sent frames are not new egress and are governed by the pacing rules of 7.4 instead. The current effective window is reported in observability statistics.

This is a no-silent-loss/backpressure contract for retained frames, not an unconditional network delivery guarantee. It does not override CRC rejection, the configured stale-data policy, or application-level rejection; those remain explicit errors/metrics. If the path or ACK feedback never recovers, a reliable sender can retry or wait forever. Applications that require a bounded completion time must use non-reliable retry and handle `RETRY_EXHAUSTED`, or impose an application-level deadline and report failure.

In non-reliable retry mode, the retry-exhaustion policy is **DROP_AND_NOTIFY**. When `TOTAL_RETRIES` is exhausted without an acknowledgement, the sender MUST stop retransmitting, remove the frame from its retry window, and notify the application with a `RETRY_EXHAUSTED` event containing the sender participant ID and sequence number. The core MUST NOT silently overwrite the frame or deliver it as a new message. The application retains ownership of the payload buffer until the notification has been delivered; the core may then release or reuse the buffer according to the registered buffer-pool API. A later retransmission of the same sequence number is not permitted; new data requires a new sequence number. A different exhaustion policy requires a specification revision.

### 7.6 Reliable receiver tracking set

Reliable release is decided per receiver, not per sender. Under the reliable preset the sender maintains a bounded receiver table keyed by acknowledging-receiver participant ID, holding each tracked receiver's cumulative ACK watermark. A retained frame is released only when **every** tracked receiver's watermark is at or past that frame's sequence. "Retries until ACK" therefore means "retries until acknowledged by every tracked receiver."

Membership in the tracked set:

- **Implicit join.** A receiver enters the set on its first ACK or loss report for that sender.
- **Explicit interest.** A receiver that has announced `ID_ESTABLISHED` (9) MAY be pre-added so its silence blocks release rather than its absence silently weakening the contract.
- The table is bounded by `MAX_TRACKED_RECEIVERS`. Overflow MUST notify the application (a table-overflow error/event); silently failing to track a receiver would silently weaken the reliable contract and is non-conforming.

Each tracked receiver's watermark MUST be monotonic nondecreasing modulo a session reset of that origin (5.3). A duplicate-triggered cumulative ACK (7.4) therefore never moves a watermark backwards and never releases a frame that another tracked receiver still needs.

**Silent-receiver liveness.** A tracked receiver that stops feeding back blocks release indefinitely — this preserves the preset's no-silent-loss semantics, and the core performs no automatic eviction. Instead, once `RECEIVER_LIVENESS_TIMEOUT_US` elapses without feedback from a tracked receiver, `poll(now)` raises a receiver-liveness event naming that receiver and its last-feedback time. The embedding application — not the protocol — then decides whether to drop the receiver from the set and accept the weakened guarantee, or keep waiting. Setting `RECEIVER_LIVENESS_TIMEOUT_US` to `0` disables the event and leaves the sender waiting silently. Feedback received from a tracked receiver resets its liveness timer.

## 8. QoS and stale-data policies

The QoS contract contains:

1. Maximum acceptable end-to-end latency.
2. Observability strategy: RX, TX, or hybrid.
3. Retry period and total retries, where applicable.
4. Hybrid ACK interval and retry window, where applicable.
5. Stale-data policy.

Latency is measured at RX ingress as:

```text
frame_latency = rx_ingress_timestamp_ns - origin_timestamp_ns
```

For a fragmented message, message latency is measured from the common message origin timestamp to the RX ingress timestamp of the final chunk.

A negative latency or an unvalidated clock relationship MUST be marked `TIME_MISALIGN`; it MUST NOT be reported as a valid latency sample.

Stale-data policies are defined at **message** granularity: an unfragmented frame carries a complete message, so frame-level staleness is message-level staleness; a fragmented message is judged by its final chunk's delivery timing, and a partial message is never delivered regardless of policy.

| Policy | Behavior |
| ------ | -------- |
| `DROP` | Drop a message if its final frame exceeds the latency deadline. Drop a late unfragmented frame (error code 20). Do not deliver a partial message after a late chunk. |
| `ALL` | Accept valid, nonduplicate messages even when late; a permanently-skipped frame that arrives late MAY be delivered as late data at most once (7.4). If retry is enabled, gap reports may still request missing frames. |
| `LATEST` | Drop late messages and retain only the newest complete message from a sender when older messages are still buffered. Discard superseded buffered messages (error code 21). |

Without clock synchronization, latency-based dropping cannot be performed. Sequence-based duplicate, gap, and latest-message behavior remains active, and latency metrics are marked unavailable.

## 9. Participant discovery

### 9.1 Participant IDs

Participant IDs are 14 bits in all frames and APIs. Dynamic discovery stores the ID in the low 14 bits of the first 16-bit word; the frame type occupies the upper two bits.

Static participants are configured with IDs outside Carrot. An explicit static Carrot configuration ID overrides any transport-assigned ID. If no static ID is configured, a stable transport-assigned ID may be used; otherwise dynamic discovery applies. Any ID change requires a channel reset and sequence-number reset. If a static participant uses a discovery channel, it transmits `ID_ESTABLISHED` on startup and responds to `ANNOUNCE_REQUEST`.

### 9.2 Discovery wire layout

A discovery frame is 12 bytes.

| Byte offset | Size | Field |
| ---------- | ---- | ----- |
| 0 | 2 | Frame type `2` in bits 15..14; announcer participant ID in bits 13..0 |
| 2 | 1 | `discovery_flags` |
| 3 | 1 | Discovery retry ordinal modulo 256 |
| 4 | 8 | `origin_timestamp_ns` |

Discovery flags are:

| Bit | Flag | Meaning |
| --- | ---- | ------- |
| 0 | `ID_ESTABLISHED` | Announce an established participant ID. |
| 1 | `ID_CONFLICT` | A conflicting use of the participant ID was detected. |
| 2 | `ANNOUNCE_REQUEST` | Request participant announcements. |
| 3 | `ID_REQUEST` | Request to use the announced participant ID. |
| 4..7 | Reserved | Must be zero. |

The discovery timestamp is nanoseconds since the Unix epoch. It is not used to arbitrate participant ID conflicts.

### 9.3 Static assignment

1. Configure the participant ID before joining the channel.
2. Announce `ID_ESTABLISHED` on the discovery channel.
3. Respond to `ANNOUNCE_REQUEST` with `ID_ESTABLISHED`.
4. If another sender uses the same ID on data or discovery, transmit `ID_CONFLICT` and invoke the conflict callback.
5. The application must resolve a static ID conflict; the core does not silently reassign a static ID.

### 9.4 Dynamic assignment

Dynamic discovery is best-effort and does not use timestamp arbitration. The discovery timing defaults and period-zero announcement behavior are defined in section 4.1. Candidate reassignment uses randomized backoff and a retry limit; established periodic announcements can be disabled by setting `DISCOVERY_ANNOUNCE_PERIOD_US` to `0`.

1. Select a candidate 14-bit participant ID (integrator-supplied draw, 4.2) and transmit `ID_REQUEST`.
2. Start a discovery window, initially `DISCOVERY_WINDOW_US`.
3. During the window, if another `ID_REQUEST` or `ID_ESTABLISHED` for the same ID is received, abandon the candidate ID, wait a randomized backoff in `[DISCOVERY_BACKOFF_MIN_US, DISCOVERY_BACKOFF_MAX_US]` (integrator-supplied draw), then select a new candidate and start a new window. The backoff knobs are normative; a fixed retry delay is not conforming.
4. At the end of the window without a conflict, transmit `ID_ESTABLISHED` and begin periodic announcements.
5. After establishment, if an `ID_REQUEST` for the same ID is received, respond with `ID_ESTABLISHED`.
6. After establishment, if another `ID_ESTABLISHED` for the same ID or non-discovery data with the same ID is received, transmit `ID_CONFLICT`, invoke the critical conflict callback, and stop using the conflicting ID until the application resolves it (see 9.5).
7. `ANNOUNCE_REQUEST` is answered by every established holder with `ID_ESTABLISHED` after an integrator-supplied jitter draw.

Dynamic discovery does not guarantee conflict-free operation under adversarial or simultaneous startup conditions. Applications requiring deterministic IDs should use static assignment.

### 9.5 Arbiter rules, presence events, and re-ID

The governing principle is normative: **the core is a deterministic arbiter with events; applications own policy, peer tables, and randomness.**

**Response rules (exhaustive).**

- A node responds to `ID_REQUEST` if and only if the requested ID equals an ID the node currently holds; the response is `ID_ESTABLISHED`. Requests for any other ID produce no response.
- A node inside its own candidate window responds to nothing — not `ID_REQUEST`, not `ANNOUNCE_REQUEST` — and never self-establishes by responding. Establishment occurs only via window completion (9.4.4) or static configuration.
- `ANNOUNCE_REQUEST` is answered by established participants only, after the jitter draw.

**Presence by events, no core state.** The core emits a discovery event for every observed discovery frame (announcement, request, conflict), including frames it does not act on. The core maintains no participant table and no peer-staleness policy; applications and transports own peer tables and expiry. The sanctioned enumeration pattern is: send `ANNOUNCE_REQUEST`, harvest discovery events during a window, and refresh via periodic announcements.

**Same-ID foreign data.** A received non-loopback data or discovery frame whose sender ID equals the local participant ID MUST raise an ID-conflict detection event — never a silent drop. The revealing frame is still processed normally (delivery and observability effects are reported); the event reports the ID-safety violation. The conflict then follows 9.3.4/9.4.6: transmit `ID_CONFLICT`, and the application resolves by re-ID (below) or shutdown; the core never silently reassigns. Local-origin suppression relies on the transport's loopback indication (2.2), so this rule fires only on genuinely foreign traffic.

**Defined re-ID.** `change_id(new_id)` is legal only at quiescence — empty transmit queue and empty retry window. A non-quiescent call is rejected with an error and changes nothing. A successful change resets sender state (sequence origin, epoch bit, retry window) and receiver state for the old identity, then follows the normal `ID_REQUEST`/`ID_ESTABLISHED` flow under the new ID. Rejecting participant-ID mutation through general configuration update APIs is a documented restriction of this procedure: the re-ID procedure is the only ID-change path.

**Post-establishment dynamic conflict resolution** (closing the former open decision): on the critical conflict event the core reports the conflict, stops using the conflicting ID, and takes no automatic action. The application chooses `change_id` to a fresh ID or shuts the channel down.

## 10. Core APIs

### 10.1 Upstream API

The upstream API sends and receives Carrot frame byte slices or borrowed frame references. It supplies the maximum supported frame size when registered.

The upstream API provides an immediate send operation and a queued-send operation. The queued operation accepts a FIFO snapshot of currently available frame references so the transport can assess MTU capacity and form batches. A transport without batching support MAY implement it by calling its immediate send operation once per frame.

The core serializes frames into caller-provided byte buffers or borrowed header/payload references before calling the upstream operation. No hidden core-owned send buffer is required. Borrowed frame/payload references and caller-provided buffer pools are the preferred API model. Zero-copy is an optional transport capability; a transport MAY copy as a fallback. Queue snapshots and partial-send remainders use the same ownership rules. The upstream implementation owns transport addresses, routing, and transport-specific batch envelopes.

Upstream send and receive callbacks are blocking unless the transport API explicitly provides a nonblocking variant. Implementations must define buffer ownership and callback lifetimes before exposing a C or language binding.

### 10.2 Downstream transmit API

The immediate downstream transmit API accepts:

- A flat payload byte slice or borrowed payload reference and explicit length.
- An optional message origin timestamp in nanoseconds since the Unix epoch. If omitted, the core samples its clock when the message is queued; application-provided timestamps are preserved.
- Optional application metadata needed by the core, such as a reassembly context.

The core chunks the payload when necessary and assigns sequence numbers. The application does not need a heap-allocated vector if it can provide a contiguous buffer, borrowed references, or a streaming source.

#### Queued transmission

The downstream API also provides `queue` and `flush` operations:

1. A queue operation accepts a payload or an already serialized frame and stores it in a caller-provided FIFO queue. Queueing MUST NOT invoke an upstream send operation.
2. Queue storage, capacity, and ownership are supplied by the embedding application. A full queue returns an error or applies backpressure; frames are never silently discarded.
3. For payload queue operations, sequence numbers, chunk numbers, and origin timestamps are assigned when the frame is queued. An already serialized frame retains its assigned metadata. Queued payload buffers remain borrowed and immutable until transmission completes or the frame is released by a `RETRY_EXHAUSTED` notification, whichever occurs first.
4. `flush` submits all frames currently in the queue to the upstream transport's queued-send operation as one FIFO snapshot. It does not wait for future frames. The final of several queue calls may therefore be a flush call without resubmitting a payload.
5. The transport determines datagram batching when flush is called, using the immediately available frames and its MTU limit. The core does not impose a fixed batch count.
6. If a flush fails partially, the API reports the unsent portion so transmission can resume. Sent frames remain subject to the normal retry state machine; unsent frames remain queued.

For example, an application may queue 15 messages without sending them and call flush on the 15th call. The transport then packs the available frames in order into as many MTU-sized transport packets as necessary.

### 10.3 Downstream receive API

The receive API provides:

- Sender participant ID.
- Sequence number and chunk number.
- Data flags and retry ordinal.
- Origin timestamp.
- RX ingress timestamp.
- Payload bytes and explicit length.
- Message completion and gap/error status.

The payload slice is valid only for the duration of the callback unless the application explicitly requests a borrowed reassembly buffer. The core records RX ingress time before invoking the application callback, not when the callback returns.

The core supports two chunk handling modes:

- **Assemble:** the core reconstructs messages in a caller-provided buffer and reports buffer-full errors.
- **Stream:** the application consumes chunks and performs its own message assembly.

#### Per-input-frame atomicity

All core state changes resulting from one received input frame are all-or-nothing. If any event push overflows (`EventQueueFull`), processing of that input frame aborts with an error and no state commits — no acknowledgement is emitted, `expected` does not advance, delivery is not marked, and assembly does not change — leaving the frame recoverable through the peer's normal retry. The integrator duty is stated once here: drain the event queue before accepting further frames beyond the queue's sizing bound. A partial commit for an overflowing frame is non-conforming because the receiver would have acknowledged state the application never observed.

### 10.4 Execution model

The core is single-threaded by default. A one-thread-per-channel configuration is permitted, but thread creation and synchronization belong to the embedding application or transport. The core itself requires no operating system.

### 10.5 Embedding and bindings

The reference core implementation is a Rust `#![no_std]` library. Heap allocation is optional and MUST NOT be required for the fixed-buffer API. All core buffers and persistent state are supplied by the embedding application through fixed-buffer or buffer-pool APIs. The core does not own an allocator or implement a cache policy; the firmware integrator controls memory placement, alignment, cache/DMA attributes, and buffer lifetime. An ESP32 port supplies a custom upstream transport and an application-provided clock; it does not require POSIX sockets.

The fixed-buffer API accepts caller-provided buffers and borrowed payload slices or descriptors. This is the reviewed ownership model: borrowed buffers/descriptors and caller-provided pools are used from the start, while a Linux or other transport may make an explicit copy as a fallback. Zero-copy operation is available when the selected transport supports borrowed send/receive buffers; buffer lifetime extends through send, ACK release, RX retry-cache eviction, retry-exhaustion notification, or downstream DMA completion as applicable. The core does not implement a cache policy.

The Linux reference client uses the `std` POSIX transport. PyO3 bindings are a separate `std`-enabled binding layer around the same core. They MUST NOT change the core wire format or require the core itself to depend on Python.

### 10.6 Reset operation and naming conventions

The core provides a protocol-level `reset` operation that clears all protocol state — sender sequence origin and epoch bit, per-origin receiver slots, retry window, assembly state, gap state, and all `ObservabilityStats` counters — while preserving configuration and the participant identity. The phrase "test reset" is retired: every "until … reset" clause in this document refers to this operation.

Naming conventions, normative across implementations and bindings: the queued-transmission submission call is `flush` everywhere (no "send_ready"/"flush" split in normative text); origin timestamps are values of the **application-supplied monotonic clock** — "nanoseconds since the Unix epoch" is the reference-transport convention, not a core wire requirement; the acknowledgement frame's word 0 carries the acknowledging receiver's ID and word 1 the origin ID deliberately, mirroring the data-frame convention that the transmitting node identifies itself in the first word.

### 10.7 Core error codes

`CoreEvent::Error` and equivalent binding-level errors carry a stable numeric reason code. Codes are grouped, named, and append-only: a released code is never reused or renumbered. The table is normative for cross-language conformance; trace files use these codes verbatim.

| Code | Name | Group | Meaning |
| ---- | ---- | ----- | ------- |
| 1 | `CRC_MISMATCH` | frame processing | Payload checksum mismatch; frame discarded, never acknowledged (3.3, 7.4). |
| 2 | `GAP_DETECTED` | frame processing | A gap was declared (7.1). |
| 3 | `MESSAGE_TIMEOUT` | frame processing | Incomplete assembly expired via `MESSAGE_TIMEOUT` (5.4). |
| 4 | `UNEXPECTED_UNFRAGMENTED` | frame processing | `chunk_number = 0` arrived while an assembly was active (5.4). |
| 5 | `FRAGMENT_START_INVALID` | frame processing | `chunk_number = 1` while assembling, or a start chunk without `MORE_FRAMES_IN_GROUP` (5.4). |
| 6 | `FRAGMENT_DISCONTINUITY` | frame processing | Chunk ordinal discontinuity within an assembly (5.4). |
| 8 | `ID_CONFLICT` | discovery / ID safety | Same-ID foreign establishment announcement or data frame (9.5). |
| 10 | `REASSEMBLY_BUFFER_FULL` | frame processing | Start chunk exceeds the reassembly buffer (5.4). |
| 11 | `REASSEMBLY_OVERFLOW` | frame processing | Continuation chunk overflows the reassembly buffer (5.4). |
| 12 | `INCOMPLETE_ON_DECLARE` | frame processing | In-flight assembly aborted by the window-overflow declare-and-advance path (5.4, 7.1). |
| 14 | `FRAME_PARSE_ERROR` | frame processing | Frame fails core frame rules (length, flags, reserved bits); per-entry batch isolation surfaces it per entry (transport profile 4.2.2). |
| 20 | `LATE_DROPPED` | delivery policy | Late frame/message dropped by `STALE_DATA_POLICY = DROP` (8). |
| 21 | `SUPERSEDED` | delivery policy | Older buffered message discarded by `STALE_DATA_POLICY = LATEST` (8). |
| 40 | `CHANGE_ID_NOT_QUIESCENT` | core operation | `change_id` rejected: queue or retry window not empty (9.5). |
| 41 | `EVENT_QUEUE_FULL` | core operation | Downstream event queue overflow; the input frame or send operation aborted per 10.3 atomicity. |
| 42 | `WINDOW_FULL` | core operation | Retry window / transmit pool full under reliable backpressure (7.5). |
| 43 | `CONFIG_REJECTED` | core operation | Invalid configuration combination (for example reliable with RX strategy). |

Codes not listed are reserved. Receiving a reserved discovery flag bit set is an invalid-flag rejection per 3.2 reserved-bit rules (code 14).

## 11. Ethernet / UDP multicast transport profile

The normative wire format for this profile, including UDP batching, MTU calculations, multicast behavior, and re-batching, is defined in [`ethernet_udp_multicast_spec.md`](./ethernet_udp_multicast_spec.md).

This section defines only the core-facing boundary:

- The transport registers a maximum Carrot frame size with the core after accounting for transport overhead.
- The transport sends and receives individual core frames. If UDP batching is enabled, the transport removes the batch envelope and delivers each embedded frame independently; the core does not parse batch metadata.
- The initial reference profile uses UDP multicast for data, acknowledgement/loss, and discovery traffic so a sniffer can observe it.
- Nodes are assumed to support semantically compatible protocol versions for now. The transport batch mode must be configured consistently because datagrams are not auto-detected.
- Application payloads remain opaque. A client may pack arbitrary application data, including multiple L2 frames, into one Carrot payload without changing the core protocol.
- Zero-copy is an optional custom-transport capability. Alignment, cache coherence, memory placement, and buffer lifetime remain firmware/transport responsibilities.

## 12. RX ingress observability and reference-client metrics

All observability modes collect the following per-sender RX metrics:

- Frames received, duplicates, retries, gaps, reordering, and incomplete messages.
- Payload bytes received and delivered.
- Frame and message latency samples when clock synchronization is valid.
- Minimum, mean, p95, p99, and maximum latency for the reference client.
- Clock-synchronization/timestamp-valid status.

The reference Linux client MUST print latency statistics in RX, TX, and hybrid modes. It uses RX ingress observations in every mode; TX or hybrid acknowledgements are used for recovery, not as a substitute for local RX measurements.

If clocks are not synchronized, the client prints sequence/loss statistics and reports latency as unavailable rather than fabricating latency values.

### 12.1 Trust model

Carrot provides **no origin authentication**. The protocol assumes a trusted link segment: any node that can send onto the channel can claim any participant ID and any origin timestamp. Operators spoofing an origin degrade the following, in ways the protocol bounds but cannot prevent:

- **Latency statistics** — forged origin timestamps corrupt latency samples (mitigation: mark invalid samples `TIME_MISALIGN`; trust the clock source, not the wire).
- **Discovery arbitration** — fake `ID_REQUEST`/`ID_ESTABLISHED` frames can force conflict handling (bounds: 9.5 arbiter rules; no automatic reassignment).
- **Session resets** — a replayed old-instance stream can drive the K=2 consecutive-run reset of a receiver slot (5.3).
- **Retransmission load** — forged NACKs can induce retransmission amplification; R2's re-report bound and R3's pacing bound the rate per (sender, sequence) but do not eliminate load from many forged reports.

Frame type `3` remains reserved; the first claim on it is a future authentication/extension profile, to be specified only with a concrete use case (15).

## 13. Application profiles

Carrot core payloads are opaque. Clients may pack arbitrary application data, including application-specific batches of L2 frames, into a Carrot payload; the core does not interpret that data. The following reference application profiles are built on top of Carrot and have their own application headers and semantics:

- **Throughput:** fixed-size payload messages for measuring goodput, frame loss, reordering, and RX latency.
- **File transfer:** application-level file identifiers, offsets, lengths, end markers, and integrity metadata. Hybrid observability is recommended for reliable transfers with bounded buffers.
- **Chat:** UTF-8 text messages with application-level message identifiers and lengths. Broadcast/receive behavior is determined by the channel's participants.

Application profile wire formats are not yet part of this core specification and must be defined before claiming interoperability between independent application clients.

## 14. Conformance tests

A compatible implementation MUST pass tests for:

1. Big-endian encoding and decoding on little- and big-endian hosts.
2. CRC-16/CCITT-FALSE payload-only checksum behavior, including empty payloads.
3. Data, acknowledgement, and discovery header lengths and reserved-bit handling, including rejection of a discovery frame with reserved bit 4 set and the invariant that receiving any frame never changes clock or clock-synchronization state.
4. Sequence increment, 16-bit rollover with the sticky epoch bit, retry sequence/epoch-bit reuse, half-space duplicate recognition at the boundary (`expected ± 1`, `expected ± 32767`) across the wrap, and epoch-bit-driven session reset including the K=2 consecutive-run rule and its retry exemption.
5. Unfragmented and multi-chunk message assembly, including incomplete-message handling and the window-overflow declare-and-advance reset of an in-flight assembly.
6. RX gap declaration in both branches (window overflow and `REORDER_TIMEOUT` via `poll`), gap reporting on detection (immediate report on forward jump under every strategy), RX holdoff starting at detection with cancellation by covering retransmission or silent resolution, pure reordering never declaring, one-report-per-range with the once-per-`REORDER_TIMEOUT` re-report bound shared across detection and declaration, and loss reports.
7. TX acknowledgement-driven retries, one-fast-retransmit pacing, `Queued`-entry retry ineligibility, and the retry clock starting at first flush.
8. Hybrid periodic/cumulative ACKs, hybrid duplicate cumulative ACK at `expected − 1`, immediate watermark ACK for `REQUEST_ACK`-flagged frames, RX and TX flagged-frame acknowledgement behavior, gap reports, retry windows, and buffer-full behavior.
9. Flow-control block: lengths 8/12/16/20 validated against presence flags, per-receiver headroom clamp under the reliable preset only, absent-advertisement treated as unconstrained, and the zero-headroom `REQUEST_ACK` probe.
10. Static and dynamic participant ID flows, the exhaustive arbiter response matrix, candidate backoff bounds, presence-event completeness, `change_id` quiescence enforcement, same-ID foreign data conflict reporting with normal frame processing, and conflict callbacks.
11. Operation without clock synchronization and explicit invalid-latency reporting.
12. UDP datagram, MTU-derived batching, queued-flush ordering, admission sizing at the reported maximum, per-entry batch isolation (semantic failure continues parsing), and re-batching behavior defined by `ethernet_udp_multicast_spec.md`.
13. Independent RX NACK-only retry, TX/hybrid timer retries, reliable retry-until-all-tracked-receiver-ACK/backpressure with per-receiver watermark accounting and receiver-liveness events, multi-receiver mid-test join, RX cache eviction, duplicate-ACK release, rejection of unsuccessful ACKs, and sender accounting with non-zero `initial_sequence`.
14. Per-input-frame atomicity: event-queue overflow aborts the input frame with no committed state and the frame remains recoverable by peer retry.

## 15. Compact frames and future extension

Carrot core frames remain compact by default. Reserved bytes MUST NOT be added to headers or payloads speculatively for hypothetical future expansion. Constrained transports use the existing upstream maximum-frame-size and chunking mechanisms. Transport-specific framing, segmentation, padding, DLC handling, and alignment remain transport responsibilities.

If a concrete future extension is required, evaluate an explicit extension frame or a versioned core layout at that time. Do not hide extension fields in padding or reserved payload bytes. Reserved flag bits and frame type `3` remain reserved until their semantics are defined by a future core revision.

## 16. Open decisions for the next iteration

The following items must be confirmed before calling this document a complete interoperability specification:

1. Define the remaining reference application-profile wire formats. Application-specific L2 batch metadata is outside the Carrot core and is required only when independent clients need to share that format.
2. Specify concrete Rust API signatures for borrowed-buffer/descriptor and queued-flush operations, consistent with the reviewed borrowed-buffer/caller-provided-pool ownership model, ID-precedence rule, optional-origin-timestamp fallback, and discovery configuration, including capability negotiation for custom zero-copy transports. Alignment and cache policy remain firmware-specific.
3. Message total-length declaration in the first chunk (needs its own wire-change design pass).
4. Future of reserved frame type `3` (first claim: authentication/extension profile per 12.1).

Resolved by this revision (formerly open): deterministic application-level policy for post-establishment dynamic ID conflict (9.5 re-ID); application deadline/error policy for reliable mode is stated as application ownership (7.5).
