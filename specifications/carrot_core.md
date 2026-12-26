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
| `MESSAGE_TIMEOUT` | `u32` microseconds | `1_000_000` us (1 s) | Maximum time allowed to complete an incomplete fragmented message. |
| `DISCOVERY_WINDOW_US` | `u32` microseconds | `1_000_000` us | Dynamic candidate discovery window. |
| `DISCOVERY_ANNOUNCE_PERIOD_US` | `u32` microseconds | `1_000_000` us | Established announcement period; `0` disables periodic re-announcements. |
| `DISCOVERY_RETRY_PERIOD_US` | `u32` microseconds | `200_000` us | Discovery retransmission period. |
| `DISCOVERY_MAX_RETRIES` | `u16` | `2` | Retries after the original discovery transmission. |
| `DISCOVERY_BACKOFF_MIN_US` | `u32` microseconds | `100_000` us | Minimum randomized reassignment backoff. |
| `DISCOVERY_BACKOFF_MAX_US` | `u32` microseconds | `900_000` us | Maximum randomized reassignment backoff. |

`HYBRID_ACK_INTERVAL`, `RETRY_WINDOW`, `REORDER_WINDOW`, `REORDER_TIMEOUT`, and `MESSAGE_TIMEOUT` apply to the corresponding hybrid/RX state machines. A retry window or reorder window MUST be less than 32768 sequence numbers so that 16-bit sequence arithmetic remains unambiguous. `STALE_DATA_POLICY=ALL` does **not** implicitly enable retry or the reliable preset; those controls are independent.

These are v0.2 defaults, not compile-time constants. Every value is an ordinary per-channel `CoreConfig` field and can be overridden by the embedding application. A discovery announcement period of `0` suppresses only periodic re-announcements; the initial establishment announcement and responses to explicit `ANNOUNCE_REQUEST` messages are still sent. The discovery retry ordinal increments modulo 256 for each discovery transmission and resets when a new participant ID is assigned.

The core does not own an allocator or implement a cache policy. The firmware integrator supplies every buffer and buffer pool, including retry/reorder/reassembly state and header/scratch storage, and controls placement, alignment, cache/DMA attributes, and lifetime. Carrot uses the provided memory as supplied; it does not allocate, cache, align, or relocate it on its own. TCM placement and flags such as `no_cache` are firmware/transport concerns, not core configuration. Any copy required by an explicit assemble/chunk API is separate from memory management and must be documented. No hidden heap allocation is permitted.

Durations in configuration are microseconds unless explicitly stated otherwise. Wire timestamps are nanoseconds since the Unix epoch. Conversions between the two MUST use a `u64` intermediate to avoid overflow.

### 4.2 Time

A data frame's `origin_timestamp_ns` is supplied by the application when the payload is submitted. Its unit is **nanoseconds since the Unix epoch**. If the application omits the timestamp for a sample, the core samples its own clock when the message is queued and uses that value. Application-provided timestamps, including hardware event-capture timestamps, are preserved unchanged. All chunks and retries of one message use the same selected origin timestamp.

The core does not synchronize or correct clocks. The clock source is supplied by the embedding application or transport; sampling the core clock does not imply cross-node clock synchronization.

A node's clock-synchronization state is outside the core. A node MAY set `TIME_MISALIGN` when it cannot provide a usable synchronized timestamp. A receiver sets `TIME_MISALIGN` in an acknowledgement when it cannot validate the origin timestamp or compute a valid latency.

Without synchronized clocks:

- Sequence observability, duplicate suppression, retries, and discovery continue to operate.
- Origin-to-receive latency is reported as unavailable.
- Latency-based deadline enforcement cannot be performed.
- `TIME_ANNOUNCE` may be used for coarse external time synchronization, but Carrot does not mandate an accuracy or correction algorithm.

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
| 2 | `SEQUENCE_ROLLOVER` | This new frame follows the 16-bit sequence-number wrap. |
| 3 | `MORE_FRAMES_IN_GROUP` | At least one subsequent chunk belongs to the same message. |
| 4..7 | Reserved | Must be zero. |

`SEQUENCE_ROLLOVER` is set on the first new frame after sequence number `65535` wraps to `0`. A retry preserves the original frame's sequence number and rollover semantics.

For data frames, `subsequence_number` is the retry ordinal modulo 256. The original frame uses `0`; each retry increments it modulo 256. It is informational and MUST NOT be used for duplicate detection. Duplicate detection is based on the sender, sequence number, and receiver window.

### 5.3 Sequence numbers

`sequence_number` identifies a frame from a particular sender, including a frame that contains only one chunk of a message.

For each new frame or chunk:

1. Use the next sequence number for that sender.
2. Increment the sequence number modulo 65536.
3. Retries reuse the original sequence number and original payload.

A receiver ignores a retry for a frame it has already delivered or buffered. A retried frame with a new sequence number is a new frame, not a retry.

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

No total payload length is present in the Carrot data header. A core reassembly implementation therefore needs either:

- a sufficiently large caller-provided reassembly buffer, or
- a streaming mode in which the application consumes chunks as they arrive and tracks message completion itself.

An incomplete assembly is reported when a new message boundary is observed or when `MESSAGE_TIMEOUT` expires since the last received chunk, whichever comes first.

## 6. Acknowledgement and loss-report frames

### 6.1 Wire layout

An acknowledgement frame has an 8-byte base header and an optional 8-byte receive timestamp.

| Byte offset | Size | Field |
| ---------- | ---- | ----- |
| 0 | 2 | Frame type `1` in bits 15..14; acknowledging receiver participant ID in bits 13..0 |
| 2 | 2 | Origin participant ID, stored in the low 14 bits; upper bits zero |
| 4 | 2 | `origin_sequence_number` |
| 6 | 1 | `ack_flags` |
| 7 | 1 | `subsequence_number` |
| 8 | 8 | Optional RX ingress receive timestamp, nanoseconds since Unix epoch |

The explicit timestamp-presence flag is `RX_TIMESTAMP_PRESENT`. If it is set, the frame length MUST be 16 bytes. If it is clear, the frame length MUST be 8 bytes. `LATENCY_METRICS=true` causes compliant senders to set this flag and include the timestamp.

### 6.2 Acknowledgement flags

| Bit | Flag | Meaning |
| --- | ---- | ------- |
| 0 | `RX_OK` | The described frame, or cumulative range, was received successfully. |
| 1 | `RX_LATE` | The described frame exceeded the receiver's latency deadline. |
| 2 | `RX_SKIPPED` | This is a loss report for a missing sequence range. |
| 3 | `TIME_MISALIGN` | The receiver cannot validate timing or latency information. |
| 4 | `RX_TIMESTAMP_PRESENT` | The optional receive timestamp is present. |
| 5 | `ACK_CUMULATIVE` | The acknowledgement covers all frames through `origin_sequence_number`. |
| 6..7 | Reserved | Must be zero. |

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

The acknowledging receiver's participant ID is in the first word. The data sender's participant ID is in the origin participant ID field. On a many-to-many transport, other nodes MAY observe these frames, but only the origin participant identified by `origin_participant_id` processes an acknowledgement or loss report. Other participants MUST ignore it for recovery purposes.

Acknowledgement frames are best-effort at the Carrot layer. In TX/hybrid retry mode their loss is handled by retry timers and subsequent loss reports; RX retry uses subsequent loss reports only and never timer-only retransmission. Carrot does not acknowledge acknowledgements.

## 7. Observability and recovery state machines

Observability, retry, and reliability are separate axes. The following matrix is normative:

| Observability mode | Receiver feedback | Sender behavior with `RETRY_ENABLED` | Window/pool behavior |
| ---- | ---- | ---- | ---- |
| RX | Gap/NACK reports regardless of retry; no positive data ACK | Retransmit only entries requested by a NACK when retry is enabled; never retransmit merely because a timer expired | Best-effort bounded retry cache; evict oldest entries when full and count `retry_evicted`. RX cannot use the reliable preset. |
| TX | Positive ACK for every valid received data frame, plus gap/NACK reports for declared gaps regardless of retry | Retransmit on NACK or after `RETRY_PERIOD` without ACK only when retry is enabled | Non-reliable retry uses the bounded retry budget and explicit exhaustion handling. Reliable mode retries until ACK and applies backpressure. |
| Hybrid | Periodic cumulative ACKs, final-chunk/teardown ACKs, plus gap/NACK reports for declared gaps regardless of retry | Retransmit on NACK or after `RETRY_PERIOD` without cumulative/frame ACK only when retry is enabled | Same retry and reliable rules as TX. |

An observability mode alone never causes a retransmission. ACK and NACK reports are observability feedback in every mode and are emitted for declared DATA-sequence gaps regardless of whether retry is enabled. Retry controls only whether the sender acts on a NACK or schedules timer-driven retransmission. A NACK reports an observed DATA gap, not a missing ACK: if DATA was received but its ACK was lost, no NACK is generated for that ACK loss. Conversely, enabling retry does not turn RX into TX: RX still has no positive data ACK and therefore cannot provide the ACK-driven release/backpressure guarantees of the reliable preset.

### 7.1 RX-side observability

RX-side observability is always available, regardless of the selected acknowledgement strategy.

For each sender, a receiver maintains:

- The next expected sequence number.
- A bounded reorder buffer.
- Duplicate and gap state.
- Optional fragmented-message assembly state.
- RX ingress metrics.

A higher sequence number is initially treated as potentially out of order. A gap is reported when the reorder window is exceeded or when `REORDER_TIMEOUT` expires without the missing frames arriving. RX sends a loss report for every declared gap regardless of whether retry is enabled, so the sender can observe the gap and, if retry is enabled, request retransmission. Gap reporting is independent of positive acknowledgement; RX never sends a positive data ACK merely because a frame was received. Any resulting duplicate retries are harmless and are ignored.

A missing frame that arrives after the gap was declared as permanent is counted as late and is not delivered as a new frame. If stale policy `ALL` accepts late data, the application MAY receive it as late data, but it MUST NOT be treated as a new sequence number.

### 7.2 TX-side observability

In `TX` mode:

1. The receiver sends a frame acknowledgement for every valid received data frame.
2. TX and hybrid tracking retains unacknowledged counts even when retry is disabled. Retained retransmission entries are required only when retry is enabled and must fit the configured window and fixed storage. With retry disabled, tracking is observational only: it does not retransmit, exhaust entries, or apply retry-window backpressure; sequence-based ACK accounting covers fixed-array overflow. ACK and loss-report counters are collected in every mode.
3. If retry is enabled and an acknowledgement is not received within `RETRY_PERIOD`, the sender retransmits the frame with the same sequence number. In the reliable preset this continues until an ACK releases the entry.
4. In non-reliable retry mode, a retry is sent at most `TOTAL_RETRIES` times. With retry disabled, retry timers do not retransmit or exhaust entries; unacknowledged entries remain until an ACK or test reset.
5. A cumulative or frame acknowledgement releases the corresponding sender buffer entries.
6. Receivers still record RX ingress metrics; TX acknowledgements do not replace those metrics.

The core exposes an `ObservabilityStats` snapshot containing the strategy, retry and reliable state, ACK frames received, loss reports received, retries sent, retry exhaustions, RX retry-cache evictions, queued and acknowledged frame counts, and the current unacknowledged count. Exact and cumulative ACK handling suppresses duplicate accounting, including retry-array overflow and sequence wraparound. Counters are reset with the other per-test protocol state.

### 7.3 Hybrid observability

`HYBRID` is intended for transfers that need reliability with lower acknowledgement overhead, such as file transfer.

In `HYBRID` mode:

1. A receiver sends a cumulative ACK every `HYBRID_ACK_INTERVAL` newly received frames/chunks from a sender, provided the highest contiguous sequence number has advanced since the previous cumulative ACK.
2. A receiver sends a cumulative ACK at the final chunk of a fragmented message. Unfragmented messages use the interval rule rather than forcing an ACK on every message; a final cumulative ACK is emitted at teardown for any remaining partial interval.
3. A receiver sends loss reports for declared gaps regardless of whether retry is enabled, without waiting for the periodic interval. These reports are observability feedback; the sender acts on them for recovery only when retry is enabled.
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

When retry is enabled, the sender retains retry candidates. On an `RX_SKIPPED` loss report, it schedules every retained frame in the reported missing range for retry, subject to the retry window and retry limits. Already acknowledged frames are not retried. In RX mode only these NACK-requested entries are eligible for retransmission; timer expiry alone is not eligible. Because RX has no positive ACK, its retry cache is best-effort: when `RETRY_WINDOW` is full, the oldest candidate is evicted, `retry_evicted` is incremented, and its payload may be released. Eviction is cache release, not a retry-exhaustion event, and a later NACK for an evicted frame cannot be satisfied.

Gap metric events are coalesced once per declared range. This does not change wire behavior: loss reports are still emitted for every consecutive 255-frame chunk, and receivers must not drop chunks to reduce event-queue pressure.

A retry sets `TX_RETRY` and updates the retry ordinal. A receiver ignores a retry for an already delivered or buffered frame for delivery purposes. TX and hybrid send a frame ACK for such a duplicate, including hybrid mode, to help a reliable sender release its buffer when the original ACK was lost; RX does not send a positive data ACK.

Retry period times total retries MAY exceed the latency deadline. The stale-data policy determines whether late data is delivered; it does not implicitly change the retry count or enable retry.

### 7.5 Reliable preset

The reliable preset is exactly `STRATEGY in {TX, HYBRID} AND RETRY_ENABLED AND RELIABLE`. It is invalid in RX and is rejected by configuration validation. In this preset:

- retransmission continues until a valid ACK releases each frame; `TOTAL_RETRIES` does not cause exhaustion;
- a full retry window or caller-provided transmit pool causes backpressure or a window/buffer-full result, never silent overwrite or drop;
- the embedding application MAY block and poll for ACKs/loss reports until space is available. The single-threaded core itself does not create threads or sockets;
- `retry_evicted` is not used for TX/hybrid reliable operation.

This is a no-silent-loss/backpressure contract for retained frames, not an unconditional network delivery guarantee. It does not override CRC rejection, the configured stale-data policy, or application-level rejection; those remain explicit errors/metrics. If the path or ACK feedback never recovers, a reliable sender can retry or wait forever. Applications that require a bounded completion time must use non-reliable retry and handle `RETRY_EXHAUSTED`, or impose an application-level deadline and report failure.

In non-reliable retry mode, the retry-exhaustion policy is **DROP_AND_NOTIFY**. When `TOTAL_RETRIES` is exhausted without an acknowledgement, the sender MUST stop retransmitting, remove the frame from its retry window, and notify the application with a `RETRY_EXHAUSTED` event containing the sender participant ID and sequence number. The core MUST NOT silently overwrite the frame or deliver it as a new message. The application retains ownership of the payload buffer until the notification has been delivered; the core may then release or reuse the buffer according to the registered buffer-pool API. A later retransmission of the same sequence number is not permitted; new data requires a new sequence number. A different exhaustion policy requires a specification revision.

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

Stale-data policies are defined at message granularity:

| Policy | Behavior |
| ------ | -------- |
| `DROP` | Drop a message if its final frame exceeds the latency deadline. Drop a late unfragmented frame. Do not deliver a partial message after a late chunk. |
| `ALL` | Accept valid, nonduplicate messages even when late. If retry is enabled, gap reports may still request missing frames. |
| `LATEST` | Drop late messages and retain only the newest complete message from a sender when older messages are still buffered. Discard superseded buffered messages. |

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
| 4 | `TIME_ANNOUNCE` | Coarse time announcement/request; not an ID arbitration mechanism. |
| 5..7 | Reserved | Must be zero. |

The discovery timestamp is nanoseconds since the Unix epoch. It is not used to arbitrate participant ID conflicts.

### 9.3 Static assignment

1. Configure the participant ID before joining the channel.
2. Announce `ID_ESTABLISHED` on the discovery channel.
3. Respond to `ANNOUNCE_REQUEST` with `ID_ESTABLISHED`.
4. If another sender uses the same ID on data or discovery, transmit `ID_CONFLICT` and invoke the conflict callback.
5. The application must resolve a static ID conflict; the core does not silently reassign a static ID.

### 9.4 Dynamic assignment

Dynamic discovery is best-effort and does not use timestamp arbitration. The discovery timing defaults and period-zero announcement behavior are defined in section 4.1. Candidate reassignment uses randomized backoff and a retry limit; established periodic announcements can be disabled by setting `DISCOVERY_ANNOUNCE_PERIOD_US` to `0`.

1. Select a random 14-bit participant ID and transmit `ID_REQUEST`.
2. Start a discovery window, initially one second.
3. During the window, if another `ID_REQUEST` or `ID_ESTABLISHED` for the same ID is received, abandon the candidate ID and restart with a new random ID.
4. At the end of the window without a conflict, transmit `ID_ESTABLISHED` and begin periodic announcements.
5. After establishment, if an `ID_REQUEST` for the same ID is received, respond with `ID_ESTABLISHED`.
6. After establishment, if another `ID_ESTABLISHED` for the same ID or non-discovery data with the same ID is received, transmit `ID_CONFLICT`, invoke the critical conflict callback, and stop using the conflicting ID until the application resolves it.
7. `ANNOUNCE_REQUEST` causes established participants to announce themselves.
8. `TIME_ANNOUNCE` may be used for coarse external clock synchronization; it does not affect ID assignment.

Dynamic discovery does not guarantee conflict-free operation under adversarial or simultaneous startup conditions. Applications requiring deterministic IDs should use static assignment.

## 10. Core APIs

### 10.1 Upstream API

The upstream API sends and receives Carrot frame byte slices or borrowed frame references. It supplies the maximum supported frame size when registered.

The upstream API provides an immediate send operation and a queued/`send_ready` operation. The queued operation accepts a FIFO snapshot of currently available frame references so the transport can assess MTU capacity and form batches. A transport without batching support MAY implement it by calling its immediate send operation once per frame.

The core serializes frames into caller-provided byte buffers or borrowed header/payload references before calling the upstream operation. No hidden core-owned send buffer is required. Borrowed frame/payload references and caller-provided buffer pools are the preferred API model. Zero-copy is an optional transport capability; a transport MAY copy as a fallback. Queue snapshots and partial-send remainders use the same ownership rules. The upstream implementation owns transport addresses, routing, and transport-specific batch envelopes.

Upstream send and receive callbacks are blocking unless the transport API explicitly provides a nonblocking variant. Implementations must define buffer ownership and callback lifetimes before exposing a C or language binding.

### 10.2 Downstream transmit API

The immediate downstream transmit API accepts:

- A flat payload byte slice or borrowed payload reference and explicit length.
- An optional message origin timestamp in nanoseconds since the Unix epoch. If omitted, the core samples its clock when the message is queued; application-provided timestamps are preserved.
- Optional application metadata needed by the core, such as a reassembly context.

The core chunks the payload when necessary and assigns sequence numbers. The application does not need a heap-allocated vector if it can provide a contiguous buffer, borrowed references, or a streaming source.

#### Queued transmission

The downstream API also provides queue and flush/`send_ready` operations:

1. A queue operation accepts a payload or an already serialized frame and stores it in a caller-provided FIFO queue. Queueing MUST NOT invoke an upstream send operation.
2. Queue storage, capacity, and ownership are supplied by the embedding application. A full queue returns an error or applies backpressure; frames are never silently discarded.
3. For payload queue operations, sequence numbers, chunk numbers, and origin timestamps are assigned when the frame is queued. An already serialized frame retains its assigned metadata. Queued payload buffers remain borrowed and immutable until transmission completes or the frame is released by a `RETRY_EXHAUSTED` notification, whichever occurs first.
4. The flush/`send_ready` operation submits all frames currently in the queue to the upstream transport's queued-send operation as one FIFO snapshot. It does not wait for future frames. The final of several queue calls may therefore be a flush call without resubmitting a payload.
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

### 10.4 Execution model

The core is single-threaded by default. A one-thread-per-channel configuration is permitted, but thread creation and synchronization belong to the embedding application or transport. The core itself requires no operating system.

### 10.5 Embedding and bindings

The reference core implementation is a Rust `#![no_std]` library. Heap allocation is optional and MUST NOT be required for the fixed-buffer API. All core buffers and persistent state are supplied by the embedding application through fixed-buffer or buffer-pool APIs. The core does not own an allocator or implement a cache policy; the firmware integrator controls memory placement, alignment, cache/DMA attributes, and buffer lifetime. An ESP32 port supplies a custom upstream transport and an application-provided clock; it does not require POSIX sockets.

The fixed-buffer API accepts caller-provided buffers and borrowed payload slices or descriptors. This is the reviewed ownership model: borrowed buffers/descriptors and caller-provided pools are used from the start, while a Linux or other transport may make an explicit copy as a fallback. Zero-copy operation is available when the selected transport supports borrowed send/receive buffers; buffer lifetime extends through send, ACK release, RX retry-cache eviction, retry-exhaustion notification, or downstream DMA completion as applicable. The core does not implement a cache policy.

The Linux reference client uses the `std` POSIX transport. PyO3 bindings are a separate `std`-enabled binding layer around the same core. They MUST NOT change the core wire format or require the core itself to depend on Python.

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
- Minimum, mean, median, p95, p99, and maximum latency for the reference client.
- Clock-synchronization/timestamp-valid status.

The reference Linux client MUST print latency statistics in RX, TX, and hybrid modes. It uses RX ingress observations in every mode; TX or hybrid acknowledgements are used for recovery, not as a substitute for local RX measurements.

If clocks are not synchronized, the client prints sequence/loss statistics and reports latency as unavailable rather than fabricating latency values.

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
3. Data, acknowledgement, and discovery header lengths and reserved-bit handling.
4. Sequence increment, 16-bit rollover, retry sequence reuse, and duplicate suppression.
5. Unfragmented and multi-chunk message assembly, including incomplete-message handling.
6. RX gap detection, out-of-order buffering, and loss reports.
7. TX acknowledgement-driven retries.
8. Hybrid periodic/cumulative ACKs, gap reports, retry windows, and buffer-full behavior.
9. Static and dynamic participant ID flows, including conflict callbacks.
10. Operation without clock synchronization and explicit invalid-latency reporting.
11. UDP datagram, MTU-derived batching, queued-flush ordering, and re-batching behavior defined by `ethernet_udp_multicast_spec.md`.
12. Independent RX NACK-only retry, TX/hybrid timer retries, reliable retry-until-ACK/backpressure, RX cache eviction, duplicate-ACK release, and rejection of unsuccessful ACKs.

## 15. Compact frames and future extension

Carrot core frames remain compact by default. Reserved bytes MUST NOT be added to headers or payloads speculatively for hypothetical future expansion. Constrained transports use the existing upstream maximum-frame-size and chunking mechanisms. Transport-specific framing, segmentation, padding, DLC handling, and alignment remain transport responsibilities.

If a concrete future extension is required, evaluate an explicit extension frame or a versioned core layout at that time. Do not hide extension fields in padding or reserved payload bytes. Reserved flag bits and frame type `3` remain reserved until their semantics are defined by a future core revision.

## 16. Open decisions for the next iteration

The following items must be confirmed before calling this document a complete interoperability specification:

1. Define the remaining reference application-profile wire formats. Application-specific L2 batch metadata is outside the Carrot core and is required only when independent clients need to share that format.
2. Define the deterministic application-level policy for resolving a post-establishment dynamic ID conflict; the core currently reports a critical conflict rather than automatically arbitrating it.
3. Define application-specific deadline and error policy for reliable mode. The core preset deliberately trades bounded completion for no silent drop; non-reliable retry provides bounded retry budgets and explicit loss reporting.
3. Specify concrete Rust API signatures for borrowed-buffer/descriptor and queued-flush operations, consistent with the reviewed borrowed-buffer/caller-provided-pool ownership model, ID-precedence rule, optional-origin-timestamp fallback, and discovery configuration, including capability negotiation for custom zero-copy transports. Alignment and cache policy remain firmware-specific.
