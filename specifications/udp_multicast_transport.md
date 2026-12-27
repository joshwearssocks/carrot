# Carrot Ethernet / UDP Multicast Transport Specification

**Status:** v0.1.0 working draft
**Core reference:** [`carrot_spec.md`](./carrot_spec.md) (working draft)

This document specifies the Ethernet/UDP multicast transport profile for Carrot. It is transport-specific and is not part of the transport-independent Carrot core wire format.

The keywords **MUST**, **MUST NOT**, **SHOULD**, **MAY**, and **SHOULD NOT** are normative.

## 1. Scope

This specification defines:

- UDP multicast channel configuration.
- Unbatched and batched UDP datagram formats.
- Transport batch-envelope serialization.
- MTU and maximum-frame calculations.
- Batch loss, retransmission, and re-batching behavior.
- The boundary between standard UDP and custom zero-copy/DMA transports.

Carrot data, acknowledgement/loss, and discovery frame formats remain defined by the core specification. This document does not redefine their semantics.

Application payloads are opaque to Carrot. A client application may pack any application data, including multiple L2 frames, into one Carrot payload. Such application-level packing is not a UDP transport batch and is not interpreted by this specification.

## 2. Compatibility assumptions

No semantic-version field or negotiation is included in the protocol for now. All nodes are assumed to support semantically compatible core and transport behavior.

Specification document version numbers are for document management only and are not wire fields. A future protocol revision may add explicit version negotiation.

## 3. Transport configuration

The following values are transport configuration, not core configuration. Every value is overridable by the embedding application.

| Option | Default | Meaning |
| ------ | ------- | ------- |
| `BATCH_MODE` | `NONE` | `NONE` for one Carrot frame per UDP datagram; `CARROT` for dynamic batching at flush time. |
| `FEEDBACK_MODE` | `GROUP` | `GROUP` sends acknowledgement/loss frames to the channel multicast group. `UNICAST` sends them directly receiver→sender. The reliable preset (core 7.6) MUST use `UNICAST`. |
| `PATH_MTU` | `1500` bytes or the actual path MTU | IP path MTU used to derive the maximum UDP payload. The transport uses the lower usable value when paths differ. |
| `MULTICAST_GROUP` | Deployment-specific | Multicast group for the logical channel. |
| `UDP_PORT` | Deployment-specific | UDP port for the logical channel. |
| `DISCOVERY_GROUP` / `DISCOVERY_PORT` | Deployment-specific | Optional separate discovery channel mapping. |

`BATCH_MODE=NONE` disables batching. When `BATCH_MODE=CARROT`, the transport forms batches when flush is called, using the frames immediately available in the queue. There is no protocol-level maximum batched frame count: the count is determined by the available frames, their sizes, and the maximum UDP payload derived from `PATH_MTU`.

Both endpoints on a logical channel MUST use the same `BATCH_MODE`, because this profile does not auto-detect batch mode from the first bytes of a datagram. A receiver MAY inspect the leading bytes of a datagram that failed decoding for the batch magic solely to produce a named diagnostic ("`BATCH_MODE` mismatch?"); it MUST NOT alter datagram interpretation based on that inspection. Endpoints need not have identical path MTUs; the sender MUST use the lower usable path MTU. `PATH_MTU` MUST be large enough for the batch header, one entry-length field, and at least one valid Carrot frame.

## 4. UDP wire format

All multibyte integers in this transport specification are big endian. IP and UDP headers are outside the Carrot/UDP payload described here.

### 4.1 Unbatched format (`BATCH_MODE=NONE`)

Each UDP datagram contains exactly one complete Carrot frame:

```text
+------------------------------+
| Carrot frame bytes           |
| (data, acknowledgement/loss, |
|  or discovery)               |
+------------------------------+
```

There is no transport prefix, length field, delimiter, padding, or trailing data. The UDP payload length is exactly the Carrot frame length.

The Carrot frame formats and sizes are defined in core specification sections 5, 6, and 9.

### 4.2 Batched format (`BATCH_MODE=CARROT`)

Each UDP datagram contains one transport batch envelope followed by one or more complete Carrot frames.

#### 4.2.1 Batch header

The batch header is 8 bytes:

| Byte offset | Size | Field | Required value / meaning |
| ---------- | ---- | ----- | ------------------------ |
| 0 | 2 | `magic` | `0x4352` (`CR` in ASCII) |
| 2 | 1 | `envelope_version` | `1` |
| 3 | 1 | `flags` | `0`; reserved bits must be zero |
| 4 | 4 | `frame_count` | `u32` number of embedded Carrot frames; actual count is limited by available frames and MTU capacity |

The magic value does not provide auto-detection. The configured `BATCH_MODE` determines how the datagram is interpreted. `envelope_version` identifies only this UDP batch wire layout; it is not a core semantic-version negotiation field.

#### 4.2.2 Batch entries

Each entry immediately follows the previous entry and has this layout:

| Byte offset within entry | Size | Field |
| ------------------------ | ---- | ----- |
| 0 | 2 | `frame_length` |
| 2 | X | Exact Carrot frame bytes |

`frame_length` is the exact length of the embedded Carrot frame and MUST match the bytes present in the entry. There is no padding between entries and no trailing padding after the last entry.

The complete datagram length MUST equal:

```text
8 + sum(2 + frame_length[i]) for i = 0 .. frame_count-1
```

A receiver MUST reject a batch if:

- The magic or envelope version is incorrect.
- `flags` is nonzero.
- `frame_count` is zero or does not match the number of entries present.
- Any `frame_length` is zero, exceeds the remaining datagram bytes, or does not match a valid Carrot frame length.
- The datagram has trailing bytes after the declared entries.

The transport removes the batch envelope and delivers each embedded Carrot frame to the core independently. The core never parses or stores the batch header or entry lengths. Batch failures split into two classes with different scopes:

- **Structural envelope failure** — bad magic, version, flags, or count, a truncated entry, a `frame_length` beyond the remaining datagram, or trailing bytes: the whole datagram is rejected (list above).
- **Semantic entry failure** — the entry is structurally intact but fails core frame rules (invalid length class, reserved bits, or a payload CRC mismatch): discard that entry, surface a core error event for it (core code `FRAME_PARSE_ERROR` or `CRC_MISMATCH`, counted), and continue parsing subsequent entries. `frame_length` remains authoritative for skipping to the next entry. The lost entry recovers through normal core gap/retry behavior like any other loss.

#### 4.2.3 Alignment and zero-copy

The standard UDP batch wire format does not require or guarantee any payload alignment. Implementations MUST use byte-oriented parsing and MUST NOT cast datagram bytes to aligned structs.

A custom zero-copy/DMA transport is responsible for any alignment, cache-coherence, and descriptor-layout requirements. Those requirements are firmware/transport implementation details and do not change this wire format. A custom transport that differs on the wire must be specified separately and MUST NOT claim standard UDP interoperability unless it also supports this format.

## 5. Multicast and channel behavior

For the initial reference profile:

- Data frames, acknowledgement/loss frames, and discovery frames are all sent using UDP multicast.
- A logical Carrot channel maps to one multicast group and UDP port.
- Discovery may use a separate multicast group and port.
- A sniffer joined to the configured group and port can observe all Carrot traffic, using the configured batch mode to parse the datagrams.
- Batching MUST NOT cross logical channels.

The transport owns socket creation, multicast membership, source/destination addresses, loopback handling, and routing. The core does not interpret IP addresses or ports.

The transport MUST distinguish frames generated by the local node from frames generated by another node, using an opaque source identity or disabled multicast loopback. It MUST NOT discard a frame solely because its participant ID equals the local ID, since that could hide an ID conflict. The source identity handed to the core carries a `loopback` indication: `true` only for frames the kernel genuinely delivered back from the local socket (loopback enabled), `false` for all wire-originated frames. Same-ID frames marked non-loopback are foreign and reach the core, where the core-side ID-conflict rule applies (core 9.5). The transport suppresses true loopback copies rather than filtering by participant ID.

For `FEEDBACK_MODE=UNICAST`, the transport maintains a participant-ID → source-address mapping learned **passively** from the source address of every data and discovery frame it receives on the channel. An acknowledgement or loss frame is then sent directly to the mapped address of its `origin_participant_id`. Feedback for an unmapped origin falls back to the group. The mapping is transport state only; the core wire format and processing rules are unchanged.

## 6. MTU and size calculations

The transport calculates the maximum Carrot frame size from the actual path MTU and reports it to the core. The core does not hard-code Ethernet MTU values.

For a 1500-byte IP MTU with minimum IP and UDP headers, the unbatched limits are:

| IP version | Maximum UDP payload | Maximum data payload with a 24-byte Carrot header |
| ---------- | ------------------ | ------------------------------------------------- |
| IPv4 | 1472 bytes | 1448 bytes |
| IPv6 | 1452 bytes | 1428 bytes |

These are minimum-header calculations, not a guarantee for every path. The transport MUST use the actual path MTU and MUST NOT rely on IP fragmentation.

`max_udp_payload` is derived from `PATH_MTU` minus the actual IP and UDP header sizes. It is not a separate static batch-size setting.

For a batched datagram with `N` entries:

```text
sum(frame_length[i]) <= max_udp_payload - 8 - (2 * N)
```

To guarantee that even a one-frame batch fits, the transport reports a conservative maximum Carrot frame size of:

```text
max_carrot_frame_size = max_udp_payload - 8 - 2
```

The value reported to the core MUST be the same value every downstream admission check consumes — the core `max_frame_size`, single-frame CLI validation, and batch planner entry limits all use the reported maximum. A frame admitted at exactly the reported maximum MUST always be transmittable in a one-entry batch; admission limits derived from any other formula are non-conforming.

For data frames, the corresponding maximum payload is:

```text
max_data_payload = max_carrot_frame_size - 24
```

If a frame cannot fit, the core must chunk it or return an error according to its configuration. The transport must account for batch-envelope and entry-length overhead before accepting a frame.

The UDP checksum remains a transport concern and covers the complete UDP payload, including any batch envelope. The Carrot payload CRC remains payload-chunk-only and does not replace UDP or IP checksums.

## 7. Queued transmission, batch formation, and recovery

### 7.1 Queued transmission and dynamic batch formation

The core downstream API provides `queue` and `flush` operations. Queueing does not send. On flush, the core calls the upstream queued-send operation with a FIFO snapshot of the frames currently available. The transport uses that snapshot and does not wait for future frames.

For `BATCH_MODE=NONE`, the transport sends each available frame in a separate UDP datagram.

For `BATCH_MODE=CARROT`, the transport greedily packs consecutive frames in order:

1. Start with an empty batch and a payload capacity of `max_udp_payload - 8` bytes.
2. Each entry requires `2 + frame_length` bytes.
3. If the next frame fits in the remaining capacity, append it to the current batch.
4. If it does not fit and the current batch is nonempty, emit the current batch and start a new one with that frame.
5. If a single frame cannot fit in an empty batch, return a frame-too-large error; the core must chunk it before queueing.
6. Continue until the snapshot is empty, emitting additional batch datagrams as needed. Frames are never reordered or skipped to improve packing.

If only one frame is available, the transport emits a one-entry batch without waiting for more frames. Frames queued after the flush snapshot are handled by a later flush. There is no static maximum frame count; the MTU and available frame sizes determine how many fit.

Retry frames use the same queue/flush mechanism when a retry is due and MAY be batched with other immediately available frames.

### 7.2 Batch loss, recovery, and re-batching

Batch boundaries have no Carrot core semantics. A batch is only a UDP transport optimization.

If one batched UDP datagram is lost, every Carrot frame embedded in that datagram is lost. Recovery remains based on each sender's Carrot sequence numbers:

1. The receiver detects missing sequence numbers independently for each data sender.
2. The receiver sends loss reports for all missing consecutive sequence ranges, using the core `RX_SKIPPED` mechanism, addressed per `FEEDBACK_MODE`. A single lost batch may require multiple loss reports. These reports are observability feedback; only the sender's retry setting controls recovery.
3. If a lost batch contained frames from multiple senders, each sender's sequence stream is handled independently.
4. When retry is enabled, the sender schedules all retained frames in each reported missing range for retransmission, subject to its retry window and retry limits. RX retry is NACK-driven only; TX/hybrid retry also uses ACK/timeout-driven retransmission. The reliable preset retries until ACK and applies backpressure rather than dropping on a full window/pool.
5. The sender MAY place retransmitted frames into a new batch. It is not required to reproduce the original batch composition or batch boundaries.

A retry retains its original Carrot sequence number, chunk number, payload, checksum, and origin timestamp. Only the transport batch envelope may differ.

New data frames from a sender SHOULD be sent in sequence order across batches. Retries MAY arrive out of order; receivers MUST use the core reorder, duplicate, and gap state machines rather than assuming batch order.

Acknowledgement/loss and discovery frames do not have Carrot data sequence numbers. Their loss is handled by the applicable retry timers, subsequent loss reports, and periodic discovery announcements as defined by the core; RX retry does not use timer-only retransmission, and there is no batch-level acknowledgement.

## 8. Standard UDP and custom zero-copy transports

The standard UDP profile does not guarantee zero-copy behavior. A contiguous socket API may require copies.

A custom transport may instead provide:

- Borrowed application payload buffers or descriptor lists on send.
- Borrowed received-buffer slices on receive.
- Scatter-gather or DMA-descriptor transmission.
- Direct handoff of a received buffer to another device or MAC.

The core may serialize headers into caller-provided header storage, but MUST NOT modify payload bytes on a zero-copy path. The application retains ownership of buffers until the relevant send or downstream DMA completion. Cache maintenance, alignment, memory placement, and lifetime management belong to the firmware integrator and custom transport.

Core assemble/reassembly may require a copy. Zero-copy is available only when the payload can be borrowed without such reassembly. Application-level L2 batch metadata must be supplied by the client application if the downstream device needs individual frame offsets and lengths; Carrot core does not interpret that metadata.

## 9. Conformance tests

A compatible UDP transport implementation MUST pass tests for:

1. Unbatched datagram encoding and exact length handling.
2. Batched encoding with one and multiple frames.
3. Big-endian batch header and entry-length decoding.
4. Rejection of bad magic, versions, flags, counts, lengths, and trailing bytes.
5. Queued flush with 15 frames, including greedy in-order packing and multiple MTU-sized datagrams when necessary. In reliable TX/hybrid mode, a full transmit window/pool applies backpressure until every tracked receiver's ACK releases space; in RX retry mode the bounded cache may evict old candidates and must report `retry_evicted`.
6. MTU calculations with and without batch overhead, including admission at exactly `max_udp_payload - 10` (transmits in a one-entry batch) and rejection one byte larger.
7. Per-entry batch isolation: one semantically corrupt entry in an N-entry batch leaves the other N−1 entries delivered with one counted error event for the bad entry; structural envelope failures still reject the whole datagram.
8. Loss of a multi-frame batch and generation of all required per-sender loss reports.
9. Re-batching retries without changing Carrot sequence numbers or payloads.
10. Multicast sniffing of data, acknowledgement/loss, and discovery traffic; with `FEEDBACK_MODE=UNICAST`, feedback frames arrive point-to-point (visible to a sniffer on the path) and rely on the passively learned address mapping, falling back to the group for unmapped origins.
11. Source identity `loopback` marking: locally generated loopback copies are suppressed, and a foreign frame using the local participant ID reaches the core conflict rule instead of being silently dropped.
12. Operation with a custom borrowed-buffer transport without core allocator or cache-policy dependencies.
