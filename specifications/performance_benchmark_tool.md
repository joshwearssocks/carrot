# Carrot Performance Benchmarking Application Specification

**Status:** v2.0 working draft  
**Scope:** Performance benchmarking application profile, reference CLI, and transport abstraction.

This document defines an application profile built on Carrot. It does not change the Carrot core wire format. Profile version 2 is required on both peers because the START flags now distinguish retry from the reliable preset; version 1 peers are not compatible. All application multibyte integers are big endian. CAN-FD is intentionally excluded from V1, but the transport interface is defined so another transport can be added without changing the benchmark application.

## 1. Goals, roles, and operating modes

The benchmark evaluates communication paths, latency, throughput, loss, duplication, reordering, and QoS behavior.

There are two CLI roles:

- **Client (`-c`/`--client`)**: starts tests and, in echo mode, receives echoed payloads and computes per-server RTT statistics.
- **Server (`-s`/`--server`)**: receives commands and data, performs the selected operation, and returns aggregate statistics. Multiple servers may participate, each with a unique participant ID.

A test uses one transport channel, one profile version, and one test ID. Participant IDs must be unique within the test.

The START command selects one of three operating modes. These are configurations for handling DATA frames, not alternatives to DATA frames:

| Mode | Data flow | Required behavior |
| ---- | --------- | ------------------ |
| `read` | Client sends → servers receive | Servers collect and report metrics for client DATA. |
| `echo` | Client sends → servers echo back to client | Each server echoes each received client DATA payload to the client. The client computes RTT statistics separately for each connected server. |
| `broadcast` | Server sends → every other participant, including the client | Each server transmits its configured DATA stream to all other participants, including the client and other servers. Unthrottled operation uses bounded event-loop bursts with ACK/STOP polling between bursts; there is no application rate cap. |

## 2. Application wire format

Every Carrot payload contains one application message. The common application header is 36 bytes:

| Offset | Size | Field | Required value / meaning |
| ------ | ---- | ----- | ------------------------ |
| 0 | 2 | `magic` | `0x4250` (`BP` in ASCII) |
| 2 | 1 | `version` | `2` |
| 3 | 1 | `message_type` | `0` = START, `1` = DATA, `2` = STOP, `3` = STATS, `4` = ECHO |
| 4 | 8 | `test_id` | Unique identifier for the test run |
| 12 | 8 | `message_sequence` | DATA/ECHO sequence, starting at 0 and increasing by 1 |
| 20 | 4 | `payload_length` | Number of application bytes after the 36-byte header |
| 24 | 4 | `total_messages` | Expected or actual DATA message count; `0` in DATA/ECHO |
| 28 | 8 | `total_bytes` | Expected or actual application data bytes; `0` in DATA/ECHO |

START and STOP have no application data payload except the setup structure described below. STATS and ECHO use the payload structures defined in sections 3 and 4.

For DATA message sequence `s`, application data byte `i` MUST be `(i + s) & 0xff`. Servers and clients MAY verify this pattern and count mismatches as `pattern_errors`.

Messages with invalid magic, version, type, length, or totals are counted as `invalid_messages`. Valid messages with a different test ID are counted as `other_test_messages`.

### Single-frame requirement

Version 2 benchmark DATA and ECHO messages MUST fit in one Carrot data frame. The validation bound is the **transport-reported maximum Carrot frame size** (UDP profile: `max_carrot_frame_size = max_udp_payload - 8 - 2` when batching can be forced into a one-entry batch), never the raw UDP payload:

```text
36 + payload_length + 24 <= max_carrot_frame_size
```

START, STOP, and STATS also must fit in one Carrot data frame. The reference CLI rejects larger messages rather than fragmenting them. Fragmented benchmarking can be added in a later profile revision.

## 3. START setup payload

START has a 72-byte setup payload with the following layout:

| Offset | Size | Field | Meaning |
| ------ | ---- | ----- | ------ |
| 0 | 1 | `operation` | `0` = read, `1` = echo, `2` = broadcast |
| 1 | 1 | `observability_strategy` | `0` = RX, `1` = TX, `2` = hybrid |
| 2 | 1 | `stale_policy` | `0` = drop, `1` = all, `2` = latest |
| 3 | 1 | `flags` | Bit 0 retry, bit 1 clock sync, bit 2 latency metrics, bit 3 initial wrap, bit 4 dynamic discovery, bit 5 reliable; bits 6..7 zero. Reliable requires TX/hybrid and implies bit 0 |
| 4 | 4 | `duration_secs` | Test duration; `0` means unlimited |
| 8 | 8 | `message_count` | Expected DATA count; `0` means use duration/unlimited |
| 16 | 4 | `message_size` | Application DATA bytes per message |
| 20 | 4 | `rate_messages_per_sec` | Message rate limit; `0` means unlimited |
| 24 | 8 | `rate_megabits_per_sec_x1000` | Application payload rate in thousandths of Mbit/s; `0` means unlimited |
| 32 | 4 | `hybrid_ack_interval` | Hybrid cumulative ACK interval |
| 36 | 4 | `latency_deadline_us` | Maximum acceptable latency |
| 40 | 2 | `total_retries` | Retries after the original frame |
| 42 | 2 | `retry_window` | Maximum unacknowledged frames |
| 44 | 2 | `reorder_window` | Maximum reorder span |
| 46 | 2 | `reserved` | Must be zero |
| 48 | 4 | `retry_period_us` | Retry period |
| 52 | 4 | `reorder_timeout_us` | Reorder timeout |
| 56 | 4 | `message_timeout_us` | Incomplete-message timeout |
| 60 | 4 | `queue_capacity` | Transmit queue capacity; `0` means core default |
| 64 | 4 | `reassembly_buffer_size` | Reassembly capacity; `0` means core default |
| 68 | 4 | `max_frame_size` | Maximum Carrot frame size; `0` means transport default |

The rate fields are mutually exclusive. `rate_megabits_per_sec_x1000` uses application payload bits and permits fractional Mbit/s values in increments of 0.001. If both rate fields are nonzero, the setup is invalid.

The START flags carry the test's QoS intent, and the server MUST apply them to its own core configuration and reporting, not only its CLI defaults: the `clock sync` bit selects whether the server treats latency samples as synchronized (`clock_sync`), and the `latency metrics` bit enables receive timestamps in its ACK frames. A server whose CLI enabled `--clock-sync` while START clears the bit reports `clock_sync = false` for that test; START is authoritative for the duration of the test.

## 4. Aggregate statistics and echo RTT statistics

### 4.1 AggregateStats payload

STATS has a 76-byte payload with this layout:

| Offset | Size | Field | Meaning |
| ------ | ---- | ----- | ------ |
| 0 | 8 | `total_messages` | Unique DATA messages for the entire session |
| 8 | 8 | `total_bytes` | Application DATA bytes for the entire session |
| 16 | 8 | `average_goodput_mbps_x1000` | Session-average goodput in thousandths of Mbit/s |
| 24 | 8 | `lost_messages` | Expected messages minus unique received DATA messages |
| 32 | 4 | `loss_ratio_ppm` | Loss ratio in parts per million |
| 36 | 8 | `latency_min_us` | Minimum session latency |
| 44 | 8 | `latency_mean_us` | Mean session latency |
| 52 | 8 | `latency_p95_us` | 95th-percentile session latency |
| 60 | 8 | `latency_p99_us` | 99th-percentile session latency |
| 68 | 8 | `latency_max_us` | Maximum session latency |

Latency fields are microseconds. `u64::MAX` means no valid sample. `average_goodput_mbps_x1000` is computed from total session bytes and elapsed time, not by averaging interval rates. `loss_ratio_ppm` is `lost_messages * 1,000,000 / expected_messages`, clamped to 1,000,000.

The STATS header uses `message_type = 3`, `payload_length = 76`, `message_sequence = total_messages`, and the actual `total_messages` and `total_bytes` values. A server sends STATS to the client after teardown and also prints the aggregate locally.

### 4.2 Echo RTT statistics

In echo mode, the client records the original send timestamp for each DATA sequence and computes RTT as:

```text
rtt = echo_rx_ingress_timestamp_ns - original_client_send_timestamp_ns
```

Both timestamps come from the client clock, so clock synchronization between client and server is not required for RTT. RTT statistics are maintained **separately for each connected server**, keyed by the echo frame’s sender participant ID. Each server’s statistics include sample count, minimum, mean, p95, p99, and maximum RTT in microseconds. The client includes these per-server results in its final human and JSON output. No additional wire message is required for V1.

## 5. Test lifecycle

1. The client selects a test ID and transmits START with the selected operation and QoS setup.
2. The client and servers perform the selected operation:
   - **read:** client DATA is delivered to servers.
   - **echo:** client DATA is delivered to servers, and each server echoes it to the client.
   - **broadcast:** each server transmits DATA to every other participant, including the client.
3. The client transmits STOP to tear down the test.
4. Each server prints and transmits AggregateStats to the client, resets application and core protocol state, and waits for the next client. STATS is client-bound and does not establish a server-side test. START, STOP, and STATS are retransmitted a configurable number of times; duplicate controls are idempotent. These control retransmissions are application-level: each retransmission is a **new Carrot frame with a new Carrot sequence number**, not a Carrot retry (`TX_RETRY` is never set on control retransmissions). When the transport uses unicast feedback (reliable preset), STATS teardown additionally uses unicast addressing and MAY increase `--stats-retries`, because the client's STATS receipt no longer benefits from group visibility. An orphan STOP received before START or DATA is ignored. For duration-based tests, a server stops originative broadcast at the configured duration and, if STOP is still missing after a 200 ms grace period, finalizes with `stop_missing=true` rather than extending the test.

The server is silent while idle and runs indefinitely when `--timeout-secs` is `0`. On the first valid START, DATA, or STOP message of a test, it prints the table header once, then prints one row per statistics interval while the test is active. At STOP, it prints aggregate statistics and resets application and core protocol state. An explicit timeout limits total server lifetime; if a test is active at that point, its aggregate statistics are printed before exit. If STOP is missing at that explicit timeout, `stop_missing` remains true and the aggregate contains the data observed so far.

After finalization, the reference server enters a control-drain window before resetting core protocol state. The window is `max(200 ms, stop_retries * stop_retry_ms + 100 ms)`. Late old-test datagrams are drained without being passed to the core during this window. A datagram containing a new START is preserved for normal processing, with the core reset immediately before it is handled. The core is otherwise reset only after the window expires. This prevents duplicate STOP/STATS retransmissions from being interpreted as new forward sequence gaps after a reset. The benchmark event queue is sized to hold a maximum 32,767-frame gap's NACK reports plus pending delivery/retry events; gap metric events are coalesced per declared range while every 255-frame NACK chunk is preserved.

The default mode is `read`. The default client duration is 10 seconds; `--duration-secs 0` means unlimited. The default server timeout is `0`, meaning run indefinitely. START and STOP use the selected Carrot observability/retry/reliable setup. The core does not retransmit these control frames; the application performs the configurable control retransmissions described below. A server that misses START sets `start_missing = true`; one that misses STOP sets `stop_missing = true`. A server may learn `test_id` from the first valid START, DATA, or STOP message. Messages with a different test ID are counted as `other_test_messages` and ignored.

## 6. Reference CLI and argument groups

```text
carrot-bench (-s|--server|-c|--client) [--id <participant-id>] [options]
```

Exactly one of `-s`/`--server` or `-c`/`--client` is required. `--id` is optional. If omitted, the CLI auto-negotiates an ID among peers using Carrot discovery messages with a one-second discovery window and randomized backoff. An explicit static ID overrides any transport-assigned ID.

### Transport group

```text
--transport <udp|can-fd>          Transport implementation; default udp
--group <IPv4-address>            Multicast group; default 239.255.0.42
--interface <IPv4-address>        Multicast interface; default auto-selected
--peer <address[:port]>           Point-to-point unicast channel (unicast transport
                                  profile); no multicast join; a bare address uses
                                  --port; requires an explicit --id because dynamic
                                  ID discovery needs a multicast channel
--port <u16>                      UDP port; default 45678
--mtu <usize>                     IP MTU; default 1500
--feedback <auto|group|unicast>   Feedback addressing; default auto (unicast under
                                  --reliable, group otherwise)
--no-batch                        Disable UDP frame batching
--loopback                        Enable multicast loopback for same-host tests
--socket-buffer <usize>           Requested UDP socket buffer bytes; default
                                  implementation default
```

`can-fd` is reserved for a future implementation and returns an unsupported-transport error in V1. The transport abstraction must allow another implementation without changing benchmark logic.

### Test group

```text
--operation <read|echo|broadcast|transmit> Operation in START; default read (`transmit` aliases `broadcast`)
--duration-secs <u64>             Client test duration; default 10; 0 means unlimited
--messages <u64>                  Client DATA message count; alternative to duration
--message-size <usize>            DATA application bytes; default 1024
--test-id <u64>                   Explicit test ID; otherwise generated
--rate-messages-per-sec <u64>     Message rate limit; default 0 (unlimited)
--rate-megabits-per-sec <f64>     Application payload rate limit; default 0 (unlimited)
```

The client accepts either `--duration-secs` or `--messages`, but not both. If neither is supplied, duration defaults to 10 seconds. `--messages` applies to client-originated read/echo streams; broadcast mode is server-originated and therefore rejects `--messages`, requiring a duration instead. The two rate options are mutually exclusive. Client-only test options and server-only lifetime options are rejected when used with the wrong role.

### QoS group

```text
--mode <rx|tx|hybrid>             Observability strategy; default rx
--hybrid-ack-interval <u32>       Hybrid ACK interval; default 8
--latency-deadline-us <u32>       Latency deadline; default 1,000,000
--retries <u16>                   Retries after original; default 3
--retry-period-us <u32>           Retry period; default 10,000
--retry-window <u16>              Retry window; default 8
--reorder-window <u16>            Reorder window; default 8
--reorder-timeout-us <u32>        Reorder timeout; default 50,000
--message-timeout-us <u32>        Message timeout; default 1,000,000
--stale-policy <drop|all|latest>  Stale-data policy; default drop
--retry                          Enable retransmission independently of observability
--reliable                       Reliable preset: TX/hybrid + retry + retry-until-ACK + blocking backpressure; invalid with RX
--clock-sync                      Enable synchronized latency measurements
--latency-metrics                 Include receive timestamps in ACKs
--verify-pattern                  Verify DATA payload patterns; default off for throughput
```

QoS and observability options default to the values in `carrot_core::config::Config::new`; the CLI does not introduce new core defaults. The reference client additionally polls for ACK/loss datagrams and applies bounded backpressure. **Observability mode, retry, and reliable are independent controls.** ACK and NACK reports are emitted for received data/declared DATA-sequence gaps regardless of retry; retry controls only whether the sender acts on them. A NACK reports a DATA gap, not ACK loss itself. `--mode` selects feedback only; `--retry` enables recovery; `--reliable` is a preset valid only with TX or hybrid and implies `--retry`. In reliable mode the CLI waits for ACK/released buffer space instead of dropping when the retry window or payload pool fills, and retries until ACK rather than exhausting `TOTAL_RETRIES`. Thus permanent loss can block a reliable run indefinitely; it is not an unconditional delivery guarantee. Reliable mode does not override CRC rejection, stale-data policy, or application-level rejection. Non-reliable retry uses `--retries` and reports exhaustion/drops. RX retry is NACK-driven and best-effort only. Clock synchronization and latency metrics are disabled by default unless explicitly enabled.

### Resource and output group

```text
--stats-interval-secs <u64>       Periodic output interval; default 1; 0 disables periodic output
--timeout-secs <u64>              Server lifetime timeout; default 0 (indefinite)
--arena-mb <usize>                Transmit payload pool size in MiB; default 64
--wire-arena-mb <usize>           Receive wire pool size in MiB; default 64
--json                            Emit JSON instead of human-readable output
--stats-timeout-secs <u64>        Client STATS collection timeout; default 3
--stats-retries <u32>             STATS transmissions during teardown; default 5
--stop-retries <u32>              STOP transmissions; default 5
--stop-retry-ms <u64>             STOP retransmission interval in ms; default 20
--start-retries <u32>            START transmissions; default 5
--start-retry-ms <u64>            START retransmission interval in ms; default 20
```

The reference CLI uses bounded payload and wire pools sized by `--arena-mb` and `--wire-arena-mb`. Its core event queue has 1,024 entries, with headroom for worst-case large-gap NACK reports, pending deliveries, and retry events. Slots are allocated lazily and reused only after `Core::payload_in_use` confirms that no queued, retry, pending-send, reorder, or borrowed-delivery frame references them. Slot handling uses an index/handle-based pool API; no mutable reference with an escaped lifetime leaves the pool module. Pool exhaustion triggers flush/backpressure rather than silently reusing live storage. Non-reliable retry may report a backpressure drop after its bounded wait; reliable TX/hybrid waits/polls until ACK releases storage. Receive polling uses a reusable raw datagram buffer, so empty polls do not consume pool storage. A production transport may instead provide caller-owned buffers with explicit lifetime release. The configured `--mtu` is used for reference calculations; production transports should use the actual path MTU. The transport explicitly sets and joins the selected multicast interface; `--interface` can override automatic selection on multi-homed hosts. Socket buffer sizes (`--socket-buffer`) are requested **after** `bind()` and the transport reports effective-versus-requested sizes at startup, since pre-bind requests are silently reset by the kernel on some platforms and undersized buffers are a primary packet-rate loss source. Per-session tracking structures (`seen` sequence sets, echo `original_send_times`, per-sender gap ranges) are bounded; a bounded structure reaching capacity is reported in the aggregate rather than silently degrading loss classification.

The CLI validates that DATA and ECHO messages satisfy the single-frame requirement. It uses the Carrot origin timestamp for each message, supplied by the application at queue time. If no timestamp is supplied, the core samples its clock at queue time. Application-provided timestamps, including hardware capture timestamps, are preserved across chunks and retries.

## 7. Metrics and output

Each server maintains independent metrics and sends its aggregate to the client. The client reports local send/receive totals and errors, retains one aggregate per responding server, and reports per-server RTT statistics in echo mode. Aggregate responses from different servers are keyed by their Carrot sender participant ID; a response from one server never overwrites another server's result.

| Metric | Definition |
| ------ | ---------- |
| `messages_received` | Valid DATA messages for the selected test ID |
| `bytes_received` | Sum of DATA `payload_length` values; excludes the application header |
| `goodput_mbps` | `bytes_received * 8 / elapsed_seconds / 1,000,000` |
| `lost_messages` | Expected messages minus unique received DATA messages, clamped to zero |
| `loss_ratio` | `lost_messages / expected_messages`, or zero when the denominator is zero. Periodic (in-flight) rows use the observed send high-water mark instead of the final expected count as both baseline and denominator (see the expected-count paragraph below), so a progress row never counts the not-yet-sent tail as loss |
| `duplicate_messages` | Valid DATA messages whose application sequence was already seen |
| `reordered_messages` | Nonduplicate DATA messages whose sequence is below the highest sequence already seen |
| `invalid_messages` | Messages with invalid profile magic, version, type, length, or totals |
| `other_test_messages` | Valid messages belonging to a different test ID |
| `orphan_messages` | DATA messages received before any message established the test ID |
| `pattern_errors` | Number of DATA payload bytes that do not match the required pattern |
| `core_errors` | Carrot core error events observed by the application |
| `retry_exhausted` | Frames dropped and reported after non-reliable retry exhaustion; benchmarking continues and reports the loss. Reliable mode does not exhaust and must report zero |
| `retry_evicted` | RX retry-cache entries evicted to bound retention; this is not a retry exhaustion or a positive-ACK loss measurement |
| `latency_samples` | Valid origin-to-RX-ingress latency samples |
| `latency_invalid` | Samples that cannot be computed because of clock mismatch or negative latency |
| `latency_min_us`, `latency_mean_us`, `latency_p95_us`, `latency_p99_us`, `latency_max_us` | Latency statistics in microseconds |
| `start_missing`, `stop_missing` | Whether START or STOP was not observed |
| `elapsed_seconds` | Time from the first valid DATA message to the last valid DATA message, or the test timeout |
| `clock_sync` | Whether latency samples are considered synchronized |

Expected message count comes from a positive START or STOP count when available. A zero count means unknown and uses sequence-based inference. Otherwise it is the sum of `highest_application_sequence + 1` over senders. While an explicit count is known but the transfer has not completed — no STOP received and fewer than the expected messages delivered — periodic reporting uses the sequence-based high-water baseline rather than the final count: unsent messages are not loss, and early progress rows must not decay from 100%. Completion (STOP received, full delivery, or the final report of a finished run) switches the baseline back to the explicit expected count, so a missing tail is reported as loss in the final aggregate. A read-mode client has no receive-side sequence baseline: it reports `loss_ratio_valid = false` with human output `n/a` and never a valid-looking zero. An echo-mode client uses its own sent-count baseline and surfaces that baseline alongside each server's aggregate; when the client baseline and the server aggregate diverge the client prints both counts rather than picking one. Duplicate and reorder tracking is per `(sender, application_sequence)`, so equal sequence numbers from different broadcast servers are not false duplicates. In broadcast mode, a server's aggregate includes its locally generated DATA and valid DATA received from other participants; the client includes all valid server DATA it receives. Loss is computed only from application sequence information; transport and Carrot sequence metrics remain available separately. The benchmark merges `CoreEvent::Gap` ranges per origin and removes ranges as core deliveries complete, including 16-bit wraparound. Core-gap tracking is enabled for broadcast and server-side DATA metrics; read clients and echo clients use sequence/STATS expectations so missing START/STOP/STATS control frames are not mislabeled as DATA loss. An explicit positive START/STOP expected count clamps the result.

The CLI also reports the core's `ObservabilityStats` snapshot after event drains and before final output: `observability_strategy`, `retry_enabled`, `reliable`, `retry_evicted`, `ack_received`, `loss_reports_received`, `retries_sent`, `backpressure_dropped`, `data_backpressure_dropped`, `sent_messages`, `loss_ratio_valid`, and `tx_unconfirmed`. ACK and loss-report counters are collected in every mode. TX and hybrid tracking retains unacknowledged counts even when retransmission is disabled; retained retransmission entries are required only when retry is enabled, and sequence-based ACK accounting covers fixed-array overflow without backpressure in observational mode. `tx_unconfirmed` is queued-minus-acknowledged frames plus backpressure drops for TX/hybrid, and is `null` for RX. Retry exhaustion is already included in queued-minus-acknowledged and is not double-counted. For a client with retry enabled, retry exhaustions also contribute to known `lost_messages`; data backpressure drops contribute whenever they occur. Reliable runs should have zero exhaustion and zero backpressure drops; any such result means the run did not satisfy the reliable preset's no-silent-loss contract. Outstanding unacknowledged frames remain separately identified as unconfirmed rather than being mislabeled as proven network loss. `loss_ratio_valid=false` and human `n/a` are used whenever no meaningful denominator exists. Non-reliable servers drain ACK traffic for up to 50 ms before printing their final observability snapshot so send-time transient retry-window values are not mistaken for final loss. Reliable servers instead poll/retry until `retry_len` reaches zero before final output; permanent loss can therefore extend teardown indefinitely.

Hybrid mode sends cumulative ACKs at `hybrid_ack_interval` for unfragmented frames and at the final chunk of fragmented messages. STOP and STATS trigger a final hybrid ACK flush for any remaining partial interval, so teardown does not leave unacknowledged frames behind solely because the interval did not elapse.

One-way latency is `rx_ingress_timestamp_ns - origin_timestamp_ns` for each completed message. It is recorded only when clocks are synchronized and the result is nonnegative. One-way latency requires synchronized clocks or a known offset and uncertainty bound; loose or unknown synchronization does not justify an accurate one-way latency claim. A same-clock round-trip measurement or an explicit uncertainty range may be used instead. Percentiles use the nearest-rank method over the collected samples. If no valid samples exist, latency fields are `null` in JSON and `n/a` in human output.

Human output uses compact tables on both sides. The server prints its header once per test, one row per statistics interval during the active test, and an aggregate row at completion. The client table includes local messages sent/received, bytes sent/received, goodput, elapsed time, and retry-exhaustion count. Each responding server also has an aggregate table containing messages, bytes, average goodput, loss, and five latency values. Echo mode additionally prints RTT statistics separately for each connected server. JSON output remains detailed and contains one object per interval and a final client object with local totals plus `servers` (each with `server_id` and `aggregate`) and, in echo mode, `rtt` entries. Unknown latency values are JSON `null` and human `n/a`.

The reference CLI prints latency statistics in RX, TX, and hybrid modes using RX ingress observations. ACK-based recovery does not replace local RX measurements. If clocks are not synchronized, sequence and loss statistics are still printed and one-way latency is reported unavailable.

## 8. Transport abstraction

The benchmark depends on the `BenchTransport` trait in `carrot-bench/src/transport.rs`, not directly on UDP sockets. The core also exposes a raw datagram `Transport` trait. The benchmark trait provides:

- Maximum supported Carrot frame payload size.
- Raw datagram receive into a caller-provided buffer with RX ingress timestamp and optional source identity/loopback metadata.
- Carrot datagram decoding into borrowed frames, including batch handling.
- Sending encoded frames or batches.
- Read-timeout and nonblocking-receive configuration.

UDP multicast is the V1 implementation. CAN-FD is reserved for a future implementation and must not require changes to benchmark operation, START setup, metrics, or aggregate-stat handling.

## 9. Conformance requirements

A compatible implementation must:

1. Encode and decode the exact 36-byte application header and 72-byte START setup payload in big endian.
2. Encode and decode the 76-byte AggregateStats payload and preserve all units and sentinel values.
3. Enforce profile version, message type, lengths, test ID, operation, QoS values, and single-frame limits.
4. Preserve Carrot origin timestamps across retries and reassembly.
5. Compute loss, duplication, reordering, goodput, one-way latency, and per-server echo RTT using the definitions above.
6. Support one client and multiple servers with unique participant IDs, including optional ID negotiation.
7. Print RX-side latency statistics in every observability mode and per-server RTT statistics in echo mode.
8. Handle missing START/STOP, invalid messages, duplicate messages, retry exhaustion, and unlimited duration without delivering partial messages as complete.
9. Pass CLI integration tests with one client and two servers, including a three-node run.
10. Join the configured multicast group on the selected interface and verify IGMP group membership when running on multi-homed hosts.
11. Poll for ACK/loss datagrams while sending and apply bounded backpressure for non-reliable retry instead of failing immediately when the retry window or queue is full. In reliable TX/hybrid mode, wait/poll until ACK releases space rather than dropping; reject reliable RX as a configuration error.
12. Reset core protocol state between benchmark tests so a new client starts with fresh sequence and reassembly state.
13. Convert megabit rate limits using application payload size and report non-reliable retry exhaustion without aborting the benchmark; reliable mode must not exhaust or drop on backpressure.
14. Expose transport, test, QoS, resource, and output argument groups clearly in `--help`.
15. Encode profile version 2 with independent retry and reliable START flags; reject `reliable=true` with RX and ensure reliable runs report zero retry exhaustion and backpressure drops.
16. Apply the START setup's clock-sync and latency-metrics bits to server behavior and reporting (START is authoritative over server CLI defaults for the test).
17. Report invalid loss ratios as `n/a`/`loss_ratio_valid=false` — a read-mode client never displays a zero loss ratio as a valid result — and surface the echo client's own sent baseline against server aggregates on divergence.
18. Treat a first-datagram decode failure at test start as an explicit configuration error with immediate exit and a `BATCH_MODE` mismatch hint, not a mid-stream fatal.
