# Findings — specification review, adversarial code review, and network benchmarks

> **Status (2026-02-07):** every finding in this document has an agreed resolution
> recorded in [`SPEC_REVIEW.md`](SPEC_REVIEW.md) §0 (R1–R10 + R6 addendum); see the
> coverage matrix in `SPEC_REVIEW.md` §6. Implementation follows the execution plan in
> `SPEC_REVIEW.md` §7 and is gated on P modeling; this document remains the record of
> observed behavior and must not be edited to match future behavior.

Date: 2026-02-07. Reviewed against `specifications/carrot_core.md` (v0.3.0 draft),
`specifications/udp_multicast_transport.md` (v0.1.0), and `specifications/performance_benchmark_tool.md` (v2.0).
Code reviewed: `carrot-core`, `carrot-udp`, `carrot-bench`, `carrot-conformance` (all ~8.3k LOC).
All unit/integration tests pass; `cargo clippy --workspace --all-targets` is clean.

Every core finding below marked **[verified]** was reproduced with a minimal program driving the
public `carrot-core` API, or reproduced live on the network.

## Part 1 — Adversarial code review findings

### F1. One CRC-corrupted embedded frame aborts the entire UDP batch — spec violation [verified]

- `carrot-core/src/codec.rs:408` (`decode_datagram_into`) propagates `decode_frame` errors,
  including `ChecksumMismatch`, for any entry.
- UDP transport spec §4.2.2: "An embedded frame with invalid core semantics is handled by the
  core's normal error path; it **MUST NOT** prevent the transport from parsing subsequent entries
  in an otherwise valid batch envelope."
- Reproduced: a 3-frame batch with one corrupted payload byte rejects all 3 frames.
- Impact: up to ~11 frames' loss amplification per single-bit error, above and beyond datagram
  loss; receivers NACK frames that actually arrived intact.

### F2. Gap/NACK emitted immediately on any out-of-order arrival, and repeated per frame — spec deviation [verified]

- `carrot-core/src/core.rs:668-670`: a frame received ahead of `expected` but **within** the
  reorder window is buffered *and* `report_gap()` is invoked immediately.
- Core spec §7.1: "A gap is reported when the reorder window is exceeded or when
  `REORDER_TIMEOUT` expires without the missing frames arriving."
- Every subsequent ahead-of-order frame reports the same gap again (`core.rs:676` path for each
  new arrival), so N traffic reordering produces O(N) duplicate NACKs and duplicate `Gap` events.
- Reproduced: one reorder → 1 NACK; next in-order-advancing frame → another NACK for the same range.
- Impact: NACK storms on benign reordering; contradicts the design goal that declared gaps —
  not mere reordering — drive loss reporting. Under multicast loss (see Part 2), this multiplies
  control traffic on exactly the congested path.

### F3. Discovery: `ID_REQUEST` handling is inverted relative to spec §9.4 [verified]

`carrot-core/src/core.rs:1123-1150` (`accept_discovery`):

1. Any `ID_REQUEST` whose announced ID is **different** from our own triggers an
   `ID_ESTABLISHED` response from every node, including nodes still inside their own candidate
   window. The response path sets `discovery_established = true`, ending that node's collision
   window early without waiting for its full `DISCOVERY_WINDOW_US` (spec §9.4 steps 2–4).
2. A `ID_REQUEST` announcing **our own** established ID answers with `ID_CONFLICT` instead of
   the spec's required `ID_ESTABLISHED` response (spec §9.4 step 5).
3. Reproduced both: candidate responds `ESTABLISHED` to an unrelated request; established node
   replies `CONFLICT` to a request for its own ID.
- Impact: an announcement storm on every join (all peers answer all requests), premature
  establishment defeating collision detection on simultaneous startup, and wrong conflict
  signaling. The bench's `negotiate_id` happens to rely on behavior (1) to enumerate peers,
  which masks the deviation in Rust tests but is not what the spec or other implementations
  will do.

### F4. Same-participant-ID data frames are silently dropped — ID conflicts hidden [verified]

- `carrot-core/src/core.rs:630`: `receive_frame` returns `Ok` for any data frame whose
  `sender == participant_id`.
- UDP transport spec §5: the transport "MUST NOT discard a frame solely because its participant
  ID equals the local ID, since that could hide an ID conflict." Core spec §9.3.4/§9.4.6: same-ID
  traffic from another node MUST raise `ID_CONFLICT` and the conflict callback.
- Reproduced: injecting a data frame with the local ID produces zero events.
- Impact: the central safety mechanism for duplicate IDs (static misconfiguration or dynamic
  collision after establishment) does not fire for data traffic at all.

### F5. `TIME_ANNOUNCE` silently flips `clock_sync` and overwrites the local clock [verified]

- `carrot-core/src/core.rs:1147-1150`: any received `TIME_ANNOUNCE` discovery frame sets
  `config.clock_sync = true` and `now_ns = rx_ns`, with no validation of the sender, the
  announced timestamp, or the resulting offset.
- Core spec §4.2/§8: the core does not synchronize clocks; an unvalidated clock relationship
  MUST be marked `TIME_MISALIGN` and MUST NOT be reported as a valid latency sample.
- Impact: one unauthenticated multicast frame makes the node report fabricated one-way latency
  values (and applies `DROP`/`LATEST` stale policies against fabricated latencies). This is both
  a correctness bug and a trivial denial/data-corruption vector on shared multicast.

### F6. NACK-driven retry bypasses the `RETRY_PERIOD` minimum spacing [verified]

- `carrot-core/src/core.rs:519`: `due = entry.requested || (...)` — a NACK marks entries
  requested and the next `retry_due()` retransmits regardless of elapsed time since the last
  send.
- Core spec §4.1 defines `RETRY_PERIOD` as the *minimum time between retries* of an
  unacknowledged frame.
- Reproduced: NACK at t=1 µs with a 10 ms period retransmits immediately.
- Impact: a peer (or a burst generating repeated loss reports) can drive unbounded
  retransmission rate, defeating congestion-safety intent of the retry period.

### F7. Duplicate-ACK release fails for duplicates older than the small delivered-history FIFO [verified]

- Duplicate detection uses a FIFO of the last `MAX_DELIVERED` sequence numbers (128 in bench,
  smaller in embedded configs). A duplicate of an evicted sequence falls to the
  "older than window" branch: counted as `CoreEvent::Error` reason 2 and **no ACK is sent**
  (`carrot-core/src/core.rs:584-600`, `receive_data` else-branch).
- Core spec §7.4: TX/hybrid send a frame ACK for duplicates "to help a reliable sender release
  its buffer when the original ACK was lost."
- Reproduced: deliver 40 frames, then retransmit sequence 0 with `MAX_DELIVERED=16`: no ACK,
  one error event.
- Impact: in reliable mode a sender can retry a received frame forever when its history window
  is smaller than the sender's outstanding window plus reordering; observed as `reason 2` error
  spam during benchmark runs (T7).

### F8. Retry clock starts at queue time, before first transmission [verified]

- `carrot-core/src/core.rs:470`: retry entries are created at queue time with
  `last_sent_ns = now`. If `flush()` has not run (the queued-send API explicitly allows
  arbitrary queue-then-flush delays, e.g. the spec's "queue 15 messages, flush on the 15th"),
  `retry_due` retransmits a frame that was never sent.
- Reproduced: queue without flush, call `retry_due` later: one `TX_RETRY`-flagged `Send` event
  fires while the original frame is still in the queue; the eventual flush emits the original
  as well — a duplicate on the wire and a phantom retry counted in `retries_sent`.

### F9. Frames beyond the reorder window that are fragments are dropped repeatedly without progress

- `carrot-core/src/core.rs:673-688`: the "advance past the permanently missing range" path only
  applies when `chunk == 0`. An out-of-window fragment (`chunk != 0`) is rejected with a repeated
  gap report + error and `expected` never advances, so every later chunk of the same message
  repeats the report. Recovery then depends entirely on the application calling
  `reorder_timeout()`, which the core spec allows but does not enforce; there is no internal
  timeout driving it. Not exercised by the benchmark because profile v2 forbids fragmented DATA.

### F10. Smaller issues

- **Event-queue overflow mid-accept:** several accept paths call `mark_delivered` and emit the
  ACK before the `Delivered` event; an `EventQueueFull` in between leaves the frame marked
  delivered but never delivered to the application (acknowledged loss). Callers treat it as a
  fatal error in the bench.
- **Cumulative ACK accounting with nonzero `initial_sequence`:** first cumulative ACK counts
  `ack.sequence + 1` frames acknowledged (`accept_ack`), inflating `frames_acked` when the
  sender started above 0.
- **`negotiate_id` entropy:** candidate IDs derive from low nanoseconds bits XOR a per-attempt
  constant (`main.rs`, `negotiate_id`); correlated across simultaneous startups. Conflict
  detection saves it, but the spec's "random 14-bit" intent deserves a real PRNG.
- **Unbounded app-level sets in bench:** `Metrics::seen` and `original_send_times` grow for the
  whole session (≈64+ bytes/message); multi-hour runs at 900k pps will consume gigabytes.
- **`unsafe &'static mut` pool aliasing in `PayloadPool::alloc`:** sound only by caller
  discipline (documented), but the type system permits use-after-release; Miri-grade checking
  is not part of CI.
- **Kernel socket buffers requested before `bind()` and never verified:** effective `SO_RCVBUF`
  may be capped by `rmem_max`; no diagnostic (relevant to the pps-loss results in Part 2).

### F11. Benchmark-server metrics ignore the START `clock_sync` flag

- The server's latency sampling uses `Metrics::new(clock_sync)` from its *own* CLI flags; the
  `clock_sync`/`latency_metrics` bits of the client's START setup are applied to the core config
  but not to `Metrics`. Result: with `--clock-sync` passed only to the client (the documented
  normal usage — QoS settings travel in START), the server prints `n/a` latency even when
  latency samples are valid. Verified in T12 vs T12b (Part 2).

## Part 2 — Network benchmark results

Environment: laptop (Debian, WiFi 802.11) as client in one set; `ai` (192.168.1.127, wired
1G) and `zen` (192.168.1.2, wired 1G, multi-homed with Docker bridges) on the same switch.
`kube` was unreachable during the session (no route to host), so three-node and wired-server/
WiFi-client cases were run with the laptop substituted as the WiFi node. Both wired hosts are
NTP-synchronized. Group `239.255.0.42:45678`, MTU 1500, defaults unless listed.
Release build, commit at time of writing.

### Results

| # | Path | Mode/args (per run) | Offered | Received | Loss | Notes |
|---|------|--------------------|---------|----------|------|-------|
| T1 | ai→zen wired | read, rx, batch, 1024 B | 890 Mbps | 842 Mbps | 4.7% | link-saturated |
| T2 | ai→zen wired | read, rx, no-batch, 1024 B | 897 Mbps | 849 Mbps | 4.7% | batching ≈ neutral at 1024 B |
| T3 | ai→zen wired | read, rx, batch, 64 B unthrottled | 468 Mbps (914k msg/s) | 342 Mbps | **25.3%** | pps-limited, not bandwidth-limited |
| T4 | ai→zen wired | read, hybrid, 1024 B | 886 Mbps | 867 Mbps | 1.5% | |
| T5 | ai→zen wired | read, tx+retry, 1024 B saturated | window-8 paced | 58 Mbps | 0% | see F12 startup exhaustion |
| T6 | ai→zen wired | reliable hybrid, 200 Mbps limit, default win 8 | 59 Mbps | 59 Mbps | **0%**, 0 exhausted | contract held; target not reached (window-bound) |
| T7 | ai→zen wired | echo, tx+retry, 256 B | 746 Mbps | 274 Mbps echo | server lost 67.6% | RTT min 663 µs / mean 38 ms / p99 55 ms |
| T8 | zen→all broadcast | broadcast, rx, 512 B | 583 Mbps | 580 Mbps | 0.63% | works |
| T9 | ai→zen wired | read, 64 B, 200 Mbps limit | 200 Mbps | 195 Mbps | 2.4% | 390k pps receive limit visible |
| T10 | ai→zen wired | tx+retry, 64 B, 200 Mbps limit | 200 Mbps | **3.8 Mbps** | 0% | window-8 + ACK pacing + 1 ms poll sleeps |
| T11 | ai→zen wired | reliable hybrid, win 256, ACK int 64, 200 Mbps | 200 Mbps | 200 Mbps | **0%**, 0 exhausted | reliable path works when sized |
| T12 | ai→zen wired | read 256 B 50 Mbps, client-only `--clock-sync` | 50 Mbps | 50 Mbps | 0% | latency printed `n/a` → F11 |
| T12b | ai→zen wired | same, `--clock-sync` on both | 50 Mbps | 50 Mbps | 0% | latency 16.2/17.1/17.6/17.7/21 ms ≈ pure NTP skew |
| T14 | ai↔zen wired | dynamic ID negotiation, read 100 Mbps | 100 Mbps | 100 Mbps | 0% | negotiation worked end to end |
| W1 | laptop WiFi→ai | read, rx, 1024 B, 20 Mbps | 20 Mbps | 20 Mbps | 0% | |
| W2 | laptop WiFi→ai | read, rx, 1024 B, 60 Mbps | 60 Mbps | 60 Mbps | 0% | this WiFi path handled 60 Mbps multicast |
| W3 | laptop WiFi→ai | tx+retry, win 64, 60 Mbps | 60 Mbps target | **1.5 Mbps** | client exhausted 11,881 frames | server actually received 94% of client messages |
| W4 | laptop WiFi→ai | hybrid+retry, win 64, ACK int 32, 60 Mbps | 60 Mbps target | 13.4 Mbps | 49% exhausted client-side | server again received all frames |
| B1 | laptop loopback | read, batch, size 1412 B (max allowed) | — | — | — | client aborted `Codec(MtuExceeded)`; server 100% loss → **F13** |

Do the numbers make sense? Mostly yes:

- T1/T2: 842–890 Mbps app goodput at 1024 B implies ~950–990 Mbps wire rate with Carrot + UDP/IP
  + Ethernet framing — right at the 1 GbE ceiling; 4–5% receiver-overrun loss at saturation is
  expected. Batching is neutral at this size because the bottleneck is total bytes, not pps.
- T3/T9: loss tracks packets-per-second (25% at 914k pps, 2.4% at 390k pps) while wire rate is
  well below 1G — consistent with single-threaded receiver/CPU limits, not the link. Consistent
  direction across sizes.
- T5/T10: TX-retry throughput collapses to `retry_window / ACK round trip` with the 1 ms poll
  cadence; 3.8 Mbps at window 8 is arithmetically consistent (≈8 frames per ms sleep).
- Reliable runs (T6/T11): zero exhaustion and zero backpressure drops as the preset contract
  requires; T11 shows the contract holds at full 200 Mbps with window 256, T6 shows the default
  window caps throughput well below the requested rate. Consistent with the window-8 design.
- T12b: a flat ~17 ms "latency" distribution (min 16.2, max 21 ms) is clock skew, not network
  latency (echo RTT min on the same path was 663 µs). Correctly labeled only because clocks
  were asserted synchronized — matches the spec's warning that one-way latency is only as good
  as the sync.
- Echo/broadcast results are internally consistent (client, server, and RTT tables agree).

The anomalies below do **not** make sense as intended protocol behavior.

### F12. Startup retry exhaustion in TX-retry mode on a clean wired link (reproducible)

Every `--mode tx --retry` wired run (T5, T7, T10) exhausts exactly the first 8 DATA sequences
(client Carrot sequences 3–10 — one full default retry window) at test start:
`retry exhausted for sender 1 sequence 3..10`. Evidence from the T10 run:

- server received **every** message (aggregate loss 0%),
- client received 36,822 ACKs but 0 loss reports,
- exhaustion fired after 4 send attempts each, with `retries_sent` consistent with 4 sends.

So the data path works, the receiver never considered the frames missing (no NACK), yet the
receiver's ACKs for the first window never released the sender's retry entries. Consistent with
a startup race around the receiver's RX→TX strategy switch on START processing (frames accepted
under the pre-START RX configuration are never ACKed, and the receiver's gap state has already
been satisfied by the time TX mode activates, so no NACK follows). Needs a P scenario; per
AGENTS.md this finding should drive a more comprehensive simulation.

### F13. Batched transport accepts frame sizes that can never be sent (MTU off by batch overhead)

Core/transport spec §6: with batching the transport must report a conservative
`max_carrot_frame_size = max_udp_payload - 8 - 2`. Instead `carrot-bench`/`carrot-udp` use the
raw `max_udp_payload` (1472) for both the core's `max_frame_size` and the CLI single-frame
admission check. Verified: `--message-size 1412` (exactly 24+36+1412 = 1472) passes validation,
then the first batched flush fails with `Codec(MtuExceeded)` and the client run aborts; the
server reports the test 100% lost. With batching the effective max application message is
1402 B, but the CLI admits 1412 B. A crash at the largest "valid" message is a hard edge bug,
and it happens mid-test rather than at configuration time.

### F14. ACK storm on WiFi: TX/hybrid retry can perform far worse than no retry

W2 vs W3/W4: plain RX mode delivers 60 Mbps over the WiFi path with **zero** loss, while adding
TX or hybrid retry *reduces* good delivery by 45–99% and exhausts up to 49% of frames — even
though the server received essentially all data and answered each frame/duplicate with an ACK.
Per-frame and duplicate ACKs are multicast at the basic rate on the shared half-duplex medium
and collide with the sender's own traffic; the resulting ACK loss drives needless
retransmissions (37k retries for 13k messages) that further amplify the storm. The protocol has
no ACK-batching (hybrid interval helps but at interval 32 still collapsed here), no ACK
suppression for frames already NACK-covered, and F6 (no minimum retry spacing under NACK-driven
paths) removes the last pacing brake. Behaviorally consistent, operationally harmful: the
observability/retry design converts a lossless path into a lossy one on WiFi.

### F15. Loss reporting gaps in client output (usability)

- Read-mode client prints `Lost: 0 Loss: 0.00%` (loss-ratio *valid*) while the server is losing
  4.7% (T1). This is per the current spec (no receive baseline), but a valid-looking 0% on the
  initiating side of a lossy run is misleading; the server aggregate is the only truth.
- Echo-mode client loss uses the server's STATS total as baseline, so when the *server* loses
  67.6% of the client's sends (T7), the client still reports 0.54% loss. Both numbers are
  technically per spec, but the client headline can be off by two orders of magnitude from
  reality.
- When the STATS exchange itself is lost (W4 first attempt), `--json` output silently omits
  `servers`, and naive automation loses the loss story entirely (client still prints its local
  numbers).

## Part 3 — Test/verification gaps

1. No conformance or P baseline covers discovery flows (F3, F4, F5 live precisely there).
   `models/traces` contains only codec, fanout3, malformed, retry.
2. No integration coverage of fragmented DATA (profile v2 forbids it), so F9 and
   reassembly-timeout behavior are exercised only by unit tests.
3. No stale-policy (`DROP`/`ALL`/`LATEST`) integration scenario.
4. The immediate NACK-on-reorder deviation (F2) is baked into the Rust test expectations
   (`large_gap_reports_fit_bench_event_queue` counts NACKs emitted at first out-of-order frame),
   so the P baseline and Rust agree with each other but not with the spec text.
5. Batch/MTU boundary sizes (F13) are untested at the maximum admitted message size.
6. No test for startup behavior of TX/hybrid retry (F12) — a two-node P scenario with an
   initially RX-configured receiver would have caught it.

## Recommended priorities

1. Fix F13 (admission check vs batch overhead) and F1 (per-entry batch isolation) — hard wire
   contract violations.
2. Resolve F12 (startup ACK race) with a new P scenario per AGENTS.md before further tuning.
3. Fix F3/F4/F5 (discovery semantics, same-ID data conflict, TIME_ANNOUNCE authority) and add
   discovery P scenarios; then reconcile F2 and F6 by choosing spec-text or implementation and
   updating the other side plus the P baselines.
4. Add ACK-interval/ACK-batching guidance or support for lossy wireless (F14), and fix F11 so
   latency stats follow START setup.
5. Address F7 (duplicate-ACK release beyond history FIFO) and F8 (retry clock from first send)
   in the core spec and implementation.
