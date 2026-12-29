# carrot-sync throughput progress

Goal: close to scp. Baselines (20 MB, this testbed):
wired zen->ai TCP = 935 Mbps; WiFi ai->kube TCP = 125 Mbps.

## Results (20 MB, final verdict line = honest goodput)

| Config | Wired uncapped | WiFi |
| --- | --- | --- |
| reliable + TX, per-frame ACKs, window 1024 (first cut) | congestion collapse: 1.6 Mbps / 97 s, 88k retries | needed manual `--rate 20` -> 19.7 Mbps |
| + O(n^2) release fix, AIMD pacer gating all data, window 512, retry period 25 ms | 16-34 Mbps, always completes | 46 Mbps uncapped |
| **hybrid interval 10 + A/B depth 20 (2x interval)** | **162 Mbps, 0 retries, 3/3 stable runs** | ~1 Mbps stall-bound (see below) |

## What worked (design)

- **HYBRID observability is the bulk-transfer mode** (spec 7.3/10). Per-frame
  TX ACKs are the cost center; cumulative ACK interval 10 cut ACK frames ~10x.
- **A/B window = 2 x ack_interval** (user design): sender fills one batch
  beyond the last ACKed batch and no further. In-flight <= ~28 KB, so kernel
  and hardware buffers cannot be flooded; backpressure is structural, ACKs
  clock the stream. Wired steady state: zero retries, exactly as predicted.
- `REQUEST_ACK` on FT_START/FT_END/replies (core working-tree change,
  uncommitted): prompt handshake/release without breaking interval batching.

## Root causes found and fixed (app)

1. Slot release O(slots x in-flight) per pump -> snapshot + binary search
   (core query API only). Loopback suite 17.8 s -> 4.3 s.
2. `pending_end`/`end_deadline` declared inside the receiver loop: post-END
   straggler wait silently disabled. Moved out.
3. Retry storm bypassed the rate limiter (limiter only paced new chunks).
   Fixed by gating ALL data frames; with the 2x-interval window the limiter
   is now off by default (window is the limiter).
4. Hybrid reply deadlock: sender exits on FT_OK before releasing it; hybrid
   replies now use a bounded grace window instead of ACK-wait.
5. **Hybrid watermark releases undeclared holes**: after a declare-and-advance
   (REORDER_TIMEOUT), cumulative ACK at `expected-1` frees sender entries for
   frames never delivered -> permanent hole -> file digest mismatch. Working-
   tree fix: watermark capped at oldest unresolved hole (`ack_floor`).
   Spec proposal: reliable preset must never abandon via timeout (proposal
   Change 3).
6. Test-harness self-harm: `pkill -f carrot-sync` matched the
   `cargo test -p carrot-sync` command line and SIGTERM-killed the whole run
   chain (exit 143), and stale `--wait-secs 90` receivers stole delivery via
   SO_REUSEADDR. Use `pkill -x` + per-run port verification.

## Remaining gap and next step

WiFi: every loss freezes the A/B window until the 25 ms retry tick (and the
declare timeout is the abandonment path), giving ~1 Mbps vs TCP 125. The core
has **no report-on-detection**: gaps are only reported at declare time
(timeout/overflow). TCP's receiver duplicate-ACKs on first out-of-order sight,
recovering in ~1 RTT. Spec proposal drafted, pending human review:
`specifications/proposals/immediate-nack-and-request-ack.md`
(immediate NACK in all modes + REQUEST_ACK flag + reliable watermark safety).
P model updates are obligated before the Rust core change is committed.

Rust working tree (uncommitted, core): data flag bit 4 (`REQUEST_ACK`,
reserved mask 0xE0), `queue_message_requesting_ack`, `ack_floor` watermark
cap, unit tests green. carrot-sync (committed): hybrid defaults
(`--strategy hybrid`, `--ack-interval 10`, auto window 2x, `--retry-period-us`
25 ms, pacer off unless `--rate` given), request-ack on START/END/replies.

## Spec 2026-07 round: fast recovery + flow control (branch carrot_sync)

Implemented through the approved proposal (specifications/proposals/),
P model first (80/80 PEx, 0 bugs), then Rust, then live network:

| Path (20 MB) | Before | After |
| --- | --- | --- |
| Wired zen->ai unicast | 162 Mbps, 0 retries | 157 Mbps, 0 retries, digest ok |
| Wired zen->ai multicast | (n/a at these settings) | 83 Mbps, 1 retry, digest ok |
| WiFi ai->kube | ~1 Mbps (loss stalls) | **50.6 Mbps, 4 retries, 3.2 s**, digest ok |
| WiFi kube->ai | 14.8 Mbps (4303 retries) | **54 Mbps, 0 retries**, digest ok |

Mechanism: report-on-detection (immediate NACK on forward jump, every
strategy) triggers the existing one-fast-retransmit exemption; TCP-style
dup-ACK recovery in ~1 RTT replaced the timeout ladder. WiFi result is
~40% of this laptop's WiFi TCP baseline with zero retries and no pacer.

Flow control (FLOW_CONTROL_PRESENT headroom advertisement + reliable
sender clamp) is implemented in codec/core with P-verified monitors
(FlowClampHonored, FlowClampBlocksProgress, FlowNoQueueReject);
carrot-sync does not enable advertising yet (config
`flow_control_advertise`, default off — window=2x-interval already
provides structural backpressure at these depths).

Multicast profile note: both ends must use the SAME --port (single
shared channel); different ports silently dead-air (sender retransmits,
zero feedback) — worth a CLI guard later.

## Throughput investigation: what actually gates carrot-sync (session 3)

Raw carrot-bench baselines (zen<->ai wired, 5s streams, 0 loss):
| config | Mbps |
| --- | --- |
| RX-only unicast msg1024 zen->ai | 559 |
| RX-only unicast msg1400 zen->ai | 688-715 |
| RX-only unicast msg1400 ai->zen | **910** |
| RX-only msg1024 ai->zen | 870 |
| reliable hybrid msg1400 win64 zen->ai | 325 |
| reliable hybrid win256 zen->ai | 336 |

The remembered "899 Mbps with core" = the ai->zen DIRECTION: zen's RX path
sustains ~900, ai's RX path caps ~715 (host/NIC asymmetry, not protocol).

carrot-sync tuning journey (20 MB zen->ai, digest verified every run):
1. pacer slow-start vs flat 950 -- NO effect (pacer was never binding).
2. retry window 20->256, ack interval 2->64 -- NO effect.
3. loop tick 100us -> 10us: 159 -> 179. Busy-poll: -> 190.
4. single-gate fix: admission paced originals were ALSO paced in the
   drain path (every frame advanced the pacer twice). Retransmissions
   now paced on egress only.
5. ROOT: `SyncCore = Core<MAX_FRAMES=4096,...>` while the working set is
   window<=40. core scans the full MAX_FRAMES retry ring in poll(), ack
   release, flush, and pending paths: 4096-slot scans ~20k/s for a 20
   window. Bench uses MAX_FRAMES=64 -> 4x less per-frame bookkeeping,
   matching its 242-335 vs sync's 190. MAX_FRAMES 4096->256
   (CORE_MAX_WINDOW 128): -> 210-220.

Landed defaults: busy-poll (yield_now) while streaming/receiving, 100us
sleep only in idle phases; single pacer gate; MAX_FRAMES=256; pacer
ramp env knobs (CARROT_PACE_ADJUST_MS/START/CEIL/SLOW/FAST) for
experiments; CARROT_LOOP_SLEEP_US explicit tick override.

Final: wired 210-220 Mbps (was 157), WiFi 55/58 Mbps both directions
(was 50/stall-era), 0-25 retries, all digests ok.

Remaining gap to scp (~700-900 wired): per-frame cost is now ~35us
(frame = 1448B). To approach raw RX rate: fewer bigger frames --
jumbo MTU (needs root on ai/zen; bench proved 910 at MTU1500 is
reachable by RX-only) or multi-frame batch datagrams at larger
MAX_FRAME_DATA. Window tuning is NOT the lever; the app/core must
process frames faster per release round.

## Sleep/wait audit (session 4) — "sleeps only for feedback-based pacing"

Inventory of every sleep in the workspace, classified, and the fixes:

carrot-sync (all hot-path sleeps removed):
| site | was | now |
| --- | --- | --- |
| deliver_reply grace pump | sleep 2 ms/pass | yield spin to deadline |
| deliver_reply drain | sleep 200 us/pass | yield spin to deadline |
| send_control WouldBlock | sleep (200+attempt) us x500 | yield spin to 5 ms, then drop (control is regenerable) |
| flush WouldBlock | sleep 200 us/spin | yield spin to 10 s absolute deadline |
| sender loop tail | sleep unless Streaming | yield while streaming OR any frame in flight (retry/queued/pool); sleep 100 us only fully idle |
| receiver loop tail | (session 3) | busy while transfer hot; idle sleep kept |
| hybrid ACK flush gate | 2 ms aggregation window | kept — ACK aggregation, not a thread sleep |

carrot-bench (data-path waits -> yields):
| site | was | now |
| --- | --- | --- |
| RetryWindowFull wait x2 | sleep 1 ms when no progress | yield spin |
| payload-pool exhaustion | sleep 1 ms | yield spin |
| flush WouldBlock | sleep 1 ms | yield spin |
| reliable teardown drains x2 | sleep 1 ms | yield spin |
| stats-collection ack wait | sleep 1 ms | yield spin |
Kept (legit): --rate target pacing, START/STOP/STATS retransmit spacing,
broadcast schedule, ID negotiation retry spacing, inter-test discard
poll, idle receive wait.

carrot-core: no sleeps (no_std). carrot-udp: no sleeps; 100 ms recv
timeout is the blocking-mode default only (sync uses non-blocking).

Results (20 MB, digests ok):
- bench reliable-hybrid: 325-335 -> 358-360 Mbps (1ms window-pacing
  sleep was the sender's release cadence there).
- sync wired: 220 (unchanged — sync's sleeps were not firing wired;
  the spin loops were already hot).
- sync WiFi: ai->kube 58.1, kube->ai 63.1 Mbps (up from 55.4/58.0).

Deeper finding (corrects session 3!): the xfer script had dropped all
receiver CLI args, so earlier "window/interval don't matter" runs all
tested receiver interval=10/window=20. Re-run with args applied:
- ACK frequency is essentially free: interval 1 = 14077 ACKs at the
  SAME 219.7 Mbps as interval 10 (TCP-like dense ACK confirmed fine).
- interval 30/64 on both ends HURTS (95 Mbps): with release
  granularity larger than the loop round, transfers chunk on the
  2 ms flush cadence instead of the interval path.
- MAX_FRAMES 256 -> 64: still 221; scan cost is dead.
Remaining gap to TCP is now the 52-65 us ACK round itself while both
processes spin at 100% CPU: burst-then-wait wire pattern lets NIC
interrupt coalescing/NAPI-idle batching insert ~50 us per round.
TCP avoids this by keeping the NIC continuously busy (TSO/GRO and a
cwnd in the hundreds). Next levers: sendmmsg/GRO-style multi-frame
datagrams (batch_enabled exists — batch small frames per datagram),
larger in-flight so the wire never quiets between bursts, and
ethtool/coalescing inspection (needs ethtool install or root).

## Session 5 (instrumented deep dive, wired zen→ai, 20 MB)

Best wired sync now ~505–517 Mbps (session start 220); bench reliable 360; TCP 935.

### Measurements (CARROT_PROF phase timers + histograms)
- Sender loop: ~55% idle; admits ~1.6/pass; sendto 3.3 µs/frame; break counters:
  window-full 4298, pacer 558 → admission is window/ACK-clock limited, NOT pacer.
- Receiver loop: ~46% idle; receive_frame ~3 µs/frame; NOT CPU bound.
- NIC tx_bytes during transfer = 21.4 MB for 20 MB file → zero duplication; wire idle ~40%.
- ACK arrival gaps at sender: 1272/1456 gaps in 100–200 µs (median ~140 µs).
- Data arrival gaps at receiver: bimodal 8–16 µs and 16–32 µs — bursty.
- SO_BUSY_POLL (100/200 µs): no effect (packets arrive in socket queue; gap is upstream).
- tx-udp-segmentation: off [fixed] on zen NIC — no HW USO.
- Ethernet pause frames: zero counters both ends.
- softnet time_squeeze: no growth on flow cores.

### Leading theory (unproven — requires root to test)
Adaptive RX interrupt coalescing on both NICs inserts ~100–140 µs per burst.
Carrot's ACK-closed flow control makes that coalescing delay the round-trip clock
(window×ACK releases can never beat the moderation timer). TCP hides it with
pipeline depth + continuous wire busy → moderation collapses to minimum.
TODO next session (needs root on ai and zen):
  ethtool -C <if> adaptive-rx off rx-usecs 1   → if sync jumps to ~800+, theory confirmed.
If confirmed, mitigation directions: bigger windows + denser ACKs (pipeline past the
quantum), or documented transport guidance (disable adaptive moderation for Carrot hosts).

### Code changes this session (committed aa0d823)
- prof module (phase timers, env-gated), ackgap/dataarrival histograms.
- SO_BUSY_POLL option (CARROT_BUSY_POLL_US) in carrot-udp + sync.
- Pacer token-bucket catch-up (bank ≤64 slots; removes 1-frame-per-loop serialization).
- CORE_MAX_WINDOW 120, core generic 256.

### Cleanup before PR
- REMOVE: prof module, histograms, prof_break counters, pacer dump, CARROT_DRAIN_END/TRACE leftovers.
- KEEP: busy-poll option (harmless, useful), token-bucket pacer, window caps.

## Session 5 final status (all digest-verified, 20 MB zen↔ai / ai↔kube)

| path | session start | session end | TCP ref |
|---|---|---|---|
| wired sync, optimal (950 pacer, win120, ack10) | 220 Mbps | **513 Mbps** | 936 |
| wired sync, pure defaults | 221 | **429** (was ramp-limited; start 300/×2 per 50 ms) | 936 |
| WiFi sync | 58–63 | 54–64 (unchanged; loss-driven) | ~118 |
| multicast sync | 83 | 84 | — |
| bench reliable-hybrid | 360 | 360 | — |

Cleanup done: all profiling/instrumentation removed (bbab484); 18 workspace
test suites green, clippy clean; pushed to carrot_sync.

Open item (next session, needs root): adaptive-RX-coalescing experiment
(`ethtool -C adaptive-rx off rx-usecs 1` on ai+zen). If confirmed, document
transport guidance and/or restructure flow control to pipeline past the
~140 µs moderation quantum (window ≥ BDP×2 + ACK cadence independent of
release granularity).

## Session 6 (iperf3 comparison + kernel-TX stuffing attempt)

iperf3 -u -b 0 = 956 Mbps: blocking-write loop, zero pacing, NO feedback
path at all — same instrument class as bench rx-mode (774 zen->ai today,
910 ai->zen). Reliable Carrot must keep the ACK loop, so the honest
comparison remains sync 502 vs TCP 936.

Stuffing the kernel TX buffer (window >284 frames = 416 KB) FAILED and
revealed a hard stability boundary:

  ring↑ -> retry storm↑ -> receiver stall -> rcvbuf(416 KB, kernel cap
  without root) drains in 3.5 ms at 950 Mbps -> kernel drop bursts of
  thousands of frames -> hole span > reorder_window -> R2 declare-and-
  advance discards the hole permanently -> sender retries the frozen ring
  forever (measured: 308k retries, receiver 7.5M RcvbufErrors, digest
  impossible). Collapse at win 256; stable at win 120 (502 Mbps).

Historical note: every prior "retry-window 240" run was clamped to 120 by
CORE_MAX_WINDOW; effective window >120 has never worked in sync.

Core semantics verified by new tests (crates/carrot-core/tests/hole_repro.rs):
- within-window head-hole refill by a late retry cascades correctly;
- beyond-window arrivals are declared lost (R2) and late retries are then
  backward-dropped — by design.

Path forward to 900 Mbps goodput (needs human/spec review, AGENTS.md):
1. Window slow-start (TCP-style): start small, grow on ACK evidence so a
   cold start can never out-run the receiver's buffering.
2. Rate-limit retransmissions (e.g. <=25% of pacer rate) so a storm can
   never out-rate the receiver.
3. Larger socket buffers via documented sysctl (root) for bulk deployments.
4. Then window >284 becomes safe and TX stuffing can keep the wire busy
   the way iperf3 does.

## Session 7 — D5/D6/D7 implemented: P-certified geometry, live-validated

P model (commits cdc66b7..1c7bef6, full suite green) + core/sync (736fe9b,
3b8cd9c). Simulated failure modes: stall-repair pacing, unsafe window>buffer
geometry (reproduces session-6 drop storm, then healed), safe 1:2 geometry,
slow-start ramp, late-beyond-window cliff.

Design revisions forced by the simulations (spec-transcribed):
- Slow-start gates EGRESS, not queue admission (socket-buffer semantics).
- Effective window starts at the floor (RETRY_WINDOW/4), doubles per clean
  RETRY_PERIOD, halves on any retransmission period.
- Per-frame exponential expiry backoff, RETRY_PERIOD x 2^min(k,6); loss-report
  repairs exempt. Required to make the 1:2 capacity rule stall-safe.
- Timeout repair budget max(1, RETRY_WINDOW/4) per period, oldest-first.

Live matrix (20 MB, all digest ok, 0 exhausted/evicted):
| path | config | Mbps |
|---|---|---|
| zen→ai wired | D7 defaults | 431 |
| zen→ai wired | 950 pacer, win120 | 499.6 |
| ai→zen wired | 950 pacer, win120 | 499.1 |
| zen→ai wired x2 concurrent | defaults | 316.8 + 314.8 = 632 aggregate |
| multicast zen→ai | defaults | 315.9 (was 84 pre-D7 window-20 default) |
| ai→kube WiFi | defaults | 18–40 (WiFi variance, ~1600 retries, digest ok) |
| kube→ai WiFi | defaults | 111.8 (was 54–59) |
| loopback | defaults | 346 |

Notes: first "failed" default run was a stale-binary artifact (mixed old/new
hosts). Backoff-vs-declare interaction on sustained heavy loss paths (WiFi)
stays digest-safe here; ai RcvbufErrors did not grow during concurrent runs.
SYNC_EW_TRACE=1 dumps effective-window/unacked transitions (kept, env-gated).
