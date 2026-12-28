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
