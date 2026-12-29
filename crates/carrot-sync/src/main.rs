//! `carrot-sync` CLI: reliable file transfer over the Carrot core, on the
//! unicast or multicast UDP profile (spec `file_transfer_tool.md`).
//!
//! Progress goes to stderr once per second (carriage-return overwrite on
//! interactive terminals, one line per second otherwise); the final summary
//! goes to stdout only. `transfer_id` never appears in user output.

use carrot_core::config::{Config, ObservabilityStrategy};
use carrot_core::core::{Core, CoreEvent, ObservabilityStats};
use carrot_core::frame::Frame;
use carrot_sync::codec::{self, FailReason, Message};
use carrot_sync::pool::SlotPool;
use carrot_sync::sha256;
use carrot_sync::transfer::{self, Outcome, SenderPhase};
use carrot_udp::{max_udp_payload_for_mtu, Channel, UdpTransport};
use clap::{Args, Parser, Subcommand};
use std::fs::{self, File};
use std::io::{IsTerminal, Read, Write};
use std::net::{Ipv4Addr, SocketAddr};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

type SyncCore<'a> = Core<'a, 256, 8, 128, 256, 4096>;

const CORE_QUEUE_CAPACITY: usize = 512;
const CORE_MAX_WINDOW: usize = 120;
/// Reply (`FT_OK`/`FT_FAIL`) drain bound: keep pumping retransmissions
/// until the sender's core acknowledges them.
const REPLY_DRAIN_SECS: u64 = 10;

#[derive(Parser)]
#[command(name = "carrot-sync", about = "Carrot file transfer")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Send a file to the peer.
    Send(SendArgs),
    /// Receive a file into --out.
    Recv(RecvArgs),
}

#[derive(Args)]
struct CommonArgs {
    #[arg(
        long,
        help = "Peer address[:port] for a point-to-point channel; a bare address uses --port. Omit for the multicast profile."
    )]
    peer: Option<String>,
    #[arg(long, default_value_t = 45680)]
    port: u16,
    #[arg(
        long,
        default_value = "239.255.0.42",
        help = "Multicast group (only without --peer)"
    )]
    group: Ipv4Addr,
    #[arg(long)]
    interface: Option<Ipv4Addr>,
    #[arg(long, default_value_t = 4_194_304)]
    socket_buffer: usize,
    #[arg(long, default_value_t = 1500)]
    mtu: usize,
    #[arg(long)]
    no_batch: bool,
    #[arg(
        long,
        help = "Local participant ID; must differ from the peer's (send default 1, recv default 2)"
    )]
    id: Option<u16>,
    #[arg(long, default_value_t = 0, help = "Chunk payload bytes; 0 = one frame")]
    chunk_size: u32,
    #[arg(
        long,
        default_value_t = 0.0,
        help = "Application payload rate cap; 0 = unlimited"
    )]
    rate_megabits_per_sec: f64,
    #[arg(
        long,
        default_value_t = 8,
        help = "Send buffer arena MiB; bounds the retry window"
    )]
    arena_mb: usize,
    #[arg(
        long,
        default_value_t = 0,
        help = "Retry window frames; 0 = auto from arena"
    )]
    retry_window: usize,

    #[arg(
        long,
        default_value_t = 25_000,
        help = "Minimum interval between retransmission passes; bounds retry-burst traffic"
    )]
    retry_period_us: u32,
    #[arg(long, help = "Final summary as JSON on stdout")]
    json: bool,
    #[arg(
        long,
        default_value = "hybrid",
        value_parser = ["hybrid", "tx"],
        help = "Observability strategy: hybrid (cumulative ACKs, the bulk-transfer mode) or tx (per-frame ACKs)"
    )]
    strategy: String,

    #[arg(
        long,
        default_value_t = 10,
        help = "Hybrid: newly received frames between cumulative ACKs"
    )]
    ack_interval: u32,

}

#[derive(Args)]
struct SendArgs {
    file: PathBuf,
    #[command(flatten)]
    common: CommonArgs,
    #[arg(
        long,
        default_value_t = 10,
        help = "Abort if the receiver never acknowledges START"
    )]
    start_timeout_secs: u64,
    #[arg(long, default_value_t = 30, help = "Abort waiting for OK after END")]
    end_timeout_secs: u64,
}

#[derive(Args)]
struct RecvArgs {
    #[arg(long, default_value = ".", help = "Output directory")]
    out: PathBuf,
    #[arg(
        long,
        default_value_t = 0,
        help = "Refuse declared sizes above this; 0 = no limit"
    )]
    max_size: u64,
    #[arg(long)]
    overwrite: bool,
    #[arg(long, default_value_t = 300, help = "Abort if no START arrives")]
    wait_secs: u64,
    #[arg(
        long,
        default_value_t = 30,
        help = "Abort an active transfer that goes silent"
    )]
    idle_timeout_secs: u64,
    #[command(flatten)]
    common: CommonArgs,
}

fn unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

fn parse_peer(peer: &str, default_port: u16) -> Result<SocketAddr, String> {
    if let Ok(address) = peer.parse::<SocketAddr>() {
        return Ok(address);
    }
    if let Ok(address) = peer.parse::<Ipv4Addr>() {
        return Ok(SocketAddr::from((address, default_port)));
    }
    Err(format!(
        "--peer must be address or address:port, got {peer}"
    ))
}

struct Session {
    transport: UdpTransport,
    core: Box<SyncCore<'static>>,
    /// One slot per queued chunk payload (sender) or replies.
    pool: SlotPool,
    /// Stable storage for received datagrams: frame payloads borrowed by
    /// the core point here until `release_unused` proves they are free.
    wire_pool: SlotPool,
    chunk_payload: usize,
    window: usize,
    out_wire: Vec<u8>,
}

fn open_session(common: &CommonArgs, id_default: u16) -> Result<Session, Outcome> {
    let io = |error: String| Outcome::Io(error);
    let participant_id = common.id.unwrap_or(id_default);
    if participant_id >= 16384 {
        return Err(io("participant ID must be a 14-bit value".into()));
    }
    let udp_payload =
        max_udp_payload_for_mtu(common.mtu, false).map_err(|error| io(error.to_string()))?;
    // Reported maximum equals admission maximum: batch envelope of one entry
    // when batching, plain frame otherwise.
    let max_frame = if common.no_batch {
        udp_payload
    } else {
        udp_payload - 10
    };
    let payload_capacity = max_frame - 24;
    let chunk_payload = if common.chunk_size == 0 {
        payload_capacity - codec::DATA_HEAD
    } else {
        let requested = common.chunk_size as usize;
        if requested + codec::DATA_HEAD > payload_capacity {
            return Err(io(format!(
                "--chunk-size {requested} exceeds frame payload capacity {}",
                payload_capacity - codec::DATA_HEAD
            )));
        }
        requested
    };
    let slot_size = payload_capacity;
    let slots = (common.arena_mb * 1024 * 1024 / slot_size).max(64);
    // Default in-flight window is deliberately below the reorder storage so
    // the receiver can always absorb a full window of out-of-order frames
    // without declare-and-advance ever being reached for in-window data.
    // A/B streaming depth: outstanding frames = 2x the hybrid ACK interval.
    // The sender fills one batch beyond the last acknowledged batch and no
    // further, so backpressure against hardware and kernel buffers is
    // structural (window x frame size stays far below any buffer), and the
    // cumulative ACK for batch N releases room for batch N+1. Larger
    // windows flood the receiver socket under any scheduling jitter.
    let mut window = if common.retry_window == 0 {
        2 * common.ack_interval.max(1) as usize
    } else {
        common.retry_window
    };
    // A chunk payload keeps its pool slot until the core releases it; the
    // worst case holds `retry_window + queue_capacity` distinct payloads
    // (spec §6 sizing guidance).
    window = window.min(CORE_MAX_WINDOW);
    window = window.min(slots.saturating_sub(CORE_QUEUE_CAPACITY + 8));
    if window < 16 {
        return Err(io(format!(
            "--arena-mb {} is too small for a usable retry window at this chunk size",
            common.arena_mb
        )));
    }
    let peer = match &common.peer {
        Some(peer) => Some(parse_peer(peer, common.port).map_err(io)?),
        None => None,
    };
    let transport = match peer {
        Some(peer) => UdpTransport::open(
            Channel::Unicast { peer },
            common.port,
            udp_payload,
            !common.no_batch,
            common.socket_buffer,
        ),
        None => UdpTransport::bind_with_buffer(
            common.group,
            common.port,
            udp_payload,
            !common.no_batch,
            common.interface,
            common.socket_buffer,
        ),
    }
    .map_err(|error| io(error.to_string()))?;
    // The reliable preset uses unicast feedback; on a unicast channel this
    // is inherent, on multicast it is mandatory (transport spec).
    transport.set_feedback_unicast(true);
    transport
        .set_nonblocking(true)
        .map_err(|error| io(error.to_string()))?;
    if let Ok(us) = std::env::var("CARROT_BUSY_POLL_US") {
        if let Ok(us) = us.parse::<u64>() {
            transport
                .set_busy_poll(Duration::from_micros(us))
                .map_err(|error| io(error.to_string()))?;
        }
    }

    let mut config = Config::new(participant_id);
    config.strategy = if common.strategy == "hybrid" {
        ObservabilityStrategy::Hybrid
    } else {
        ObservabilityStrategy::Tx
    };
    config.hybrid_ack_interval = common.ack_interval.max(1);
    config.retry_enabled = true;
    config.reliable = true;
    config.dynamic_discovery = false;
    // Late arrivals after a REORDER_TIMEOUT declaration are the recovery
    // path for an in-order file stream: accept them (the delivered-history
    // minimum covers retry+reorder+margin, core 7.4). Under DROP a declared
    // hole could never be filled and a reliable transfer would be unable
    // to complete after any timeout-driven declaration.
    config.stale_policy = carrot_core::config::StaleDataPolicy::All;
    config.max_frame_size = max_frame;
    config.queue_capacity = CORE_QUEUE_CAPACITY;
    config.retry_window = window;
    config.retry_period_us = common.retry_period_us;
    // Reliable no-hole guarantee: the receiver must absorb the sender's
    // entire in-flight window in reorder storage. A receiver declares and
    // advances past holes beyond its reorder window (core 7.1), so the
    // sender's window MUST stay inside the receiver's reorder window.
    // Both roles share this configuration; window < reorder always holds.
    config.reorder_window = (window * 2).min(CORE_MAX_WINDOW);
    // A declared hole is permanent: hybrid cumulative ACKs release through
    // abandoned positions (watermark honesty, core 7.4), so the sender must
    // have ample time to repair before the receiver declares. Retries land
    // within a few RETRY_PERIODs; the budget covers deep congestion without
    // declaring under retransit.
    config.reorder_timeout_us = 2_000_000;
    // A tracked receiver silent for 2 s mid-transfer ends the transfer as
    // receiver_lost rather than blocking release forever (spec §3.3).
    config.receiver_liveness_timeout_us = 2_000_000;
    let core =
        Box::new(SyncCore::new(config).map_err(|error| io(format!("core config: {error}")))?);
    let pool = SlotPool::new(slots, slot_size);
    // Must absorb reorder-window frames held by the core plus in-flight
    // deliveries and events.
    let wire_pool = SlotPool::new(window * 3, transport.max_payload());
    let out_wire = vec![0u8; transport.max_payload()];
    Ok(Session {
        transport,
        core,
        pool,
        wire_pool,
        chunk_payload,
        window,
        out_wire,
    })
}

impl Session {
    /// Queue an encoded message (control, data, or reply) into a pool slot.
    /// `request_ack` marks the frame for immediate acknowledgement even in
    /// hybrid mode (core 7.3 experimental flag). Use for small,
    /// latency-critical messages: FT_START, FT_END, and terminal replies.
    fn queue_bytes_ex(&mut self, bytes: &[u8], request_ack: bool) -> Result<(), Outcome> {
        let (_index, slot) = self
            .pool
            .alloc()
            .map_err(|_| Outcome::Io("payload pool exhausted".into()))?;
        slot[..bytes.len()].copy_from_slice(bytes);
        let payload: &'static [u8] = &slot[..bytes.len()];
        let queued = if request_ack {
            self.core.queue_message_requesting_ack(payload, unix_ns())
        } else {
            self.core.queue_message(payload, unix_ns())
        };
        queued.map_err(|error| Outcome::Io(format!("queue: {error}")))
    }

    /// Enqueue a reply (`FT_OK`/`FT_FAIL`) and pump until the core has
    /// retransmitted it to acknowledgement (spec §4.3: replies follow the
    /// same reliability rules as data).
    fn deliver_reply(
        &mut self,
        message: &[u8],
        progress: &mut Progress,
        wait_for_ack: bool,
    ) -> Outcome {
        if let Err(outcome) = self.queue_bytes_ex(message, true) {
            return outcome;
        }
        // Hybrid mode cannot wait for release: the peer's cumulative ACK of
        // this final frame races its exit (a peer that received FT_OK has
        // no reason to stay up to acknowledge it). Instead, pump through a
        // few retry periods so the reply itself is retransmitted into the
        // likely loss cases, then exit.
        if !wait_for_ack {
            // Spin (no sleep): the reply must retransmit promptly; a 2 ms
            // sleep per pass would starve the retry cadence.
            let grace = Instant::now() + Duration::from_millis(300);
            while Instant::now() < grace {
                let _ = service(self, &mut |_payload| {}, &mut ControlGate::None);
                std::thread::yield_now();
            }
            return Outcome::Ok;
        }
        let deadline = Instant::now() + Duration::from_secs(REPLY_DRAIN_SECS);
        while self.core.queued_len() > 0 || self.core.retry_len() > 0 {
            if service(self, &mut |_payload| {}, &mut ControlGate::None).is_err() {
                break;
            }
            if Instant::now() >= deadline {
                return Outcome::Timeout;
            }
            progress.update(0, "reply", false);
            std::thread::yield_now();
        }
        Outcome::Ok
    }
}

/// Rate gate applied to outgoing `Send` events. The sender role gates
/// every DATA frame (originals and retransmissions) through the pacer so
/// that congestion is bounded by the total offered rate, not just fresh
/// data; the receiver sends everything immediately.
#[derive(Default)]
enum ControlGate<'a> {
    /// Receiver role: everything goes out immediately.
    #[default]
    None,
    Pacer(&'a mut Pacer),
}

fn gate_keeps(gate: &mut ControlGate<'_>, frame: &Frame) -> bool {
    // Originals are paced at admission (the streaming loop); gating them
    // again here would advance the pacer twice per frame. Retransmissions
    // bypass admission, so they are paced on the way out.
    let is_retry = matches!(frame, Frame::Data(data) if data.retry);
    match gate {
        ControlGate::None => true,
        ControlGate::Pacer(pacer) => !is_retry || pacer.admits(Instant::now()),
    }
}

/// Events observed while pumping the core; surfaced to the role loops.
#[derive(Default)]
struct Signals {
    discovery_seen: bool,
    receiver_liveness: bool,
    payload_received: bool,
    frames_consumed: bool,
}

/// One pump: drain the socket into the core, run `poll(now)`, consume
/// events (`on_payload` sees every delivered DATA payload), and send all
/// queued control and data frames. Events are drained after every datagram
/// so that ACK bursts cannot overflow the core event queue.
/// Application-level sender pacer with loss-adaptive rate control.
///
/// Reliable Carrot recovery absorbs isolated loss but cannot absorb a
/// sustained kernel-buffer overflow: an unpaced burst past the receiver's
/// socket capacity turns retries into permanent congestion and throughput
/// collapses. The pacer therefore behaves like TCP at a coarse grain:
/// exponential ramp while no retransmissions are observed, then
/// multiplicative decrease when the retry share of acknowledged frames
/// crosses a threshold, and gentle additive-in-spirit increase afterwards.
/// `--rate-megabits-per-sec` acts as a ceiling (and the initial rate,
/// preserving a fixed, well-provisioned link's previous behavior).
struct Pacer {
    interval: Duration,
    ceil: Duration,
    floor: Duration,
    adjust: Duration,
    slow_factor: f64,
    fast_factor: f64,
    seen_retry: bool,
    last_adjust: Instant,
    last_acked: u64,
    last_retried: u64,
    next_send: Instant,
    /// DATA frames withheld by `admits` since construction. The core counts
    /// a retry attempt when it generates the event; frames the gate withholds
    /// must not be charged to the loss ratio or the pacer backs off against
    /// its own pacing.
    gate_drops: u64,
}

impl Pacer {
    fn new(chunk_payload: usize, rate_megabits_per_sec: f64) -> Self {
        let interval_for =
            |mbps: f64| Duration::from_secs_f64(chunk_payload as f64 * 8.0 / (mbps * 1e6));
        let env_mbps = |name: &str, default: f64| -> f64 {
            std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
        };
        let ceil = if rate_megabits_per_sec > 0.0 {
            interval_for(rate_megabits_per_sec.max(1.0))
        } else {
            interval_for(env_mbps("CARROT_PACE_CEIL", 950.0))
        };
        let floor = interval_for(1.0);
        // Ramp from 25 Mbps so even a lost first datagram does not start
        // with a full-rate burst; reach gigabit within ~500 ms.
        let start = if rate_megabits_per_sec > 0.0 {
            ceil
        } else {
            interval_for(env_mbps("CARROT_PACE_START", 25.0))
        };
        let adjust_ms = std::env::var("CARROT_PACE_ADJUST_MS").ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(100.0);
        Self {
            slow_factor: env_mbps("CARROT_PACE_SLOW", 1.15),
            fast_factor: env_mbps("CARROT_PACE_FAST", 2.0),
            adjust: Duration::from_secs_f64(adjust_ms / 1000.0),
            interval: start,
            ceil,
            floor,
            seen_retry: false,
            last_adjust: Instant::now(),
            last_acked: 0,
            last_retried: 0,
            next_send: Instant::now(),
            gate_drops: 0,
        }
    }

    fn interval(&self) -> Duration {
        self.interval
    }

    /// True if a DATA frame (original or retransmission) may go out now;
    /// advances the pacer deadline. Retransmissions are regenerated by the
    /// core every retry period while unacknowledged, so skipping a gated
    /// retransmission costs nothing but queueing it for the next pass.
    fn admits(&mut self, now: Instant) -> bool {
        if now < self.next_send {
            self.gate_drops += 1;
            return false;
        }
        // Token-bucket catch-up: accumulate the deadline from the previous
        // one so idle time banks up to `burst` slots, letting a single loop
        // pass emit several frames at line pace. Resetting to `now +
        // interval` here would cap the rate at one frame per loop period.
        let bank_limit = self.interval * 64;
        let base = if self.next_send < now - bank_limit || self.next_send > now {
            now
        } else {
            self.next_send
        };
        self.next_send = base + self.interval;
        true
    }

    fn observe(&mut self, acked: u64, retried: u64) {
        // `retried` is the core's generated-attempt counter; subtract the
        // frames this pacer withheld so only genuinely transmitted retries
        // inform congestion.
        let retried = retried.saturating_sub(self.gate_drops);
        if self.last_adjust.elapsed() < self.adjust {
            return;
        }
        self.last_adjust = Instant::now();
        let acked_delta = acked.saturating_sub(self.last_acked);
        let retry_delta = retried.saturating_sub(self.last_retried);
        self.last_acked = acked;
        self.last_retried = retried;
        if retry_delta > 0 {
            self.seen_retry = true;
        }
        // Decrease: retries are a meaningful share of forward progress.
        if retry_delta >= 4 && retry_delta >= acked_delta.max(1) / 100 {
            // When retransmissions dominate delivered progress the channel
            // is in sustained loss; drop hard instead of nibbling.
            let factor = if retry_delta >= acked_delta {
                4.0
            } else {
                4.0 / 3.0
            };
            let slower = self.interval.mul_f64(factor);
            self.interval = slower.clamp(self.ceil, self.floor);
            return;
        }
        // Increase only when the channel is clean.
        if retry_delta == 0 && acked_delta > 0 {
            if !self.seen_retry {
                // Slow start: exponential ramp to the ceiling.
                let faster = self.interval.div_f64(self.fast_factor.max(1.01));
                self.interval = faster.clamp(self.ceil, self.floor);
            } else {
                // Congestion avoidance: gentle proportional ramp.
                let faster = self.interval.div_f64(self.slow_factor);
                self.interval = faster.clamp(self.ceil, self.floor);
            }
        }
    }
}

/// Send control frames (ACKs, discovery, NACKs) tolerantly: on a saturated
/// socket back off briefly and, if still blocked, drop them. All control
/// traffic is regenerated (duplicates re-ACK, periodic announcements, gap
/// re-reports), so a dropped control burst only costs a little latency.
fn send_control(
    transport: &UdpTransport,
    frames: &[Frame],
    out_wire: &mut [u8],
) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_millis(5);
    loop {
        match transport.send_frames_routed(frames, out_wire) {
            Ok(_) => return Ok(()),
            Err(carrot_udp::UdpError::WouldBlock) => {
                if Instant::now() >= deadline {
                    return Ok(());
                }
                std::thread::yield_now();
            }
            Err(error) => return Err(error.to_string()),
        }
    }
}

fn loop_sleep_us(default: u64) -> Option<Duration> {
    // Read the environment ONCE: a per-loop-iteration getenv costs
    // microseconds and lands directly in the per-frame budget.
    static US: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    let configured = *US.get_or_init(|| {
        std::env::var("CARROT_LOOP_SLEEP_US").ok().and_then(|v| v.parse::<u64>().ok())
    });
    let us = configured.unwrap_or(default);
    (us > 0).then(|| Duration::from_micros(us))
}

fn sender_loop_sleep(hot: bool) -> Option<Duration> {
    loop_sleep_us(if hot { 0 } else { 100 })
}

fn hybrid_flush_gate() -> Duration {
    static US: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    let us = *US.get_or_init(|| {
        std::env::var("CARROT_HYBRID_FLUSH_US").ok().and_then(|v| v.parse().ok()).unwrap_or(2000)
    });
    Duration::from_micros(us.max(1))
}

mod prof {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::OnceLock;
    use std::time::{Duration, Instant};
    pub const NAMES: [&str; 12] = [
        "recv", "wire_copy", "decode+core", "drain_events", "poll", "flush_core", "send", "admit",
        "decode", "receive_frame", "service_total", "role_other",
    ];
    pub struct Slots([AtomicU64; 12]);
    pub fn enabled() -> bool {
        static ON: OnceLock<bool> = OnceLock::new();
        *ON.get_or_init(|| std::env::var("CARROT_PROF").is_ok())
    }
    pub fn slots() -> &'static Slots {
        static S: OnceLock<Slots> = OnceLock::new();
        S.get_or_init(|| Slots([const { AtomicU64::new(0) }; 12]))
    }
    pub fn add(slot: usize, from: Instant) {
        if enabled() {
            slots().0[slot].fetch_add(from.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
    }
    pub fn dump(role: &str) {
        if !enabled() {
            return;
        }
        let mut total = 0u128;
        let mut parts = Vec::new();
        for (name, counter) in NAMES.iter().zip(slots().0.iter()) {
            let v = counter.swap(0, Ordering::Relaxed);
            total += v as u128;
            parts.push(format!("{name}={:.1}ms", v as f64 / 1e6));
        }
        eprintln!("PROF {role} total={:.1}ms {}", total as f64 / 1e6, parts.join(" "));
    }
}

fn ack_gap_hist_data(gap: Option<Instant>) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static HIST: [AtomicU64; 8] = [const { AtomicU64::new(0) }; 8];
    static LAST: std::sync::OnceLock<std::sync::Mutex<Option<Instant>>> = std::sync::OnceLock::new();
    if !prof::enabled() {
        return;
    }
    let now = Instant::now();
    let m = LAST.get_or_init(Default::default);
    let mut last = m.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(prev) = *last {
        let g = now.duration_since(prev);
        let bucket = match g {
            g if g < Duration::from_micros(8) => 0,
            g if g < Duration::from_micros(16) => 1,
            g if g < Duration::from_micros(32) => 2,
            g if g < Duration::from_micros(64) => 3,
            g if g < Duration::from_micros(128) => 4,
            g if g < Duration::from_micros(256) => 5,
            g if g < Duration::from_micros(1000) => 6,
            _ => 7,
        };
        HIST[bucket].fetch_add(1, Ordering::Relaxed);
    }
    *last = Some(now);
    if gap.is_none() {
        let names = ["<8", "8-16", "16-32", "32-64", "64-128", "128-256", "256u-1m", ">1m"];
        let mut out = String::from("PROF dataarrival gap:");
        for (n, c) in names.iter().zip(HIST.iter()) {
            out.push_str(&format!(" {n}us={}", c.swap(0, Ordering::Relaxed)));
        }
        eprintln!("{out}");
    }
}

fn ack_gap_hist(gap: Option<Instant>) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static HIST: [AtomicU64; 8] = [const { AtomicU64::new(0) }; 8];
    static LAST: std::sync::OnceLock<std::sync::Mutex<Option<Instant>>> = std::sync::OnceLock::new();
    if !prof::enabled() {
        return;
    }
    let now = Instant::now();
    let m = LAST.get_or_init(Default::default);
    let mut last = m.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(prev) = *last {
        let g = now.duration_since(prev);
        let bucket = match g {
            g if g < Duration::from_micros(20) => 0,
            g if g < Duration::from_micros(50) => 1,
            g if g < Duration::from_micros(100) => 2,
            g if g < Duration::from_micros(200) => 3,
            g if g < Duration::from_micros(500) => 4,
            g if g < Duration::from_micros(1000) => 5,
            g if g < Duration::from_micros(5000) => 6,
            _ => 7,
        };
        HIST[bucket].fetch_add(1, Ordering::Relaxed);
    }
    *last = Some(now);
    if gap.is_none() {
        let names = ["<20", "20-50", "50-100", "100-200", "200-500", "500u-1m", "1-5m", ">5m"];
        let mut out = String::from("PROF ackgap:");
        for (n, c) in names.iter().zip(HIST.iter()) {
            out.push_str(&format!(" {n}us={}", c.swap(0, Ordering::Relaxed)));
        }
        eprintln!("{out}");
    }
}

static BREAK_C: [std::sync::atomic::AtomicU64; 4] = [const { std::sync::atomic::AtomicU64::new(0) }; 4];

fn prof_break(which: usize) {
    if prof::enabled() {
        BREAK_C[which].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

fn prof_break_dump() {
    if prof::enabled() {
        use std::sync::atomic::Ordering;
        static LAST: std::sync::OnceLock<std::sync::Mutex<std::time::Instant>> = std::sync::OnceLock::new();
        let m = LAST.get_or_init(|| std::sync::Mutex::new(std::time::Instant::now()));
        let mut last = m.lock().unwrap_or_else(|e| e.into_inner());
        if last.elapsed() < std::time::Duration::from_millis(250) {
            return;
        }
        *last = std::time::Instant::now();
        eprintln!(
            "PROF breaks queued={} window={} pacer={} admits={}",
            BREAK_C[0].swap(0, Ordering::Relaxed),
            BREAK_C[1].swap(0, Ordering::Relaxed),
            BREAK_C[2].swap(0, Ordering::Relaxed),
            BREAK_C[3].swap(0, Ordering::Relaxed),
        );
    }
}

fn unix_instant_floor() -> Instant {
    // Oldest observable instant for the thread-local scheduler memo.
    Instant::now() - Duration::from_secs(3_600)
}

fn service(
    session: &mut Session,
    on_payload: &mut dyn FnMut(&[u8]),
    gate: &mut ControlGate<'_>,
) -> Result<Signals, String> {
    let mut signals = Signals::default();
    thread_local! {
        static LAST_HYBRID_FLUSH: std::cell::Cell<Option<Instant>> =
            const { std::cell::Cell::new(None) };
    }
    let mut last_hybrid_flush = LAST_HYBRID_FLUSH.with(|c| c.get().unwrap_or(unix_instant_floor()));
    let Session {
        transport,
        core,
        wire_pool,
        out_wire,
        ..
    } = session;

    fn drain_events(
        core: &mut SyncCore<'static>,
        transport: &UdpTransport,
        out_wire: &mut [u8],
        on_payload: &mut dyn FnMut(&[u8]),
        signals: &mut Signals,
        gate: &mut ControlGate<'_>,
    ) -> Result<(), String> {
        let mut control = [Frame::default(); 64];
        let mut control_len = 0usize;
        while let Some(event) = core.poll_event() {
            match event {
                CoreEvent::Send(frame) => {
                    if !gate_keeps(gate, &frame) {
                        continue;
                    }
                    if control_len == control.len() {
                        send_control(transport, &control[..control_len], out_wire)?;
                        control_len = 0;
                    }
                    control[control_len] = frame;
                    control_len += 1;
                }
                CoreEvent::Delivered(message) => {
                    signals.payload_received = true;
                    ack_gap_hist_data(Some(Instant::now()));
                    on_payload(message.payload);
                }
                CoreEvent::DeliveredOwned(message) => {
                    signals.payload_received = true;
                    on_payload(message.payload());
                }
                CoreEvent::ReceiverLiveness { .. } => signals.receiver_liveness = true,
                CoreEvent::DiscoveryObserved(info) => {
                    if info.established {
                        signals.discovery_seen = true;
                    }
                }
                _ => {}
            }
        }
        if control_len > 0 {
            send_control(transport, &control[..control_len], out_wire)?;
        }
        Ok(())
    }

    let mut raw = [0u8; 2048];
    for _ in 0..64 {
        let t = Instant::now();
        let datagram = match transport.receive_datagram(&mut raw) {
            Ok(Some(datagram)) => datagram,
            Ok(None) => break,
            Err(error) => return Err(error.to_string()),
        };
        prof::add(0, t);
        let t = Instant::now();
        let rx_ns = datagram.rx_ns;
        let length = datagram.bytes.len();
        let (_index, storage) = match wire_pool.alloc() {
            Ok(slot) => slot,
            Err(_) => {
                // Wire storage is saturated: retransmissions are bounded by
                // core ACK backpressure; pick this datagram up next pump.
                break;
            }
        };
        storage[..length].copy_from_slice(datagram.bytes);
        prof::add(1, t);
        let t = Instant::now();
        let mut frames = [Frame::default(); 64];
        let td = Instant::now();
        let decoded = carrot_core::codec::decode_datagram_into(
            &storage[..length],
            transport.batch_enabled(),
            transport.max_payload(),
            &mut frames,
        );
        prof::add(8, td);
        match decoded {
            Ok(decoded) => {
                for _ in 0..decoded.semantic_errors {
                    core.note_frame_parse_error()
                        .map_err(|error| error.to_string())?;
                }
                for frame in decoded.frames {
                    let tf = Instant::now();
                    core.receive_frame(*frame, rx_ns)
                        .map_err(|error| error.to_string())?;
                    prof::add(9, tf);
                }
            }
            Err(error) => {
                let classified = carrot_udp::classify_decode_error(
                    &error,
                    &storage[..length],
                    transport.batch_enabled(),
                );
                let text = classified.to_string();
                if text.contains("BatchModeMismatch") {
                    return Err(format!("BATCH_MODE mismatch: {text}"));
                }
                // Mid-stream structural failures are counted, never fatal.
                core.note_frame_parse_error().ok();
            }
        }
        if std::env::var("CARROT_DRAIN_END").is_ok() {
            continue;
        }
        prof::add(2, t);
        let t = Instant::now();
        // Drain immediately: one datagram can produce dozens of ACK events.
        drain_events(
            core,
            transport,
            out_wire,
            on_payload,
            &mut signals,
            gate,
        )?;
        prof::add(3, t);
    }
    if std::env::var("CARROT_DRAIN_END").is_ok() {
        drain_events(core, transport, out_wire, on_payload, &mut signals, gate)?;
    }
    // `retry_due` can emit one `Send` event per due entry in a single pass;
    // if that overflows the core event queue, drain and re-run the timer.
    // Due entries are preserved when `poll` errors, so no retransmission is
    // lost by retrying the call.
    if core.config().strategy == ObservabilityStrategy::Hybrid
        && last_hybrid_flush.elapsed() >= hybrid_flush_gate()
    {
        core.flush_hybrid_acks().map_err(|error| error.to_string())?;
        last_hybrid_flush = Instant::now();
        LAST_HYBRID_FLUSH.with(|c| c.set(Some(last_hybrid_flush)));
    }
    let t = Instant::now();
    loop {
        match core.poll(unix_ns()) {
            Err(carrot_core::core::CoreError::EventQueueFull) => {
                drain_events(core, transport, out_wire, on_payload, &mut signals, gate)?;
            }
            result => {
                result.map_err(|error| error.to_string())?;
                break;
            }
        }
    }
    prof::add(4, t);
    let t = Instant::now();
    drain_events(core, transport, out_wire, on_payload, &mut signals, gate)?;
    prof::add(3, t);
    let mut batch = [Frame::default(); 256];
    let mut block_deadline = None::<Instant>;
    loop {
        let t = Instant::now();
        let status = core.flush(&mut batch).map_err(|error| error.to_string())?;
        prof::add(5, t);
        if status.sent == 0 {
            break;
        }
        signals.frames_consumed = true;
        let t = Instant::now();
        let sent = transport.send_frames_routed(&batch[..status.sent], out_wire);
        prof::add(6, t);
        match sent {
            Ok(_) => {}
            Err(carrot_udp::UdpError::WouldBlock) => {
                // Spin (yield) for socket buffer space; sleeping here would
                // stall the event loop that also drains incoming ACKs.
                let until = block_deadline
                    .get_or_insert_with(|| Instant::now() + Duration::from_secs(10));
                if Instant::now() >= *until {
                    return Err("send buffer stalled for 10 s".into());
                }
                std::thread::yield_now();
                continue;
            }
            Err(error) => return Err(error.to_string()),
        }
        if status.remaining == 0 {
            break;
        }
    }
    Ok(signals)
}

struct Progress {
    role: &'static str,
    name: String,
    total: Option<u64>,
    started: Instant,
    last_render: Option<Instant>,
    interactive: bool,
}

impl Progress {
    fn new(role: &'static str, name: String, total: Option<u64>) -> Self {
        Self {
            role,
            name,
            total,
            started: Instant::now(),
            last_render: None,
            interactive: std::io::stderr().is_terminal(),
        }
    }

    fn human(bytes: u64) -> String {
        const KIB: f64 = 1024.0;
        let value = bytes as f64;
        if value >= KIB * KIB * KIB {
            format!("{:.1} GiB", value / (KIB * KIB * KIB))
        } else if value >= KIB * KIB {
            format!("{:.1} MiB", value / (KIB * KIB))
        } else if value >= KIB {
            format!("{:.1} KiB", value / KIB)
        } else {
            format!("{bytes} B")
        }
    }

    /// Render at most once per second (spec §5); `force` for phase changes.
    fn update(&mut self, done: u64, phase: &str, force: bool) {
        if !force
            && self
                .last_render
                .is_some_and(|last| last.elapsed() < Duration::from_secs(1))
        {
            return;
        }
        self.last_render = Some(Instant::now());
        let elapsed = self.started.elapsed().as_secs_f64().max(0.001);
        let mbps = done as f64 * 8.0 / elapsed / 1e6;
        let line = match self.total {
            Some(total) if total > 0 => format!(
                "{} {} {:>5.1}% {}/{} {:.1} Mbps [{}]",
                self.role,
                self.name,
                (done as f64 * 100.0 / total as f64).min(100.0),
                Self::human(done),
                Self::human(total),
                mbps,
                phase,
            ),
            _ => format!(
                "{} {} {} {:.1} Mbps [{}]",
                self.role,
                self.name,
                Self::human(done),
                mbps,
                phase,
            ),
        };
        if self.interactive {
            eprint!("\r\x1b[K{line}");
        } else {
            eprintln!("{line}");
        }
    }

    fn finish(&mut self) {
        if self.interactive {
            eprint!("\r\x1b[K");
        }
    }
}

fn print_summary(
    json: bool,
    role: &str,
    name: &str,
    outcome: &Outcome,
    bytes: u64,
    elapsed: f64,
    stats: &ObservabilityStats,
) {
    let label = outcome.label();
    let mbps = bytes as f64 * 8.0 / elapsed.max(0.001) / 1e6;
    if json {
        println!(
            "{{\"role\":\"{role}\",\"file\":\"{name}\",\"outcome\":\"{label}\",\"bytes\":{bytes},\"elapsed_s\":{:.3},\"avg_mbps\":{:.3},\"ack_received\":{},\"retries_sent\":{},\"retry_exhausted\":{},\"retry_evicted\":{},\"tx_unconfirmed\":{}}}",
            elapsed,
            mbps,
            stats.ack_received,
            stats.retries_sent,
            stats.retry_exhausted,
            stats.retry_evicted,
            stats.tx_unconfirmed,
        );
    } else {
        println!(
            "RESULT {label} role={role} file={name} bytes={bytes} elapsed_s={elapsed:.3} avg_mbps={mbps:.3} acks={} retries={} exhausted={} evicted={} unconfirmed={}",
            stats.ack_received,
            stats.retries_sent,
            stats.retry_exhausted,
            stats.retry_evicted,
            stats.tx_unconfirmed,
        );
    }
}

fn open_and_hash(path: &std::path::Path) -> std::io::Result<[u8; 32]> {
    sha256::hash_reader(std::io::BufReader::new(File::open(path)?))
}

fn run_send(args: &SendArgs) -> i32 {
    let mut session = match open_session(&args.common, 1) {
        Ok(session) => session,
        Err(outcome) => {
            eprintln!("carrot-sync: {}", outcome.label());
            return outcome.exit_code();
        }
    };
    let file = match File::open(&args.file) {
        Ok(file) => file,
        Err(error) => {
            eprintln!("carrot-sync: cannot open file: {error}");
            return Outcome::Io(error.to_string()).exit_code();
        }
    };
    let metadata = file.metadata().expect("open file has metadata");
    if !metadata.is_file() {
        eprintln!("carrot-sync: not a regular file");
        return Outcome::Io("not a regular file".into()).exit_code();
    }
    let file_size = metadata.len();
    let chunk_payload = session.chunk_payload;
    let chunk_count = transfer::expected_chunk_count(file_size, chunk_payload as u64);
    let transfer_id = unix_ns() ^ ((std::process::id() as u64) << 32);
    let name = args
        .file
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("file")
        .to_string();

    let mut message = vec![0u8; codec::START_HEAD + name.len()];
    let written = codec::encode_start(
        transfer_id,
        file_size,
        chunk_payload as u32,
        name.as_bytes(),
        &mut message,
    )
    .expect("start fits");
    if let Err(outcome) = session.queue_bytes_ex(&message[..written], true) {
        eprintln!("carrot-sync: {}", outcome.label());
        return outcome.exit_code();
    }

    let mut progress = Progress::new("send", name.clone(), Some(file_size));
    progress.update(0, "announcing", true);
    let started = Instant::now();
    let mut phase = SenderPhase::Announce;
    let mut waiting_ok_since = None::<Instant>;
    let mut last_prof = Instant::now();
    let mut last_burst_dump = None::<Instant>;
    let mut prev_acks = 0u64;
    let mut pacer = Pacer::new(chunk_payload, args.common.rate_megabits_per_sec);
    let mut next_send = Instant::now();
    let mut reader = std::io::BufReader::new(file);
    let mut scratch = vec![0u8; chunk_payload];
    let mut enqueued_chunks: u64 = 0;
    let outcome;

    loop {
        let mut got_ok = false;
        let mut got_fail: Option<FailReason> = None;
        let mut handler = |payload: &[u8]| {
            if let Ok(Some(Message::Ok { transfer_id: id })) = codec::decode(payload) {
                if id == transfer_id {
                    got_ok = true;
                }
            } else if let Ok(Some(Message::Fail {
                transfer_id: id,
                reason,
            })) = codec::decode(payload)
            {
                if id == transfer_id {
                    got_fail = Some(reason);
                }
            }
        };
        let signals = match service(&mut session, &mut handler, &mut ControlGate::Pacer(&mut pacer)) {
            Ok(signals) => signals,
            Err(error) => {
                eprintln!("carrot-sync: {error}");
                outcome = Outcome::Io(error);
                progress.finish();
                print_summary(
                    args.common.json,
                    "send",
                    &name,
                    &outcome,
                    file_size,
                    started.elapsed().as_secs_f64(),
                    &session.core.observability_stats(),
                );
                return outcome.exit_code();
            }
        };
        session.pool.release_unused(&session.core);
        session.wire_pool.release_unused(&session.core);
        {
            let stats = session.core.observability_stats();
        prof_break_dump();
        if stats.ack_received != prev_acks {
            ack_gap_hist(Some(Instant::now()));
            prev_acks = stats.ack_received;
        }
            pacer.observe(stats.ack_received, stats.retries_sent);
        }

        if signals.receiver_liveness
            && !matches!(phase, SenderPhase::Announce)
            && session.core.observability_stats().tx_unconfirmed > 0
        {
            outcome = Outcome::ReceiverLost;
            break;
        }
        if got_ok {
            outcome = Outcome::Ok;
            break;
        }
        if let Some(reason) = got_fail {
            outcome = match reason {
                FailReason::Verify => Outcome::VerifyFailed,
                FailReason::Exists | FailReason::TooBig | FailReason::UnsupportedDigest => {
                    Outcome::Refused(reason)
                }
                other => Outcome::ReceiverFailed(other),
            };
            break;
        }

        match phase {
            SenderPhase::Announce => {
                if signals.discovery_seen
                    || session.core.observability_stats().ack_received > 0
                {
                    phase = SenderPhase::Streaming;
                    progress.update(0, "streaming", true);
                } else if started.elapsed() >= Duration::from_secs(args.start_timeout_secs) {
                    outcome = Outcome::Timeout;
                    break;
                }
            }
            SenderPhase::Streaming => {
                let t = Instant::now();
                let mut pass_admits = 0usize;
                while enqueued_chunks < chunk_count {
                    let queued_full = session.core.queued_len()
                        >= session.core.config().queue_capacity.saturating_sub(1);
                    let window_full = session.core.retry_len() >= session.window;
                    if queued_full || window_full {
                        prof_break(if queued_full { 0 } else { 1 });
                        break;
                    }
                    {
                        let now = Instant::now();
                        if now < next_send {
                            prof_break(2);
                            break;
                        }
                        next_send += pacer.interval();
                    }
                    prof_break(3);
                    let (_index, slot) = match session.pool.alloc() {
                        Ok(slot) => slot,
                        Err(_) => break,
                    };
                    let base = enqueued_chunks * chunk_payload as u64;
                    let want = (file_size - base).min(chunk_payload as u64) as usize;
                    let buffer = &mut scratch[..want];
                    if let Err(error) = reader.read_exact(buffer) {
                        progress.finish();
                        eprintln!("carrot-sync: read failed: {error}");
                        outcome = Outcome::Io(format!("read: {error}"));
                        print_summary(
                            args.common.json,
                            "send",
                            &name,
                            &outcome,
                            base,
                            started.elapsed().as_secs_f64(),
                            &session.core.observability_stats(),
                        );
                        return outcome.exit_code();
                    }
                    let written = codec::encode_data(transfer_id, enqueued_chunks, buffer, slot)
                        .expect("chunk fits");
                    let payload: &'static [u8] = &slot[..written];
                    if let Err(error) = session.core.queue_message(payload, unix_ns()) {
                        progress.finish();
                        eprintln!("carrot-sync: queue failed: {error}");
                        outcome = Outcome::Io(format!("queue: {error}"));
                        print_summary(
                            args.common.json,
                            "send",
                            &name,
                            &outcome,
                            base,
                            started.elapsed().as_secs_f64(),
                            &session.core.observability_stats(),
                        );
                        return outcome.exit_code();
                    }
                    enqueued_chunks += 1;
                    pass_admits += 1;
                    progress.update(base + want as u64, "streaming", false);
                }
                prof::add(7, t);
                if prof::enabled() {
                    static BURSTS: [std::sync::atomic::AtomicU64; 4] = [const { std::sync::atomic::AtomicU64::new(0) }; 4];
                    // 0: passes admitting 0, 1: 1-4, 2: 5-19, 3: >=20
                    let bucket = match pass_admits { 0 => 0, 1..=4 => 1, 5..=19 => 2, _ => 3 };
                    BURSTS[bucket].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if last_burst_dump.map_or(true, |p| t.duration_since(p) >= Duration::from_millis(250)) {
                        for (i, b) in BURSTS.iter().enumerate() {
                            eprintln!("PROF burst bucket{i}={} ({})", b.swap(0, std::sync::atomic::Ordering::Relaxed), ["0","1-4","5-19",">=20"][i]);
                        }
                        last_burst_dump = Some(t);
                    }
                }
                if enqueued_chunks >= chunk_count {
                    phase = SenderPhase::Drain;
                    progress.update(file_size, "draining", true);
                }
            }
            SenderPhase::Drain => {
                if session.core.queued_len() == 0
                    && session.core.retry_len() == 0
                    && session.pool.in_use() == 0
                {
                    let digest = match open_and_hash(&args.file) {
                        Ok(digest) => digest,
                        Err(error) => {
                            outcome = Outcome::Io(format!("digest: {error}"));
                            break;
                        }
                    };
                    let mut buffer = vec![0u8; codec::END_WIRE];
                    let written = codec::encode_end(transfer_id, chunk_count, &digest, &mut buffer)
                        .expect("end fits");
                    if let Err(err) = session.queue_bytes_ex(&buffer[..written], true) {
                        outcome = err;
                        break;
                    }
                    phase = SenderPhase::WaitingOk;
                    waiting_ok_since = Some(Instant::now());
                    progress.update(file_size, "waiting-ok", true);
                }
            }
            SenderPhase::WaitingOk => {
                if waiting_ok_since.is_some_and(|since| {
                    since.elapsed() >= Duration::from_secs(args.end_timeout_secs)
                }) {
                    outcome = Outcome::Unconfirmed;
                    break;
                }
            }
            SenderPhase::Done(done) => {
                outcome = done;
                break;
            }
        }
        // Busy-poll whenever the transfer is hot (streaming or frames in
        // flight): window releases arrive via ACKs and must be picked up
        // without sleep latency. Only a fully idle phase may sleep, and
        // only until the next event; sleeping while in flight would
        // serialize the loop on the scheduler (~100 us per round).
        if prof::enabled() && last_prof.elapsed() >= Duration::from_millis(250) {
            prof::dump("send");
            ack_gap_hist(None);
            eprintln!("PROF pacer interval={:?} next_send_ahead={:?}",
                pacer.interval(),
                next_send.saturating_duration_since(Instant::now()));
            last_prof = Instant::now();
        }
        let in_flight = session.core.retry_len() > 0
            || session.core.queued_len() > 0
            || session.pool.in_use() > 0;
        match sender_loop_sleep(matches!(phase, SenderPhase::Streaming) || in_flight) {
            Some(d) => std::thread::sleep(d),
            None => std::thread::yield_now(),
        }
    }

    progress.finish();
    let elapsed = started.elapsed().as_secs_f64();
    let transferred = if outcome.is_ok() {
        file_size
    } else {
        enqueued_chunks.min(chunk_count) * chunk_payload as u64
    };
    print_summary(
        args.common.json,
        "send",
        &name,
        &outcome,
        transferred.min(file_size),
        elapsed,
        &session.core.observability_stats(),
    );
    outcome.exit_code()
}

struct Active {
    transfer_id: u64,
    name: String,
    part_path: PathBuf,
    final_path: PathBuf,
    file: File,
    chunk_size: u64,
    file_size: u64,
    expected_count: u64,
    bitmap: Vec<u64>,
    received_bytes: u64,
    last_activity: Instant,
}

impl Active {
    fn mark_chunk(&mut self, index: u64, length: usize) -> bool {
        let word = (index / 64) as usize;
        let bit = 1u64 << (index % 64);
        if word >= self.bitmap.len() || self.bitmap[word] & bit != 0 {
            return false;
        }
        self.bitmap[word] |= bit;
        self.received_bytes += length as u64;
        true
    }
}

fn reply_bytes(kind: &str, transfer_id: u64, reason: FailReason) -> Vec<u8> {
    let mut buffer = vec![0u8; codec::FAIL_WIRE.max(codec::OK_WIRE)];
    let written = match kind {
        "ok" => codec::encode_ok(transfer_id, &mut buffer),
        _ => codec::encode_fail(transfer_id, reason, &mut buffer),
    }
    .expect("reply fits");
    buffer.truncate(written);
    buffer
}

fn run_recv(args: &RecvArgs) -> i32 {
    let mut session = match open_session(&args.common, 2) {
        Ok(session) => session,
        Err(outcome) => {
            eprintln!("carrot-sync: {}", outcome.label());
            return outcome.exit_code();
        }
    };
    if let Err(error) = fs::create_dir_all(&args.out) {
        eprintln!("carrot-sync: cannot create --out: {error}");
        return Outcome::Io(error.to_string()).exit_code();
    }
    let started = Instant::now();
    let mut active: Option<Active> = None;
    let mut progress: Option<Progress> = None;
    let mut last_prof = Instant::now();
    // END handling and diagnostics span loop iterations: the verdict waits
    // for late retransmissions after FT_END until the file is complete or
    // the grace period expires.
    let mut pending_end: Option<codec::End> = None;
    let mut end_deadline: Option<Instant> = None;
    let mut last_trace = Instant::now();
    let outcome;

    loop {
        // Pending actions recorded by the payload handler below; executed
        // after service() returns (the core must not be re-entered).
        let mut open_request: Option<(u64, String, u64, u32, u8)> = None;
        let mut refuse: Option<(u64, FailReason)> = None;
        let mut verdict: Option<(u64, bool, FailReason)> = None; // (id, ok, reason)

        let mut handler = |payload: &[u8]| {
            let decoded = match codec::decode(payload) {
                Ok(Some(message)) => message,
                // Foreign or malformed traffic: never starts a transfer.
                _ => return,
            };
            match decoded {
                Message::Start(start) => {
                    if active.is_some() {
                        // One active transfer per channel; re-START of the
                        // same transfer is idempotent, others are ignored
                        // until the active transfer completes (spec §2).
                        return;
                    }
                    open_request = Some((
                        start.transfer_id,
                        transfer::sanitize_name(start.name),
                        start.file_size,
                        start.chunk_size,
                        start.digest_alg,
                    ));
                }
                Message::Data {
                    transfer_id,
                    chunk_index,
                    bytes,
                } => {
                    let Some(state) = active.as_mut() else {
                        return;
                    };
                    if state.transfer_id != transfer_id || chunk_index >= state.expected_count {
                        return;
                    }
                    let offset = chunk_index * state.chunk_size;
                    let end = offset + bytes.len() as u64;
                    if end > state.file_size {
                        return;
                    }
                    // Always (re)write, duplicates included: same bytes at
                    // the same offset make duplicate chunks harmless
                    // (spec §4.4).
                    let _fresh = state.mark_chunk(chunk_index, bytes.len());
                    let _ = state.file.write_all_at(bytes, offset);
                    state.last_activity = Instant::now();
                }
                Message::End(end) => {
                    let Some(state) = active.as_mut() else {
                        return;
                    };
                    if state.transfer_id != end.transfer_id {
                        return;
                    }
                    state.last_activity = Instant::now();
                    if end.chunk_count != state.expected_count {
                        verdict = Some((end.transfer_id, false, FailReason::Verify));
                    } else {
                        // END marks the sender's last sequence number; under
                        // stale policy `All` a retransmission closing a
                        // declared hole can still arrive afterwards. Wait
                        // until every byte has landed, then verify, with a
                        // grace period bounding pathological stalls.
                        pending_end = Some(end);
                    }
                }
                Message::Ok { .. } | Message::Fail { .. } => {}
            }
        };
        let tsvc = Instant::now();
        let tsvc = Instant::now();
        let signals = match service(&mut session, &mut handler, &mut ControlGate::None) {
            Ok(signals) => {
                prof::add(10, tsvc);
                signals
            }
            Err(error) => {
                eprintln!("carrot-sync: {error}");
                outcome = Outcome::Io(error);
                break;
            }
        };
        session.pool.release_unused(&session.core);
        session.wire_pool.release_unused(&session.core);
        if std::env::var_os("SYNC_TRACE").is_some()
            && last_trace.elapsed() >= Duration::from_secs(1)
        {
            eprintln!(
                "TRACE wire_in={} wire_free={} pool_in={} retry_len={} queue_len={}",
                session.wire_pool.in_use(),
                session.wire_pool.free_len(),
                session.pool.in_use(),
                session.core.retry_len(),
                session.core.queued_len(),
            );
            last_trace = Instant::now();
        }
        // `ReceiverLiveness` is deliberately not consulted here: it tracks
        // feedback providers, and a data-only sender that announced
        // `ID_ESTABLISHED` joins the set without providing further
        // feedback. Sender aliveness on this side is the idle timer below
        // (spec §4: a stalled active transfer aborts after the idle budget).
        let _ = signals;

        if let Some((transfer_id, name, file_size, chunk_size, digest_alg)) = open_request {
            let part_path = args.out.join(format!("{name}.part"));
            let final_path = args.out.join(&name);
            let admission = transfer::admit(
                digest_alg,
                file_size,
                part_path.exists(),
                final_path.exists(),
                args.overwrite,
                (args.max_size > 0).then_some(args.max_size),
            );
            match admission.and_then(|_| {
                File::create(&part_path).map_err(|error| {
                    eprintln!(
                        "carrot-sync: cannot create {}: {error}",
                        part_path.display()
                    );
                    FailReason::Io
                })
            }) {
                Ok(file) => {
                    let expected_count =
                        transfer::expected_chunk_count(file_size, chunk_size as u64);
                    let bitmap = vec![0u64; (expected_count as usize).div_ceil(64).max(1)];
                    progress = Some(Progress::new("recv", name.clone(), Some(file_size)));
                    progress
                        .as_mut()
                        .expect("just set")
                        .update(0, "receiving", true);
                    active = Some(Active {
                        transfer_id,
                        name,
                        part_path,
                        final_path,
                        file,
                        chunk_size: chunk_size as u64,
                        file_size,
                        expected_count,
                        bitmap,
                        received_bytes: 0,
                        last_activity: Instant::now(),
                    });
                }
                Err(reason) => refuse = Some((transfer_id, reason)),
            }
        }
        if let Some((transfer_id, reason)) = refuse {
            // Refusal is terminal for this run: deliver the FT_FAIL reply
            // (retransmitted until the sender's core acknowledges it) and
            // exit with the refusal outcome.
            let reply = reply_bytes("fail", transfer_id, reason);
            let outcome = match progress.as_mut() {
                Some(progress) => {
                    session.deliver_reply(&reply, progress, args.common.strategy == "tx")
                }
                None => {
                    let mut sink = Progress::new("recv", String::new(), None);
                    session.deliver_reply(&reply, &mut sink, args.common.strategy == "tx")
                }
            };
            let final_outcome = if matches!(outcome, Outcome::Ok) {
                Outcome::Refused(reason)
            } else {
                outcome
            };
            print_summary(
                args.common.json,
                "recv",
                "",
                &final_outcome,
                0,
                started.elapsed().as_secs_f64(),
                &session.core.observability_stats(),
            );
            return final_outcome.exit_code();
        }
        if let Some(end) = pending_end {
            let deadline = end_deadline.get_or_insert_with(Instant::now);
            let complete = active
                .as_ref()
                .is_some_and(|state| state.received_bytes == state.file_size);
            if complete || deadline.elapsed() >= Duration::from_secs(15) {
                let ok = active
                    .as_ref()
                    .filter(|state| state.received_bytes == state.file_size)
                    .and_then(|state| File::open(&state.part_path).ok())
                    .and_then(|file| sha256::hash_reader(std::io::BufReader::new(file)).ok())
                    .is_some_and(|computed| computed == end.digest);
                verdict = Some((end.transfer_id, ok, FailReason::Verify));
            }
        }
        if let Some((transfer_id, ok, reason)) = verdict {
            let (reply, outcome) = if ok {
                let state = active.as_mut().expect("active on End");
                match fs::rename(&state.part_path, &state.final_path) {
                    Ok(()) => (reply_bytes("ok", transfer_id, reason), Outcome::Ok),
                    Err(error) => {
                        eprintln!("carrot-sync: rename failed: {error}");
                        (
                            reply_bytes("fail", transfer_id, FailReason::Io),
                            Outcome::Io(error.to_string()),
                        )
                    }
                }
            } else {
                // Keep the .part file for diagnosis (spec §4.3).
                (
                    reply_bytes("fail", transfer_id, reason),
                    Outcome::VerifyFailed,
                )
            };
            let delivered = {
                let mut sink = Progress::new("recv", String::new(), None);
                session.deliver_reply(
                    &reply,
                    progress.as_mut().unwrap_or(&mut sink),
                    args.common.strategy == "tx",
                )
            };
            let final_outcome = if !outcome.is_ok() { outcome } else { delivered };
            if let Some(state) = active.as_mut() {
                let _ = state.file.flush();
            }
            if let Some(progress) = progress.as_mut() {
                progress.finish();
            }
            let bytes = active
                .as_ref()
                .map(|state| state.received_bytes)
                .unwrap_or(0);
            print_summary(
                args.common.json,
                "recv",
                &active
                    .as_ref()
                    .map(|state| state.name.clone())
                    .unwrap_or_default(),
                &final_outcome,
                bytes,
                started.elapsed().as_secs_f64(),
                &session.core.observability_stats(),
            );
            return final_outcome.exit_code();
        }

        match &active {
            None => {
                if started.elapsed() >= Duration::from_secs(args.wait_secs) {
                    outcome = Outcome::Timeout;
                    break;
                }
            }
            Some(state) => {
                if let Some(progress) = progress.as_mut() {
                    progress.update(state.received_bytes, "receiving", false);
                }
                if state.last_activity.elapsed() >= Duration::from_secs(args.idle_timeout_secs) {
                    outcome = Outcome::Timeout;
                    break;
                }
            }
        }
        if prof::enabled() && last_prof.elapsed() >= Duration::from_millis(250) {
            prof::dump("recv");
            ack_gap_hist_data(None);
            last_prof = Instant::now();
        }
        // Busy-poll while a transfer is in flight (ACK turnaround latency
        // gates the sender's window); sleep while waiting for traffic.
        let transfer_hot = active.is_some() || signals.payload_received;
        match loop_sleep_us(if transfer_hot { 0 } else { 100 }) {
            Some(d) => std::thread::sleep(d),
            None if transfer_hot => std::thread::yield_now(),
            None => {}
        }
    }

    // Liveness on the receiver side is the idle timer above; if a tracked
    // sender event surfaced, honor it as an explicit stall.
    if let Some(progress) = progress.as_mut() {
        progress.finish();
    }
    let name = active.map(|state| state.name).unwrap_or_default();
    print_summary(
        args.common.json,
        "recv",
        &name,
        &outcome,
        0,
        started.elapsed().as_secs_f64(),
        &session.core.observability_stats(),
    );
    outcome.exit_code()
}

fn main() {
    let cli = Cli::parse();
    // The fixed-buffer core is several megabytes; run the transfer on a
    // thread with a stack that comfortably fits it.
    let worker = std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(move || match &cli.command {
            Command::Send(args) => run_send(args),
            Command::Recv(args) => run_recv(args),
        })
        .expect("spawn worker");
    let code = worker.join().unwrap_or(5);
    std::process::exit(code);
}
