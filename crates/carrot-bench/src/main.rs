use carrot_bench::metrics::{Metrics, Summary};
use carrot_bench::pool::PayloadPool;
use carrot_bench::profile::{
    AggregateStats, BenchMessage, MessageType, Operation, RttStats, TestSetup, AGGREGATE_STATS_LEN,
    HEADER_LEN, SETUP_LEN,
};
use carrot_bench::transport::{BenchTransport, ReceivedFrames};
use carrot_bench::Arena;
use carrot_core::config::{Config, ObservabilityStrategy, StaleDataPolicy};
use carrot_core::core::{Core, CoreError, CoreEvent};
use carrot_core::frame::{DiscoveryFrame, Frame};
use carrot_udp::{max_udp_payload_for_mtu, UdpTransport};
use clap::{Parser, ValueEnum};
use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// A maximum 32,767-frame gap needs 129 NACK events. Leave room for those
// reports plus pending deliveries and retry events during event draining.
const BENCH_MAX_EVENTS: usize = 1024;
type BenchCore<'a> = Core<'a, 64, 8, 128, 256, BENCH_MAX_EVENTS>;

fn suppress_loopback_frame(frame: Frame<'_>, participant_id: u16) -> bool {
    match frame {
        Frame::Data(data) => data.sender == participant_id,
        Frame::Discovery(discovery) => discovery.sender == participant_id,
        Frame::Ack(ack) => ack.receiver == participant_id && ack.origin != participant_id,
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Role {
    Server,
    Client,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Mode {
    Rx,
    Tx,
    Hybrid,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum TransportKind {
    Udp,
    CanFd,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum FeedbackArg {
    /// Unicast feedback when the reliable preset is active, group otherwise.
    Auto,
    Group,
    Unicast,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum OperationArg {
    Read,
    Echo,
    #[value(alias = "transmit")]
    Broadcast,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum StalePolicyArg {
    Drop,
    All,
    Latest,
}

#[derive(Debug, Parser)]
#[command(
    name = "carrot-bench",
    version,
    about = "Carrot performance benchmark CLI"
)]
struct Cli {
    #[arg(short = 's', long = "server", help = "Run as receiver/server")]
    server: bool,
    #[arg(short = 'c', long = "client", help = "Run as sender/client")]
    client: bool,
    #[arg(
        long,
        help_heading = "General",
        help = "Participant ID; omit for discovery negotiation"
    )]
    id: Option<u16>,
    #[arg(long, value_enum, default_value_t = TransportKind::Udp, help_heading = "Transport")]
    transport: TransportKind,
    #[arg(long, default_value = "239.255.0.42", help_heading = "Transport")]
    group: Ipv4Addr,
    #[arg(
        long,
        value_enum,
        default_value_t = FeedbackArg::Auto,
        help_heading = "Transport",
        help = "Feedback (ACK/NACK) addressing; auto means unicast under --reliable, group otherwise"
    )]
    feedback: FeedbackArg,
    #[arg(long, help_heading = "Transport")]
    interface: Option<Ipv4Addr>,
    #[arg(
        long,
        help_heading = "Transport",
        help = "Point-to-point channel to peer (address[:port], port defaults to --port); no multicast join, requires an explicit --id"
    )]
    peer: Option<String>,
    #[arg(
        long,
        default_value_t = 4_194_304,
        help_heading = "Transport",
        help = "Socket send/receive buffer request applied after bind (kernel caps apply)"
    )]
    socket_buffer: usize,
    #[arg(long, default_value_t = 45678, help_heading = "Transport")]
    port: u16,
    #[arg(long, value_enum, default_value_t = Mode::Rx, help_heading = "QoS")]
    mode: Mode,
    #[arg(long, value_enum, default_value_t = OperationArg::Read, help_heading = "Test", help = "START operation: read, echo, or broadcast")]
    operation: OperationArg,
    #[arg(
        long,
        help_heading = "Test",
        help = "Client duration; default 10; 0 means unlimited"
    )]
    duration_secs: Option<u64>,
    #[arg(
        long,
        help_heading = "Test",
        help = "Client DATA count for read/echo; alternative to duration"
    )]
    messages: Option<u64>,
    #[arg(long, default_value_t = 0, help_heading = "Test")]
    rate_messages_per_sec: u64,
    #[arg(long, default_value_t = 0.0, help_heading = "Test")]
    rate_megabits_per_sec: f64,
    #[arg(long, default_value_t = 1024, help_heading = "Test")]
    message_size: usize,
    #[arg(long, help_heading = "Test")]
    test_id: Option<u64>,
    #[arg(long, default_value_t = 1, help_heading = "Output")]
    stats_interval_secs: u64,
    #[arg(
        long,
        default_value_t = 0,
        help_heading = "Output",
        help = "Server lifetime timeout; 0 means indefinite"
    )]
    timeout_secs: u64,
    #[arg(
        long,
        default_value_t = 3,
        help_heading = "Output",
        help = "Client STATS collection timeout in seconds"
    )]
    stats_timeout_secs: u64,
    #[arg(
        long,
        default_value_t = 5,
        help_heading = "Output",
        help = "Number of STATS transmissions during teardown"
    )]
    stats_retries: u32,
    #[arg(
        long,
        default_value_t = 5,
        help_heading = "Test",
        help = "Number of START transmissions spaced by --start-retry-ms"
    )]
    start_retries: u32,
    #[arg(
        long,
        default_value_t = 20,
        help_heading = "Test",
        help = "START retransmission interval in milliseconds; spacing survives burst loss"
    )]
    start_retry_ms: u64,
    #[arg(
        long,
        default_value_t = 5,
        help_heading = "Output",
        help = "Number of STOP transmissions"
    )]
    stop_retries: u32,
    #[arg(
        long,
        default_value_t = 20,
        help_heading = "Output",
        help = "STOP retransmission interval in milliseconds"
    )]
    stop_retry_ms: u64,
    #[arg(long, default_value_t = 1500, help_heading = "Transport")]
    mtu: usize,
    #[arg(long, default_value_t = 64, help_heading = "Resources")]
    arena_mb: usize,
    #[arg(long, default_value_t = 64, help_heading = "Resources")]
    wire_arena_mb: usize,
    #[arg(
        long,
        help_heading = "QoS",
        help = "Enable retransmission independently of observability"
    )]
    retry: bool,
    #[arg(
        long,
        help_heading = "QoS",
        help = "Reliable preset: TX/hybrid + retry + retry-until-ACK + blocking backpressure"
    )]
    reliable: bool,
    #[arg(long, default_value_t = 8, help_heading = "QoS")]
    hybrid_ack_interval: u32,
    #[arg(long, default_value_t = 1_000_000, help_heading = "QoS")]
    latency_deadline_us: u32,
    #[arg(long, default_value_t = 3, help_heading = "QoS")]
    retries: u16,
    #[arg(long, default_value_t = 10_000, help_heading = "QoS")]
    retry_period_us: u32,
    #[arg(long, default_value_t = 8, help_heading = "QoS")]
    retry_window: u16,
    #[arg(long, default_value_t = 8, help_heading = "QoS")]
    reorder_window: u16,
    #[arg(long, default_value_t = 50_000, help_heading = "QoS")]
    reorder_timeout_us: u32,
    #[arg(long, default_value_t = 1_000_000, help_heading = "QoS")]
    message_timeout_us: u32,
    #[arg(long, value_enum, default_value_t = StalePolicyArg::Drop, help_heading = "QoS")]
    stale_policy: StalePolicyArg,
    #[arg(long, help_heading = "QoS")]
    clock_sync: bool,
    #[arg(long, help_heading = "QoS")]
    latency_metrics: bool,
    #[arg(
        long,
        help_heading = "QoS",
        help = "Verify DATA payload patterns; off by default for throughput"
    )]
    verify_pattern: bool,
    #[arg(long, default_value_t = 0, help_heading = "QoS")]
    queue_capacity: u32,
    #[arg(long, default_value_t = 0, help_heading = "QoS")]
    reassembly_buffer_size: u32,
    #[arg(long, default_value_t = 0, help_heading = "QoS")]
    max_frame_size: u32,
    #[arg(long, help_heading = "Transport")]
    no_batch: bool,
    #[arg(long, help_heading = "QoS")]
    no_sync: bool,
    #[arg(long, help_heading = "Transport")]
    loopback: bool,
    #[arg(long, help_heading = "Output")]
    json: bool,
}

impl Cli {
    fn role(&self) -> Result<Role, String> {
        match (self.server, self.client) {
            (true, false) => Ok(Role::Server),
            (false, true) => Ok(Role::Client),
            _ => Err("specify exactly one of -s/--server or -c/--client".to_string()),
        }
    }
}

struct ReceiverState {
    metrics: Metrics,
    test_id: Option<u64>,
    started: Instant,
    test_active: bool,
    header_printed: bool,
    operation: Operation,
    setup: TestSetup,
    current_sender: u16,
    participant_id: u16,
    /// Feedback addressing policy follows the START's reliable preset.
    auto_feedback: bool,
    pending_echoes: Vec<(u64, u64, Vec<u8>)>,
    broadcast_next_sequence: u64,
    broadcast_next_send: Option<Instant>,
    suppress_self_discovery: bool,
    setup_dirty: bool,
    last_stop: Option<(u64, Instant)>,
}

impl ReceiverState {
    fn new(clock_sync: bool) -> Self {
        let mut metrics = Metrics::new(clock_sync);
        metrics.server_mode = true;
        Self {
            metrics,
            test_id: None,
            started: Instant::now(),
            test_active: false,
            header_printed: false,
            operation: Operation::Read,
            setup: TestSetup::default(),
            current_sender: 0,
            participant_id: 1,
            auto_feedback: false,
            pending_echoes: Vec::new(),
            broadcast_next_sequence: 0,
            broadcast_next_send: None,
            suppress_self_discovery: false,
            setup_dirty: false,
            last_stop: None,
        }
    }

    fn ensure_test_started(&mut self, test_id: u64) {
        if self.test_id.is_none() {
            self.test_id = Some(test_id);
            self.test_active = true;
            self.header_printed = false;
            self.started = Instant::now();
            let server_mode = self.metrics.server_mode;
            let verify_pattern = self.metrics.verify_pattern;
            self.metrics = Metrics::new(self.metrics.clock_sync);
            self.metrics.server_mode = server_mode;
            self.metrics.verify_pattern = verify_pattern;
            self.operation = Operation::Read;
            self.setup = TestSetup::default();
        }
    }

    fn should_print_header(&self) -> bool {
        self.test_active && !self.header_printed
    }

    fn mark_header_printed(&mut self) {
        self.header_printed = true;
    }

    fn should_print_periodic_row(&self, interval_elapsed: bool) -> bool {
        self.test_active && interval_elapsed
    }

    fn finish_test(&mut self) {
        self.test_active = false;
        self.test_id = None;
        self.header_printed = false;
        let server_mode = self.metrics.server_mode;
        let verify_pattern = self.metrics.verify_pattern;
        self.metrics = Metrics::new(self.metrics.clock_sync);
        self.metrics.server_mode = server_mode;
        self.metrics.verify_pattern = verify_pattern;
        self.operation = Operation::Read;
        self.setup = TestSetup::default();
        self.broadcast_next_sequence = 0;
        self.broadcast_next_send = None;
        self.setup_dirty = false;
        self.started = Instant::now();
    }

    fn handle_payload(&mut self, payload: &[u8], rx_ns: u64, origin_ns: u64) {
        let (message, _) = match BenchMessage::decode(payload) {
            Ok(decoded) => decoded,
            Err(_) => {
                self.metrics.invalid_messages += 1;
                return;
            }
        };
        if matches!(message.message_type, MessageType::Stats | MessageType::Echo) {
            return;
        }
        if message.message_type == MessageType::Stop
            && self.metrics.start_missing
            && self.metrics.messages_received == 0
        {
            self.metrics.orphan_messages += 1;
            return;
        }
        if message.message_type == MessageType::Stop {
            if self.test_id.is_none() {
                if let Some((test_id, at)) = self.last_stop {
                    if test_id == message.test_id && at.elapsed() < Duration::from_millis(200) {
                        return;
                    }
                }
            }
            self.last_stop = Some((message.test_id, Instant::now()));
        }
        let starts_new_test = self.test_id != Some(message.test_id) || !self.test_active;
        let first_message = self.test_id.is_none();
        self.ensure_test_started(message.test_id);
        if message.message_type == MessageType::Start {
            if message.payload.is_empty() {
                self.operation = Operation::Read;
                self.setup = TestSetup::default();
                self.setup_dirty = true;
            } else {
                match TestSetup::decode(message.payload) {
                    Ok((setup, _)) => {
                        self.operation = setup.operation;
                        self.setup = setup;
                        self.setup_dirty = true;
                        if starts_new_test {
                            self.broadcast_next_sequence = 0;
                            self.broadcast_next_send = Some(Instant::now());
                        }
                    }
                    Err(_) => {
                        self.metrics.invalid_messages += 1;
                        return;
                    }
                }
            }
        }
        if let Some(test_id) = self.test_id {
            if message.test_id != test_id {
                self.metrics.other_test_messages += 1;
                return;
            }
            if first_message && message.message_type == MessageType::Data {
                self.metrics.orphan_messages += 1;
            }
        }
        match message.message_type {
            MessageType::Start | MessageType::Stop => {
                self.metrics.record_control(&message);
            }
            MessageType::Data => {
                self.metrics
                    .record_data_from(self.current_sender, &message, rx_ns, origin_ns);
                if self.operation == Operation::Echo {
                    let echo = BenchMessage {
                        message_type: MessageType::Echo,
                        test_id: message.test_id,
                        message_sequence: message.message_sequence,
                        payload: message.payload,
                        total_messages: 0,
                        total_bytes: 0,
                    };
                    let mut bytes = vec![0u8; echo.wire_len()];
                    echo.encode_into(&mut bytes).expect("echo encoding failed");
                    self.pending_echoes
                        .push((message.test_id, message.message_sequence, bytes));
                }
            }
            MessageType::Echo => {
                if let Some(original) = self
                    .metrics
                    .original_send_times
                    .get(&(message.test_id, message.message_sequence))
                    .copied()
                {
                    if rx_ns >= original {
                        self.metrics
                            .rtt_samples
                            .entry(self.current_sender)
                            .or_default()
                            .push((rx_ns - original) / 1000);
                    } else {
                        self.metrics.latency_invalid += 1;
                    }
                } else {
                    self.metrics.latency_invalid += 1;
                }
            }
            MessageType::Stats => {
                if let Ok((stats, _)) = AggregateStats::decode(message.payload) {
                    self.metrics.aggregate = Some(stats);
                }
            }
        }
    }
}

enum Endpoint<'b> {
    Client(&'b mut Metrics),
    Server(&'b mut ReceiverState),
}

impl Endpoint<'_> {
    fn metrics(&mut self) -> &mut Metrics {
        match self {
            Self::Client(metrics) => metrics,
            Self::Server(state) => &mut state.metrics,
        }
    }
}

fn unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

fn messages_per_second(cli: &Cli) -> Result<Option<f64>, String> {
    if cli.rate_messages_per_sec > 0 && cli.rate_megabits_per_sec > 0.0 {
        return Err(
            "use either --rate-messages-per-sec or --rate-megabits-per-sec, not both".into(),
        );
    }
    if !cli.rate_megabits_per_sec.is_finite() || cli.rate_megabits_per_sec < 0.0 {
        return Err("rate must be a finite, nonnegative number".into());
    }
    if cli.rate_megabits_per_sec > 0.0 {
        return Ok(Some(
            cli.rate_megabits_per_sec * 1_000_000.0 / (cli.message_size as f64 * 8.0),
        ));
    }
    if cli.rate_messages_per_sec > 0 {
        return Ok(Some(cli.rate_messages_per_sec as f64));
    }
    Ok(None)
}

fn test_setup(cli: &Cli) -> Result<TestSetup, String> {
    if cli.clock_sync && cli.no_sync {
        return Err("use either --clock-sync or --no-sync, not both".into());
    }
    if cli.rate_messages_per_sec > 0 && cli.rate_megabits_per_sec > 0.0 {
        return Err(
            "use either --rate-messages-per-sec or --rate-megabits-per-sec, not both".into(),
        );
    }
    if !cli.rate_megabits_per_sec.is_finite() || cli.rate_megabits_per_sec < 0.0 {
        return Err("rate must be a finite, nonnegative number".into());
    }
    let duration = cli.duration_secs.unwrap_or(10);
    let duration_secs =
        u32::try_from(duration).map_err(|_| "duration exceeds the setup u32 limit")?;
    let message_size =
        u32::try_from(cli.message_size).map_err(|_| "message size exceeds the setup u32 limit")?;
    let rate_messages_per_sec = u32::try_from(cli.rate_messages_per_sec)
        .map_err(|_| "message rate exceeds the setup u32 limit")?;
    let setup = TestSetup {
        operation: match cli.operation {
            OperationArg::Read => Operation::Read,
            OperationArg::Echo => Operation::Echo,
            OperationArg::Broadcast => Operation::Broadcast,
        },
        strategy: match cli.mode {
            Mode::Rx => ObservabilityStrategy::Rx,
            Mode::Tx => ObservabilityStrategy::Tx,
            Mode::Hybrid => ObservabilityStrategy::Hybrid,
        },
        stale_policy: match cli.stale_policy {
            StalePolicyArg::Drop => StaleDataPolicy::Drop,
            StalePolicyArg::All => StaleDataPolicy::All,
            StalePolicyArg::Latest => StaleDataPolicy::Latest,
        },
        duration_secs,
        message_count: cli.messages.unwrap_or(0),
        message_size,
        rate_messages_per_sec,
        rate_megabits_per_sec_x1000: (cli.rate_megabits_per_sec * 1000.0) as u64,
        hybrid_ack_interval: cli.hybrid_ack_interval,
        latency_deadline_us: cli.latency_deadline_us,
        total_retries: cli.retries,
        retry_window: cli.retry_window,
        reorder_window: cli.reorder_window,
        retry_period_us: cli.retry_period_us,
        reorder_timeout_us: cli.reorder_timeout_us,
        message_timeout_us: cli.message_timeout_us,
        queue_capacity: cli.queue_capacity,
        reassembly_buffer_size: cli.reassembly_buffer_size,
        max_frame_size: cli.max_frame_size,
        retry_enabled: cli.retry || cli.reliable,
        reliable: cli.reliable,
        clock_sync: cli.clock_sync && !cli.no_sync,
        latency_metrics: cli.latency_metrics,
        initial_wrapped: false,
        dynamic_discovery: cli.id.is_none(),
    };
    Ok(setup)
}

fn config_from_setup(
    setup: &TestSetup,
    participant_id: u16,
    max_payload: usize,
) -> Result<Config, String> {
    let mut config = Config::new(participant_id);
    config.strategy = setup.strategy;
    config.stale_policy = setup.stale_policy;
    config.latency_deadline_us = setup.latency_deadline_us;
    config.retry_period_us = setup.retry_period_us;
    config.total_retries = setup.total_retries;
    config.hybrid_ack_interval = setup.hybrid_ack_interval;
    config.retry_window = setup.retry_window as usize;
    config.reorder_window = setup.reorder_window as usize;
    config.reorder_timeout_us = setup.reorder_timeout_us;
    config.message_timeout_us = setup.message_timeout_us;
    config.clock_sync = setup.clock_sync;
    config.latency_metrics = setup.latency_metrics;
    config.retry_enabled = setup.retry_enabled;
    config.reliable = setup.reliable;
    config.dynamic_discovery = setup.dynamic_discovery;
    if setup.queue_capacity != 0 {
        config.queue_capacity = setup.queue_capacity as usize;
    }
    if setup.reassembly_buffer_size != 0 {
        config.reassembly_buffer_size = setup.reassembly_buffer_size as usize;
    }
    config.max_frame_size = if setup.max_frame_size == 0 {
        max_payload
    } else {
        (setup.max_frame_size as usize).min(max_payload)
    };
    Ok(config)
}

fn make_config(cli: &Cli, participant_id: u16, max_payload: usize) -> Result<Config, String> {
    config_from_setup(&test_setup(cli)?, participant_id, max_payload)
}

fn encode_to_arena(arena: &mut Arena, message: &BenchMessage<'_>) -> Result<&'static [u8], String> {
    let output = arena
        .alloc(message.wire_len())
        .map_err(|_| "benchmark arena is full".to_string())?;
    let written = message
        .encode_into(output)
        .map_err(|error| error.to_string())?;
    Ok(&output[..written])
}

fn encode_to_pool(
    pool: &mut PayloadPool,
    message: &BenchMessage<'_>,
) -> Result<&'static [u8], String> {
    let output = pool
        .alloc()
        .map_err(|_| "payload pool is full".to_string())?;
    let written = message
        .encode_into(output)
        .map_err(|error| error.to_string())?;
    Ok(&output[..written])
}

fn is_stats_payload(payload: &[u8]) -> bool {
    BenchMessage::decode(payload)
        .map(|(message, _)| message.message_type == MessageType::Stats)
        .unwrap_or(false)
}

fn is_start_payload(payload: &[u8]) -> bool {
    BenchMessage::decode(payload)
        .map(|(message, _)| message.message_type == MessageType::Start)
        .unwrap_or(false)
}

fn datagram_contains_start<'a>(
    transport: &dyn BenchTransport,
    bytes: &'a [u8],
    frames: &mut [Frame<'a>; 64],
) -> Result<bool, String> {
    let received = transport.decode_datagram(bytes, frames)?;
    Ok(received.frames.iter().copied().any(|frame| match frame {
        Frame::Data(data) => is_start_payload(data.payload),
        _ => false,
    }))
}

fn record_client_stats(
    sender: u16,
    payload: &[u8],
    rx_ns: u64,
    origin_ns: u64,
    metrics: &mut Metrics,
) {
    if let Ok((message, _)) = BenchMessage::decode(payload) {
        match message.message_type {
            MessageType::Data => {
                if metrics.client_broadcast {
                    metrics.observed_senders.insert(sender);
                    metrics.record_data_from(sender, &message, rx_ns, origin_ns);
                }
            }
            MessageType::Stats => {
                if let Ok((stats, _)) = AggregateStats::decode(message.payload) {
                    if metrics.client_broadcast || metrics.client_echo {
                        metrics.expected_messages = Some(
                            metrics
                                .expected_messages
                                .unwrap_or(0)
                                .max(stats.total_messages),
                        );
                    }
                    metrics.aggregate = Some(stats);
                    metrics.aggregates.insert(sender, stats);
                } else {
                    metrics.invalid_messages += 1;
                }
            }
            MessageType::Echo => {
                metrics.observed_senders.insert(sender);
                if metrics.client_echo {
                    metrics.record_echo(sender, &message, rx_ns);
                }
                if let Some(original) = metrics
                    .original_send_times
                    .remove(&(message.test_id, message.message_sequence))
                {
                    if rx_ns >= original {
                        metrics
                            .rtt_samples
                            .entry(sender)
                            .or_default()
                            .push((rx_ns - original) / 1000);
                    } else {
                        metrics.latency_invalid += 1;
                    }
                } else {
                    metrics.latency_invalid += 1;
                }
            }
            _ => {}
        }
    } else {
        metrics.invalid_messages += 1;
    }
}

fn drain_sender_events(
    core: &mut BenchCore<'_>,
    transport: &dyn BenchTransport,
    out: &mut [u8],
    metrics: &mut Metrics,
) -> Result<(), String> {
    let mut outgoing = [Frame::default(); 64];
    let mut outgoing_len = 0usize;
    while let Some(event) = core.poll_event() {
        match event {
            CoreEvent::Send(frame) => {
                if outgoing_len == outgoing.len() {
                    transport
                        .send_frames_routed(&outgoing[..outgoing_len], out)
                        .map_err(|error| error.to_string())?;
                    outgoing_len = 0;
                }
                outgoing[outgoing_len] = frame;
                outgoing_len += 1;
            }
            CoreEvent::Delivered(message) => {
                metrics.record_delivered(
                    message.sender,
                    message.first_sequence,
                    message.last_sequence,
                );
                record_client_stats(
                    message.sender,
                    message.payload,
                    message.rx_ns,
                    message.origin_ns,
                    metrics,
                );
                if is_stats_payload(message.payload) {
                    core.flush_hybrid_acks()
                        .map_err(|error| error.to_string())?;
                }
            }
            CoreEvent::DeliveredOwned(message) => {
                metrics.record_delivered(
                    message.sender,
                    message.first_sequence,
                    message.last_sequence,
                );
                record_client_stats(
                    message.sender,
                    message.payload(),
                    message.rx_ns,
                    message.origin_ns,
                    metrics,
                );
                if is_stats_payload(message.payload()) {
                    core.flush_hybrid_acks()
                        .map_err(|error| error.to_string())?;
                }
            }
            CoreEvent::Gap {
                origin,
                first_missing,
                count,
            } => metrics.record_gap(origin, first_missing, count),
            CoreEvent::RetryExhausted { sender, sequence } => {
                metrics.retry_exhausted += 1;
                if metrics.retry_exhausted <= 8 {
                    eprintln!("carrot: retry exhausted for sender {sender} sequence {sequence}; dropping frame and continuing");
                }
            }
            CoreEvent::DiscoveryObserved(_) => {}
            CoreEvent::ReceiverLiveness { receiver, .. } => {
                eprintln!("carrot: reliable receiver {receiver} is silent; guarantee weakened until it returns or is dropped");
            }
            CoreEvent::RebindNeeded => {
                eprintln!(
                    "carrot: participant ID conflict backoff expired; a new candidate ID is needed"
                );
            }
            CoreEvent::Error { reason, .. } => {
                metrics.core_errors += 1;
                if metrics.core_errors <= 8 {
                    eprintln!("carrot core error: reason {reason}");
                }
            }
        }
    }
    if outgoing_len > 0 {
        transport
            .send_frames_routed(&outgoing[..outgoing_len], out)
            .map_err(|error| error.to_string())?;
    }
    metrics.update_observability(core.observability_stats());
    Ok(())
}

/// A datagram decode failure before any valid datagram, or any
/// `BATCH_MODE` mismatch, is an explicit configuration error: exit with a
/// hint. Other decode failures mid-stream are logged and skipped, never
/// fatal (spec conformance item).
static FIRST_DATAGRAM: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

fn note_decode_error(error: String) -> Option<String> {
    let was_first = FIRST_DATAGRAM.fetch_and(false, std::sync::atomic::Ordering::Relaxed);
    if error.starts_with("Io(") {
        // Socket-level failures are fatal, but they are not batch hints.
        return Some(format!("socket error: {error}"));
    }
    if was_first || error.contains("BatchModeMismatch") {
        Some(format!(
            "datagram decode failed{maybe_first}; hint: both endpoints must use the same --no-batch flag ({error})",
            maybe_first = if was_first { " before any valid datagram" } else { " with a batch-mode mismatch" }
        ))
    } else {
        eprintln!("carrot: skipping undecodable datagram: {error}");
        None
    }
}

fn receive_persistent<'frames, 'payload>(
    core: &BenchCore<'_>,
    transport: &dyn BenchTransport,
    raw_wire: &mut [u8],
    wire_pool: &mut PayloadPool,
    frames_out: &'frames mut [Frame<'payload>],
) -> Result<Option<ReceivedFrames<'frames, 'payload>>, String> {
    transport.set_nonblocking(true)?;
    let received = transport.receive_datagram(raw_wire);
    let reset = transport.set_nonblocking(false);
    let datagram = received?;
    reset?;
    let Some(datagram) = datagram else {
        return Ok(None);
    };
    frames_out.fill(Frame::default());
    wire_pool.release_unused(core);
    let rx_ns = datagram.rx_ns;
    let wire = wire_pool
        .alloc()
        .map_err(|_| "wire pool is full".to_string())?;
    let wire_len = datagram.bytes.len();
    wire[..wire_len].copy_from_slice(datagram.bytes);
    let mut received = transport.decode_datagram(&wire[..wire_len], frames_out)?;
    FIRST_DATAGRAM.store(false, std::sync::atomic::Ordering::Relaxed);
    received.rx_ns = rx_ns;
    Ok(Some(received))
}

fn receive_persistent_bytes<'frames, 'payload>(
    core: &BenchCore<'_>,
    transport: &dyn BenchTransport,
    wire_pool: &mut PayloadPool,
    frames_out: &'frames mut [Frame<'payload>; 64],
    bytes: &[u8],
    rx_ns: u64,
) -> Result<ReceivedFrames<'frames, 'payload>, String> {
    wire_pool.release_unused(core);
    let wire = wire_pool
        .alloc()
        .map_err(|_| "wire pool is full".to_string())?;
    if bytes.len() > wire.len() {
        return Err("pending datagram exceeds wire pool slot".to_string());
    }
    wire[..bytes.len()].copy_from_slice(bytes);
    let mut received = transport.decode_datagram(&wire[..bytes.len()], frames_out)?;
    received.rx_ns = rx_ns;
    Ok(received)
}

fn poll_sender<'a>(
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    out: &mut [u8],
    metrics: &mut Metrics,
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
) -> Result<(), String> {
    for _ in 0..256 {
        let received = match receive_persistent(core, transport, out, wire_arena, frames) {
            Ok(received) => received,
            Err(error) => match note_decode_error(error) {
                Some(fatal) => return Err(fatal),
                None => None,
            },
        };
        let Some(received) = received else {
            break;
        };
        let rx_ns = received.rx_ns;
        for _ in 0..received.semantic_errors {
            core.note_frame_parse_error()
                .map_err(|error| error.to_string())?;
        }
        for frame in received.frames.iter().copied() {
            if metrics.suppress_self_discovery
                && suppress_loopback_frame(frame, core.config().participant_id)
            {
                continue;
            }
            core.receive_frame(frame, rx_ns)
                .map_err(|error| error.to_string())?;
            drain_sender_events(core, transport, out, metrics)?;
        }
    }
    drain_sender_events(core, transport, out, metrics)
}

fn poll_endpoint<'a>(
    endpoint: &mut Endpoint<'_>,
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    out: &mut [u8],
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
) -> Result<(), String> {
    match endpoint {
        Endpoint::Client(metrics) => poll_sender(core, transport, out, metrics, frames, wire_arena),
        Endpoint::Server(state) => {
            poll_receiver(core, transport, out, frames, wire_arena, state)?;
            Ok(())
        }
    }
}

fn apply_flow_control<'a>(
    endpoint: &mut Endpoint<'_>,
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    out: &mut [u8],
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
) -> Result<bool, String> {
    // RX retry is a bounded best-effort cache, not ACK-driven flow control.
    if !core.config().retry_enabled() || core.config().strategy == ObservabilityStrategy::Rx {
        return Ok(true);
    }
    let reliable = core.config().reliable;
    let mut attempts = 0;
    loop {
        if core.retry_len() < core.config().retry_window {
            return Ok(true);
        }
        core.poll(unix_ns()).map_err(|error| error.to_string())?;
        let previous_retry_len = core.retry_len();
        flush_core(core, transport, out, endpoint.metrics())?;
        poll_endpoint(endpoint, core, transport, out, frames, wire_arena)?;
        attempts += 1;
        if !reliable && attempts >= 1000 {
            return Ok(false);
        }
        if core.retry_len() == previous_retry_len {
            // Spin for ACK arrivals; a 1 ms sleep would pace the reliable
            // window on scheduler latency instead of feedback.
            std::thread::yield_now();
        } else {
            std::thread::yield_now();
        }
    }
}

fn note_backpressure_drop(metrics: &mut Metrics, message: &BenchMessage<'_>) {
    metrics.backpressure_dropped += 1;
    if matches!(message.message_type, MessageType::Data | MessageType::Echo) {
        metrics.data_backpressure_dropped += 1;
    }
}

#[allow(clippy::too_many_arguments)]
fn queue_message_with_backpressure<'a>(
    endpoint: &mut Endpoint<'_>,
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    arena: &mut Arena,
    out: &mut [u8],
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
    origin_ns: u64,
    message: &BenchMessage<'_>,
    mut pool: Option<&mut PayloadPool>,
) -> Result<(), String> {
    if let Some(pool) = &mut pool {
        pool.release_unused(core);
    }
    if !apply_flow_control(endpoint, core, transport, out, frames, wire_arena)? {
        note_backpressure_drop(endpoint.metrics(), message);
        return Ok(());
    }
    let reliable = core.config().reliable;
    let retry_enabled = core.config().retry_enabled();
    let max_attempts = if retry_enabled { 1000 } else { 16 };
    let payload = if let Some(pool) = pool {
        let mut attempts = 0;
        let payload = loop {
            match encode_to_pool(pool, message) {
                Ok(payload) => break payload,
                Err(_) => {
                    core.poll(unix_ns()).map_err(|error| error.to_string())?;
                    pool.release_unused(core);
                    flush_core(core, transport, out, endpoint.metrics())?;
                    poll_endpoint(endpoint, core, transport, out, frames, wire_arena)?;
                    attempts += 1;
                    if !reliable && attempts >= max_attempts {
                        note_backpressure_drop(endpoint.metrics(), message);
                        return Ok(());
                    }
                    std::thread::yield_now();
                }
            }
        };
        payload
    } else {
        encode_to_arena(arena, message)?
    };
    let mut attempts = 0;
    loop {
        match core.queue_message_with_tracking(
            payload,
            origin_ns,
            matches!(message.message_type, MessageType::Data | MessageType::Echo),
        ) {
            Ok(()) => return Ok(()),
            Err(CoreError::QueueFull) => {
                // A full transmit queue is a flush opportunity, not a reason
                // to throttle an otherwise unthrottled benchmark.
                flush_core(core, transport, out, endpoint.metrics())?;
                poll_endpoint(endpoint, core, transport, out, frames, wire_arena)?;
            }
            Err(CoreError::RetryWindowFull) => {
                core.poll(unix_ns()).map_err(|error| error.to_string())?;
                flush_core(core, transport, out, endpoint.metrics())?;
                let previous_retry_len = core.retry_len();
                poll_endpoint(endpoint, core, transport, out, frames, wire_arena)?;
                if core.retry_len() == previous_retry_len {
                    // Spin for ACK-driven release; sleeping 1 ms would pace
                    // the reliable window on scheduler latency.
                    std::thread::yield_now();
                } else {
                    std::thread::yield_now();
                }
            }
            Err(error) => return Err(error.to_string()),
        }
        attempts += 1;
        if !reliable && attempts >= max_attempts {
            note_backpressure_drop(endpoint.metrics(), message);
            return Ok(());
        }
    }
}

fn flush_core(
    core: &mut BenchCore<'_>,
    transport: &dyn BenchTransport,
    out: &mut [u8],
    metrics: &mut Metrics,
) -> Result<(), String> {
    flush_core_destination(core, transport, out, metrics, None)
}

/// `destination` overrides group addressing for the queued batch (unicast
/// control teardown, e.g. STATS to the client when feedback runs unicast).
fn flush_core_destination(
    core: &mut BenchCore<'_>,
    transport: &dyn BenchTransport,
    out: &mut [u8],
    metrics: &mut Metrics,
    destination: Option<SocketAddr>,
) -> Result<(), String> {
    let mut frames = [Frame::default(); 64];
    let status = core.flush(&mut frames).map_err(|error| error.to_string())?;
    if status.sent > 0 {
        let mut attempts = 0;
        loop {
            let result = match destination {
                Some(destination) => {
                    transport.send_frames_to(&frames[..status.sent], destination, out)
                }
                None => transport.send_frames(&frames[..status.sent], out),
            };
            match result {
                Ok(_) => break,
                Err(error) if error.contains("WouldBlock") => {
                    attempts += 1;
                    if attempts >= 1000 {
                        return Err(error);
                    }
                    std::thread::yield_now();
                }
                Err(error) => return Err(error),
            }
        }
    }
    drain_sender_events(core, transport, out, metrics)
}

fn setup_message(
    cli: &Cli,
    test_id: u64,
    expected_messages: u32,
    expected_bytes: u64,
    arena: &mut Arena,
) -> Result<BenchMessage<'static>, String> {
    let setup = test_setup(cli)?;
    let bytes = arena
        .alloc(SETUP_LEN)
        .map_err(|_| "benchmark arena is full".to_string())?;
    let written = setup
        .encode_into(bytes)
        .map_err(|error| error.to_string())?;
    Ok(BenchMessage {
        message_type: MessageType::Start,
        test_id,
        message_sequence: 0,
        payload: &bytes[..written],
        total_messages: expected_messages,
        total_bytes: expected_bytes,
    })
}

#[allow(clippy::too_many_arguments)]
fn send_control<'a>(
    endpoint: &mut Endpoint<'_>,
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    arena: &mut Arena,
    out: &mut [u8],
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
    origin_ns: u64,
    message: &BenchMessage<'_>,
    unicast_to: Option<u16>,
) -> Result<(), String> {
    if matches!(message.message_type, MessageType::Stop | MessageType::Stats) {
        core.flush_hybrid_acks()
            .map_err(|error| error.to_string())?;
    }
    // Unicast control teardown (spec: STATS additionally uses unicast
    // addressing when the transport uses unicast feedback).
    let destination = unicast_to
        .filter(|_| transport.feedback_unicast())
        .and_then(|participant| transport.feedback_address(participant));
    queue_message_with_backpressure(
        endpoint, core, transport, arena, out, frames, wire_arena, origin_ns, message, None,
    )?;
    flush_core_destination(core, transport, out, endpoint.metrics(), destination)
}

#[allow(clippy::too_many_arguments)]
fn send_pending_echoes<'a>(
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    arena: &mut Arena,
    out: &mut [u8],
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
    state: &mut ReceiverState,
    pool: &mut PayloadPool,
) -> Result<(), String> {
    let echoes = std::mem::take(&mut state.pending_echoes);
    for (test_id, sequence, bytes) in echoes {
        let echo = BenchMessage {
            message_type: MessageType::Echo,
            test_id,
            message_sequence: sequence,
            payload: &bytes,
            total_messages: 0,
            total_bytes: 0,
        };
        queue_message_with_backpressure(
            &mut Endpoint::Server(state),
            core,
            transport,
            arena,
            out,
            frames,
            wire_arena,
            unix_ns(),
            &echo,
            Some(pool),
        )?;
        flush_core(core, transport, out, &mut state.metrics)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn poll_receiver<'a>(
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    out: &mut [u8],
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
    state: &mut ReceiverState,
) -> Result<bool, String> {
    let received = match receive_persistent(core, transport, out, wire_arena, frames) {
        Ok(received) => received,
        Err(error) => match note_decode_error(error) {
            Some(fatal) => return Err(fatal),
            None => None,
        },
    };
    let Some(received) = received else {
        return Ok(false);
    };
    let rx_ns = received.rx_ns;
    for _ in 0..received.semantic_errors {
        core.note_frame_parse_error()
            .map_err(|error| error.to_string())?;
    }
    for frame in received.frames.iter().copied() {
        if state.suppress_self_discovery && suppress_loopback_frame(frame, state.participant_id) {
            continue;
        }
        core.receive_frame(frame, rx_ns)
            .map_err(|error| error.to_string())?;
        drain_receiver_events(core, transport, out, state)?;
        if state.setup_dirty {
            let config = config_from_setup(
                &state.setup,
                state.participant_id,
                core.config().max_frame_size,
            )?;
            core.update_config(config)
                .map_err(|error| error.to_string())?;
            state.setup_dirty = false;
        }
    }
    Ok(true)
}

fn collect_acks<'a>(
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    out: &mut [u8],
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
    state: &mut ReceiverState,
    duration: Duration,
) -> Result<(), String> {
    if core.config().reliable {
        // Reliable teardown is also no-silent-loss: wait for ACK-driven
        // retransmission state to drain instead of reporting transient loss.
        while core.retry_len() > 0 {
            core.poll(unix_ns()).map_err(|error| error.to_string())?;
            drain_receiver_events(core, transport, out, state)?;
            if !poll_receiver(core, transport, out, frames, wire_arena, state)? {
                std::thread::yield_now();
            }
        }
        return Ok(());
    }
    let deadline = Instant::now() + duration;
    let track_acks = core.config().strategy != carrot_core::config::ObservabilityStrategy::Rx;
    while Instant::now() < deadline && (track_acks || core.retry_len() > 0) {
        if !poll_receiver(core, transport, out, frames, wire_arena, state)? {
            std::thread::yield_now();
        }
    }
    Ok(())
}

fn drain_receiver_events(
    core: &mut BenchCore<'_>,
    transport: &dyn BenchTransport,
    out: &mut [u8],
    state: &mut ReceiverState,
) -> Result<(), String> {
    let mut outgoing = [Frame::default(); 64];
    let mut outgoing_len = 0usize;
    while let Some(event) = core.poll_event() {
        match event {
            CoreEvent::Send(frame) => {
                if outgoing_len == outgoing.len() {
                    transport
                        .send_frames_routed(&outgoing[..outgoing_len], out)
                        .map_err(|error| error.to_string())?;
                    outgoing_len = 0;
                }
                outgoing[outgoing_len] = frame;
                outgoing_len += 1;
            }
            CoreEvent::Delivered(message) => {
                state.metrics.record_delivered(
                    message.sender,
                    message.first_sequence,
                    message.last_sequence,
                );
                state.current_sender = message.sender;
                state.handle_payload(message.payload, message.rx_ns, message.origin_ns);
            }
            CoreEvent::DeliveredOwned(message) => {
                state.metrics.record_delivered(
                    message.sender,
                    message.first_sequence,
                    message.last_sequence,
                );
                state.current_sender = message.sender;
                state.handle_payload(message.payload(), message.rx_ns, message.origin_ns);
            }
            CoreEvent::Gap {
                origin,
                first_missing,
                count,
            } => state.metrics.record_gap(origin, first_missing, count),
            CoreEvent::RetryExhausted { sender, sequence } => {
                state.metrics.retry_exhausted += 1;
                if state.metrics.retry_exhausted <= 8 {
                    eprintln!("carrot: retry exhausted for sender {sender} sequence {sequence}; dropping frame and continuing");
                }
            }
            CoreEvent::DiscoveryObserved(_) => {}
            CoreEvent::ReceiverLiveness { receiver, .. } => {
                eprintln!("carrot: reliable receiver {receiver} is silent; guarantee weakened until it returns or is dropped");
            }
            CoreEvent::RebindNeeded => {
                eprintln!(
                    "carrot: participant ID conflict backoff expired; a new candidate ID is needed"
                );
            }
            CoreEvent::Error { reason, .. } => {
                state.metrics.core_errors += 1;
                if state.metrics.core_errors <= 8 {
                    eprintln!("carrot core error: reason {reason}");
                }
            }
        }
    }
    if outgoing_len > 0 {
        transport
            .send_frames_routed(&outgoing[..outgoing_len], out)
            .map_err(|error| error.to_string())?;
    }
    state
        .metrics
        .update_observability(core.observability_stats());
    Ok(())
}

fn observability_name(strategy: u8) -> &'static str {
    match strategy {
        0 => "rx",
        1 => "tx",
        _ => "hybrid",
    }
}

fn latency_text(summary: &Summary) -> String {
    let value =
        |value: Option<u64>| value.map_or_else(|| "n/a".to_string(), |value| value.to_string());
    let mean = summary
        .latency_mean_us
        .map_or_else(|| "n/a".to_string(), |value| format!("{value:.1}"));
    format!(
        "{}/{}/{}/{}/{}",
        value(summary.latency_min_us),
        mean,
        value(summary.latency_p95_us),
        value(summary.latency_p99_us),
        value(summary.latency_max_us)
    )
}

fn print_server_header(test_id: Option<u64>) {
    println!("Carrot benchmark — server");
    println!(
        "Test ID: {}",
        test_id.map_or_else(|| "n/a".to_string(), |id| id.to_string())
    );
    println!("Role    Messages  Bytes  Goodput Mbps  Loss      Latency µs (min/mean/p95/p99/max)");
    println!("------  --------  -----  ------------  --------  --------------------------------");
}

fn print_server_row(summary: &Summary) {
    let loss_text = if summary.loss_ratio_valid {
        format!("{:.2}%", summary.loss_ratio * 100.0)
    } else {
        "n/a".to_string()
    };
    println!(
        "server  {:>8}  {:>5}  {:>12.2}  {:>7}  {}",
        summary.messages_received,
        summary.bytes_received,
        summary.goodput_mbps,
        loss_text,
        latency_text(summary),
    );
}

fn print_server_aggregate(summary: &Summary) {
    print_server_row(summary);
    println!(
        "Duplicates: {}  Reordered: {}  Invalid: {}  Core errors: {}  Start missing: {}  Stop missing: {}",
        summary.duplicate_messages,
        summary.reordered_messages,
        summary.invalid_messages,
        summary.core_errors,
        summary.start_missing,
        summary.stop_missing,
    );
    println!(
        "Observability: {} retry={} reliable={} ACKs={} loss_reports={} retries_sent={} retry_evicted={} backpressure_dropped={} data_dropped={} tx_unconfirmed={}",
        observability_name(summary.observability_strategy),
        summary.retry_enabled,
        summary.reliable,
        summary.ack_received,
        summary.loss_reports_received,
        summary.retries_sent,
        summary.retry_evicted,
        summary.backpressure_dropped,
        summary.data_backpressure_dropped,
        summary
            .tx_unconfirmed
            .map_or_else(|| "n/a".to_string(), |value| value.to_string()),
    );
}

fn receiver_summary(state: &ReceiverState, complete: bool) -> Summary {
    let elapsed = match (
        state.metrics.first_data_rx_ns,
        state.metrics.last_data_rx_ns,
    ) {
        (Some(first), Some(last)) if last > first => (last - first) as f64 / 1_000_000_000.0,
        _ => state.started.elapsed().as_secs_f64(),
    };
    if complete {
        state.metrics.summary_final(elapsed)
    } else {
        state.metrics.summary(elapsed)
    }
}

fn print_receiver_summary(state: &ReceiverState, json: bool, complete: bool) {
    let summary = receiver_summary(state, complete);
    if json {
        let mut value = serde_json::to_value(summary).unwrap();
        value["role"] = serde_json::json!("server");
        value["test_id"] = serde_json::json!(state.test_id);
        println!("{value}");
    } else {
        print_server_aggregate(&summary);
    }
}

fn aggregate_from_summary(summary: &Summary) -> AggregateStats {
    AggregateStats {
        total_messages: summary.messages_received,
        total_bytes: summary.bytes_received,
        average_goodput_mbps_x1000: (summary.goodput_mbps * 1000.0) as u64,
        lost_messages: summary.lost_messages,
        loss_ratio_ppm: (summary.loss_ratio * 1_000_000.0) as u32,
        latency_min_us: summary.latency_min_us.unwrap_or(u64::MAX),
        latency_mean_us: summary
            .latency_mean_us
            .map(|value| value.round() as u64)
            .unwrap_or(u64::MAX),
        latency_p95_us: summary.latency_p95_us.unwrap_or(u64::MAX),
        latency_p99_us: summary.latency_p99_us.unwrap_or(u64::MAX),
        latency_max_us: summary.latency_max_us.unwrap_or(u64::MAX),
    }
}

fn stats_message(
    state: &ReceiverState,
    arena: &mut Arena,
) -> Result<BenchMessage<'static>, String> {
    let stats = aggregate_from_summary(&receiver_summary(state, true));
    let bytes = arena
        .alloc(AGGREGATE_STATS_LEN)
        .map_err(|_| "benchmark arena is full".to_string())?;
    let written = stats
        .encode_into(bytes)
        .map_err(|error| error.to_string())?;
    Ok(BenchMessage {
        message_type: MessageType::Stats,
        test_id: state.test_id.unwrap_or(0),
        message_sequence: stats.total_messages,
        payload: &bytes[..written],
        total_messages: stats.total_messages as u32,
        total_bytes: stats.total_bytes,
    })
}

fn make_rtt_stats(server_id: u16, samples: &[u64]) -> RttStats {
    let mut samples = samples.to_vec();
    samples.sort_unstable();
    if samples.is_empty() {
        return RttStats {
            server_id,
            samples: 0,
            min_us: u64::MAX,
            mean_us: u64::MAX,
            p95_us: u64::MAX,
            p99_us: u64::MAX,
            max_us: u64::MAX,
        };
    }
    let percentile = |fraction: f64| {
        let rank = ((samples.len() as f64 * fraction).ceil() as usize).max(1);
        samples[rank.min(samples.len()) - 1]
    };
    RttStats {
        server_id,
        samples: samples.len() as u64,
        min_us: samples[0],
        mean_us: (samples.iter().sum::<u64>() as f64 / samples.len() as f64).round() as u64,
        p95_us: percentile(0.95),
        p99_us: percentile(0.99),
        max_us: samples[samples.len() - 1],
    }
}

fn latency_number_text(value: u64) -> String {
    if value == u64::MAX {
        "n/a".to_string()
    } else {
        value.to_string()
    }
}

fn latency_json(value: u64) -> serde_json::Value {
    if value == u64::MAX {
        serde_json::Value::Null
    } else {
        serde_json::json!(value)
    }
}

fn aggregate_json(stats: AggregateStats) -> serde_json::Value {
    serde_json::json!({
        "total_messages": stats.total_messages,
        "total_bytes": stats.total_bytes,
        "average_goodput_mbps_x1000": stats.average_goodput_mbps_x1000,
        "lost_messages": stats.lost_messages,
        "loss_ratio_ppm": stats.loss_ratio_ppm,
        "latency_min_us": latency_json(stats.latency_min_us),
        "latency_mean_us": latency_json(stats.latency_mean_us),
        "latency_p95_us": latency_json(stats.latency_p95_us),
        "latency_p99_us": latency_json(stats.latency_p99_us),
        "latency_max_us": latency_json(stats.latency_max_us),
    })
}

fn rtt_json(stats: RttStats) -> serde_json::Value {
    serde_json::json!({
        "server_id": stats.server_id,
        "samples": stats.samples,
        "min_us": latency_json(stats.min_us),
        "mean_us": latency_json(stats.mean_us),
        "p95_us": latency_json(stats.p95_us),
        "p99_us": latency_json(stats.p99_us),
        "max_us": latency_json(stats.max_us),
    })
}

fn aggregate_latency_text(stats: AggregateStats) -> String {
    format!(
        "{}/{}/{}/{}/{}",
        latency_number_text(stats.latency_min_us),
        latency_number_text(stats.latency_mean_us),
        latency_number_text(stats.latency_p95_us),
        latency_number_text(stats.latency_p99_us),
        latency_number_text(stats.latency_max_us),
    )
}

fn print_sender_summary(
    test_id: u64,
    messages: u64,
    bytes: u64,
    elapsed: f64,
    json: bool,
    metrics: &Metrics,
) {
    let goodput = if elapsed > 0.0 {
        bytes as f64 * 8.0 / elapsed / 1_000_000.0
    } else {
        0.0
    };
    let received_goodput = if elapsed > 0.0 {
        metrics.bytes_received as f64 * 8.0 / elapsed / 1_000_000.0
    } else {
        0.0
    };
    let local_summary = metrics.summary_final(elapsed);
    let mut rtt_servers: Vec<_> = metrics.rtt_samples.iter().collect();
    rtt_servers.sort_by_key(|(server_id, _)| **server_id);
    let mut aggregate_servers: Vec<_> = metrics.aggregates.iter().collect();
    aggregate_servers.sort_by_key(|(server_id, _)| **server_id);

    if json {
        let mut output = serde_json::json!({
            "role": "client",
            "test_id": test_id,
            "messages_sent": messages,
            "sent_messages": local_summary.sent_messages,
            "bytes_sent": bytes,
            "messages_received": metrics.messages_received,
            "bytes_received": metrics.bytes_received,
            "goodput_mbps": goodput,
            "received_goodput_mbps": received_goodput,
            "elapsed_seconds": elapsed,
            "retry_exhausted": metrics.retry_exhausted,
            "lost_messages": local_summary.lost_messages,
            "loss_ratio": local_summary.loss_ratio,
            "loss_ratio_valid": local_summary.loss_ratio_valid,
            "duplicate_messages": local_summary.duplicate_messages,
            "reordered_messages": local_summary.reordered_messages,
            "invalid_messages": local_summary.invalid_messages,
            "core_errors": local_summary.core_errors,
            "observability_strategy": local_summary.observability_strategy,
            "retry_enabled": local_summary.retry_enabled,
            "reliable": local_summary.reliable,
            "ack_received": local_summary.ack_received,
            "loss_reports_received": local_summary.loss_reports_received,
            "retries_sent": local_summary.retries_sent,
            "retry_evicted": local_summary.retry_evicted,
            "backpressure_dropped": local_summary.backpressure_dropped,
            "data_backpressure_dropped": local_summary.data_backpressure_dropped,
            "tx_unconfirmed": local_summary.tx_unconfirmed,
        });
        if !rtt_servers.is_empty() {
            output["rtt"] = serde_json::Value::Array(
                rtt_servers
                    .into_iter()
                    .map(|(server_id, samples)| {
                        serde_json::json!({
                            "server_id": server_id,
                            "stats": rtt_json(make_rtt_stats(*server_id, samples)),
                        })
                    })
                    .collect(),
            );
        }
        if !aggregate_servers.is_empty() {
            output["servers"] = serde_json::Value::Array(
                aggregate_servers
                    .into_iter()
                    .map(|(server_id, stats)| {
                        serde_json::json!({
                            "server_id": server_id,
                            "aggregate": aggregate_json(*stats),
                        })
                    })
                    .collect(),
            );
        } else if let Some(stats) = metrics.aggregate {
            output["aggregate"] = aggregate_json(stats);
        }
        println!("{output}");
        return;
    }

    println!("Carrot benchmark — client");
    println!("Test ID: {test_id}");
    println!("Role    Messages sent  Bytes sent  Messages received  Bytes received  Goodput Mbps  Elapsed s");
    println!("------  -------------  ----------  -----------------  --------------  ------------  ---------");
    println!(
        "client  {:>13}  {:>10}  {:>17}  {:>14}  {:>12.3}  {:>9.6}",
        messages, bytes, metrics.messages_received, metrics.bytes_received, goodput, elapsed
    );
    println!("Received goodput Mbps: {received_goodput:.3}");
    println!("Retry exhausted: {}", metrics.retry_exhausted);
    println!(
        "Observability: {} retry={} reliable={} ACKs={} loss_reports={} retries_sent={} retry_evicted={} backpressure_dropped={} data_dropped={} tx_unconfirmed={}",
        observability_name(local_summary.observability_strategy),
        local_summary.retry_enabled,
        local_summary.reliable,
        local_summary.ack_received,
        local_summary.loss_reports_received,
        local_summary.retries_sent,
        local_summary.retry_evicted,
        local_summary.backpressure_dropped,
        local_summary.data_backpressure_dropped,
        local_summary
            .tx_unconfirmed
            .map_or_else(|| "n/a".to_string(), |value| value.to_string()),
    );
    let loss_text = if local_summary.loss_ratio_valid {
        format!("{:.2}%", local_summary.loss_ratio * 100.0)
    } else {
        "n/a".to_string()
    };
    println!(
        "Lost: {}  Loss: {}  Duplicates: {}  Reordered: {}  Invalid: {}  Core errors: {}",
        local_summary.lost_messages,
        loss_text,
        local_summary.duplicate_messages,
        local_summary.reordered_messages,
        local_summary.invalid_messages,
        local_summary.core_errors,
    );

    if !rtt_servers.is_empty() {
        println!("Carrot benchmark — client RTT");
        println!("Server  Samples  Min/Mean/P95/P99/Max µs");
        println!("------  -------  --------------------------------");
        for (server_id, samples) in rtt_servers {
            let stats = make_rtt_stats(*server_id, samples);
            println!(
                "{}  {}  {}/{}/{}/{}/{}",
                stats.server_id,
                stats.samples,
                latency_number_text(stats.min_us),
                latency_number_text(stats.mean_us),
                latency_number_text(stats.p95_us),
                latency_number_text(stats.p99_us),
                latency_number_text(stats.max_us),
            );
        }
    }

    for (server_id, stats) in aggregate_servers {
        println!("Carrot benchmark — server {server_id} aggregate");
        println!("Test ID: {test_id}");
        println!("Total messages  Total bytes  Avg goodput Mbps  Lost  Loss %  Latency µs (min/mean/p95/p99/max)");
        println!("--------------  -----------  ----------------  ----  ------  --------------------------------");
        println!(
            "{}  {}  {:.3}  {}  {:.2}%  {}",
            stats.total_messages,
            stats.total_bytes,
            stats.average_goodput_mbps_x1000 as f64 / 1000.0,
            stats.lost_messages,
            stats.loss_ratio_ppm as f64 / 10_000.0,
            aggregate_latency_text(*stats),
        );
    }
    if metrics.aggregates.is_empty() {
        if let Some(stats) = metrics.aggregate {
            println!("Carrot benchmark — server 0 aggregate");
            println!("Test ID: {test_id}");
            println!(
                "{} messages, {} bytes, {:.3} Mbps, loss {:.2}%",
                stats.total_messages,
                stats.total_bytes,
                stats.average_goodput_mbps_x1000 as f64 / 1000.0,
                stats.loss_ratio_ppm as f64 / 10_000.0,
            );
            println!(
                "Latency µs (min/mean/p95/p99/max): {}",
                aggregate_latency_text(stats)
            );
        }
    }
}

fn negotiate_id(
    transport: &dyn BenchTransport,
    out: &mut [u8],
    wire_arena: &mut Arena,
    max_payload: usize,
) -> Result<u16, String> {
    let mut frames = [Frame::default(); 64];
    for attempt in 0..3u16 {
        let candidate = ((unix_ns() as u16) ^ attempt.wrapping_mul(97)) & 0x3FFF;
        let request = Frame::Discovery(DiscoveryFrame {
            sender: candidate,
            established: false,
            conflict: false,
            announce_request: false,
            id_request: true,
            retry_ordinal: attempt as u8,
            origin_ns: unix_ns(),
        });
        transport
            .send_frames(&[request], out)
            .map_err(|error| error.to_string())?;
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut established = HashSet::new();
        let mut conflict = false;
        while Instant::now() < deadline && !conflict {
            let wire = wire_arena
                .alloc(max_payload)
                .map_err(|_| "wire arena is full".to_string())?;
            match transport.recv_frames(&mut frames, wire) {
                Ok(Some(received)) => {
                    for frame in received.frames.iter().copied() {
                        if let Frame::Discovery(discovery) = frame {
                            if discovery.sender == candidate
                                && (discovery.conflict
                                    || (discovery.established && !discovery.id_request))
                            {
                                conflict = true;
                                break;
                            }
                            if discovery.established {
                                established.insert(discovery.sender);
                            }
                        }
                    }
                }
                Ok(None) => {}
                Err(error) => return Err(error.to_string()),
            }
        }
        if !conflict {
            let id = if established.contains(&candidate) {
                (0..16384)
                    .find(|id| !established.contains(id))
                    .unwrap_or(candidate)
            } else {
                candidate
            };
            let announcement = Frame::Discovery(DiscoveryFrame {
                sender: id,
                established: true,
                conflict: false,
                announce_request: false,
                id_request: false,
                retry_ordinal: 0,
                origin_ns: unix_ns(),
            });
            transport
                .send_frames(&[announcement], out)
                .map_err(|error| error.to_string())?;
            return Ok(id);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err("unable to negotiate a participant ID".to_string())
}

fn run_sender(cli: &Cli, max_payload: usize) -> Result<(), String> {
    if cli.reliable && matches!(cli.mode, Mode::Rx) {
        return Err("--reliable requires --mode tx or --mode hybrid".into());
    }
    if cli.id.is_some_and(|id| id >= 16384) {
        return Err("participant ID must be a 14-bit value".into());
    }
    if cli.message_size == 0 || HEADER_LEN + cli.message_size + 24 > max_payload {
        return Err("message size does not fit in one Carrot data frame".into());
    }
    if cli.messages.is_some() && cli.duration_secs.is_some() {
        return Err("use either --messages or --duration-secs, not both".into());
    }
    let count_mode = cli.messages;
    let duration = cli.duration_secs.unwrap_or(10);
    let operation = test_setup(cli)?.operation;
    if operation == Operation::Broadcast && count_mode.is_some() {
        return Err("--messages is not valid for broadcast mode; use --duration-secs".into());
    }
    let test_id = cli
        .test_id
        .unwrap_or_else(|| unix_ns() ^ (std::process::id() as u64));
    let transport = open_transport(cli, max_payload)?;
    if matches!(cli.feedback, FeedbackArg::Unicast)
        || (matches!(cli.feedback, FeedbackArg::Auto) && cli.reliable)
    {
        transport.set_feedback_unicast(true);
    }
    if cli.wire_arena_mb == 0 {
        return Err("wire arena size must be greater than zero".into());
    }
    let wire_bytes = cli.wire_arena_mb.saturating_mul(1024 * 1024);
    let mut discovery_arena = Arena::new(1024 * 1024);
    let mut wire_arena = PayloadPool::new(wire_bytes, max_payload);
    let mut frames = [Frame::default(); 64];
    let mut out = vec![0u8; max_payload];
    let participant_id = match cli.id {
        Some(id) => id,
        None => negotiate_id(&transport, &mut out, &mut discovery_arena, max_payload)?,
    };
    BenchTransport::set_local_participant(&transport, participant_id)
        .map_err(|error| error.to_string())?;
    let mut core = BenchCore::new(make_config(cli, participant_id, max_payload)?)
        .map_err(|error| error.to_string())?;
    let arena_capacity = if let Some(count) = count_mode {
        let record_size = HEADER_LEN + cli.message_size;
        let needed = (count as usize)
            .checked_mul(record_size)
            .and_then(|value| value.checked_add(2 * (HEADER_LEN + 24)))
            .ok_or("benchmark message count is too large")?;
        needed.max(cli.arena_mb.saturating_mul(1024 * 1024))
    } else {
        cli.arena_mb.saturating_mul(1024 * 1024)
    };
    let mut arena = Arena::new(1024 * 1024);
    let mut payload_pool = PayloadPool::new(arena_capacity, max_payload);
    let mut metrics = Metrics::new(!cli.no_sync);
    metrics.verify_pattern = cli.verify_pattern;
    metrics.suppress_self_discovery = cli.loopback;
    metrics.client_broadcast = operation == Operation::Broadcast;
    metrics.client_echo = operation == Operation::Echo;
    metrics.track_gaps = operation == Operation::Broadcast;
    if operation == Operation::Echo {
        if let Some(count) = count_mode {
            // Spec: the echo-mode client uses its own sent-count baseline.
            metrics.expected_messages = Some(count.min(u64::from(u32::MAX)));
        }
    }
    transport
        .set_read_timeout(Some(Duration::from_millis(1)))
        .map_err(|error| error.to_string())?;

    let (expected_messages, expected_bytes) = if let Some(count) = count_mode {
        if count > u32::MAX as u64 {
            return Err("message count exceeds the profile u32 limit".into());
        }
        let bytes = count
            .checked_mul(cli.message_size as u64)
            .ok_or("benchmark byte count overflow")?;
        (count as u32, bytes)
    } else {
        (0, 0)
    };
    let start_message = setup_message(cli, test_id, expected_messages, expected_bytes, &mut arena)?;
    // Spec: START is retransmitted a configurable number of times with
    // spacing; back-to-back copies die together in a single burst.
    for attempt in 0..cli.start_retries.max(1) {
        send_control(
            &mut Endpoint::Client(&mut metrics),
            &mut core,
            &transport,
            &mut arena,
            &mut out,
            &mut frames,
            &mut wire_arena,
            unix_ns(),
            &start_message,
            None,
        )?;
        if attempt + 1 < cli.start_retries.max(1) {
            std::thread::sleep(Duration::from_millis(cli.start_retry_ms));
        }
    }

    let messages_per_sec = messages_per_second(cli)?;
    let started = Instant::now();
    let mut last_poll = Instant::now();
    let mut sequence = 0u64;
    let mut sent_bytes = 0u64;
    loop {
        if operation == Operation::Broadcast {
            if duration > 0 && started.elapsed() >= Duration::from_secs(duration) {
                break;
            }
            poll_sender(
                &mut core,
                &transport,
                &mut out,
                &mut metrics,
                &mut frames,
                &mut wire_arena,
            )?;
            continue;
        }
        if let Some(count) = count_mode {
            if sequence >= count {
                break;
            }
        } else if duration > 0 && started.elapsed() >= Duration::from_secs(duration) {
            break;
        }
        let mut data = vec![0u8; cli.message_size];
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = ((index as u64 + sequence) & 0xff) as u8;
        }
        let origin_ns = unix_ns();
        if operation == Operation::Echo {
            metrics
                .original_send_times
                .insert((test_id, sequence), origin_ns);
        }
        queue_message_with_backpressure(
            &mut Endpoint::Client(&mut metrics),
            &mut core,
            &transport,
            &mut arena,
            &mut out,
            &mut frames,
            &mut wire_arena,
            origin_ns,
            &BenchMessage {
                message_type: MessageType::Data,
                test_id,
                message_sequence: sequence,
                payload: &data,
                total_messages: 0,
                total_bytes: 0,
            },
            Some(&mut payload_pool),
        )?;
        sequence += 1;
        sent_bytes += cli.message_size as u64;
        if let Some(rate) = messages_per_sec {
            let target = started + Duration::from_secs_f64(sequence as f64 / rate);
            if let Some(delay) = target.checked_duration_since(Instant::now()) {
                std::thread::sleep(delay);
            }
        }
        if core.queued_len() >= 32 {
            flush_core(&mut core, &transport, &mut out, &mut metrics)?;
        }
        if sequence.is_multiple_of(32) || last_poll.elapsed() >= Duration::from_millis(1) {
            core.poll(unix_ns()).map_err(|error| error.to_string())?;
            poll_sender(
                &mut core,
                &transport,
                &mut out,
                &mut metrics,
                &mut frames,
                &mut wire_arena,
            )?;
            last_poll = Instant::now();
        }
    }
    flush_core(&mut core, &transport, &mut out, &mut metrics)?;
    if sequence > u32::MAX as u64 {
        return Err("sent message count exceeds the profile u32 limit".into());
    }
    let test_elapsed = started.elapsed().as_secs_f64();
    let stop_message = BenchMessage {
        message_type: MessageType::Stop,
        test_id,
        message_sequence: sequence,
        payload: &[],
        total_messages: sequence as u32,
        total_bytes: sent_bytes,
    };
    for attempt in 0..cli.stop_retries.max(1) {
        send_control(
            &mut Endpoint::Client(&mut metrics),
            &mut core,
            &transport,
            &mut arena,
            &mut out,
            &mut frames,
            &mut wire_arena,
            unix_ns(),
            &stop_message,
            None,
        )?;
        if attempt + 1 < cli.stop_retries.max(1) {
            std::thread::sleep(Duration::from_millis(cli.stop_retry_ms));
        }
    }
    let collection_deadline = Instant::now() + Duration::from_secs(cli.stats_timeout_secs);
    let mut all_reported_since = None;
    loop {
        poll_sender(
            &mut core,
            &transport,
            &mut out,
            &mut metrics,
            &mut frames,
            &mut wire_arena,
        )?;
        let all_observed_servers_reported = !metrics.observed_senders.is_empty()
            && metrics
                .observed_senders
                .iter()
                .all(|server_id| metrics.aggregates.contains_key(server_id));
        if all_observed_servers_reported {
            let since = all_reported_since.get_or_insert_with(Instant::now);
            if since.elapsed() >= Duration::from_millis(200) {
                break;
            }
        } else {
            all_reported_since = None;
        }
        if Instant::now() >= collection_deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    if core.config().reliable {
        while core.retry_len() > 0 {
            core.poll(unix_ns()).map_err(|error| error.to_string())?;
            poll_sender(
                &mut core,
                &transport,
                &mut out,
                &mut metrics,
                &mut frames,
                &mut wire_arena,
            )?;
            std::thread::yield_now();
        }
    }
    core.flush_hybrid_acks()
        .map_err(|error| error.to_string())?;
    drain_sender_events(&mut core, &transport, &mut out, &mut metrics)?;
    metrics.sent_messages = sequence;
    metrics.update_observability(core.observability_stats());
    print_sender_summary(
        test_id,
        sequence,
        sent_bytes,
        test_elapsed,
        cli.json,
        &metrics,
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn maybe_broadcast<'a>(
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    arena: &mut Arena,
    out: &mut [u8],
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
    state: &mut ReceiverState,
    pool: &mut PayloadPool,
) -> Result<(), String> {
    if state.operation != Operation::Broadcast || !state.test_active || !state.metrics.stop_missing
    {
        return Ok(());
    }
    let now = Instant::now();
    if state.broadcast_next_send.is_some_and(|next| now < next) {
        return Ok(());
    }
    let setup = state.setup;
    if setup.duration_secs > 0
        && state.started.elapsed() >= Duration::from_secs(setup.duration_secs.into())
    {
        return Ok(());
    }
    if setup.message_size == 0 {
        return Err("broadcast message size must be greater than zero".into());
    }
    let test_id = state
        .test_id
        .ok_or_else(|| "broadcast test has no test ID".to_string())?;
    let sequence = state.broadcast_next_sequence;
    let mut data = vec![0u8; setup.message_size as usize];
    for (index, byte) in data.iter_mut().enumerate() {
        *byte = ((index as u64 + sequence) & 0xff) as u8;
    }
    let origin_ns = unix_ns();
    let message = BenchMessage {
        message_type: MessageType::Data,
        test_id,
        message_sequence: sequence,
        payload: &data,
        total_messages: 0,
        total_bytes: 0,
    };
    queue_message_with_backpressure(
        &mut Endpoint::Server(state),
        core,
        transport,
        arena,
        out,
        frames,
        wire_arena,
        origin_ns,
        &message,
        Some(pool),
    )?;
    flush_core(core, transport, out, &mut state.metrics)?;
    state
        .metrics
        .record_data_from(state.participant_id, &message, unix_ns(), origin_ns);
    state.broadcast_next_sequence = sequence.saturating_add(1);
    let interval = if setup.rate_messages_per_sec > 0 {
        Duration::from_secs_f64(1.0 / setup.rate_messages_per_sec as f64)
    } else if setup.rate_megabits_per_sec_x1000 > 0 {
        let message_rate = (setup.rate_megabits_per_sec_x1000 as f64 / 1000.0 * 1_000_000.0)
            / (setup.message_size as f64 * 8.0);
        Duration::from_secs_f64(1.0 / message_rate)
    } else {
        Duration::ZERO
    };
    let next_deadline = state.broadcast_next_send.unwrap_or(now);
    state.broadcast_next_send = Some(next_deadline + interval);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn maybe_broadcast_burst<'a>(
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    arena: &mut Arena,
    out: &mut [u8],
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
    state: &mut ReceiverState,
    pool: &mut PayloadPool,
) -> Result<(), String> {
    let unthrottled = state.operation == Operation::Broadcast
        && state.setup.rate_messages_per_sec == 0
        && state.setup.rate_megabits_per_sec_x1000 == 0;
    let messages = if unthrottled {
        (state.setup.reorder_window.max(1) as usize).min(64)
    } else {
        1
    };
    for _ in 0..messages {
        maybe_broadcast(core, transport, arena, out, frames, wire_arena, state, pool)?;
    }
    Ok(())
}

fn control_drain_duration(cli: &Cli) -> Duration {
    // Keep the old core sequence state alive while late STOP/STATS and DATA
    // retransmissions are drained. The extra 100 ms covers in-flight packets;
    // the 200 ms floor covers the default five STOP retries at 20 ms spacing.
    let retransmission_window = cli
        .stop_retry_ms
        .saturating_mul(u64::from(cli.stop_retries.max(1)));
    Duration::from_millis(retransmission_window.saturating_add(100).max(200))
}

#[allow(clippy::too_many_arguments)]
fn finalize_duration<'a>(
    core: &mut BenchCore<'a>,
    transport: &dyn BenchTransport,
    arena: &mut Arena,
    out: &mut [u8],
    frames: &mut [Frame<'a>; 64],
    wire_arena: &mut PayloadPool,
    state: &mut ReceiverState,
    cli: &Cli,
    discard_until: &mut Option<Instant>,
) -> Result<(), String> {
    let stats = stats_message(state, arena)?;
    let stats_target = state.current_sender;
    for attempt in 0..cli.stats_retries.max(1) {
        send_control(
            &mut Endpoint::Server(state),
            core,
            transport,
            arena,
            out,
            frames,
            wire_arena,
            unix_ns(),
            &stats,
            Some(stats_target),
        )?;
        if attempt + 1 < cli.stats_retries.max(1) {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    collect_acks(
        core,
        transport,
        out,
        frames,
        wire_arena,
        state,
        Duration::from_millis(50),
    )?;
    print_receiver_summary(state, cli.json, true);
    if let Some(test_id) = state.test_id {
        state.last_stop = Some((test_id, Instant::now()));
    }
    state.finish_test();
    *discard_until = Some(Instant::now() + control_drain_duration(cli));
    Ok(())
}

/// Parse `--peer` as `address` or `address:port`; a bare address uses the
/// session `--port`, so symmetric `--peer <other host>` configurations work.
fn parse_peer(peer: &str, default_port: u16) -> Result<std::net::SocketAddr, String> {
    if let Ok(address) = peer.parse::<std::net::SocketAddr>() {
        return Ok(address);
    }
    if let Ok(address) = peer.parse::<std::net::Ipv4Addr>() {
        return Ok(std::net::SocketAddr::from((address, default_port)));
    }
    Err(format!(
        "--peer must be address or address:port, got {peer}"
    ))
}

/// One transport implementation, two channel profiles chosen by
/// initialization: `--peer` opens the unicast profile (all frames
/// point-to-point, foreign sources discarded), otherwise the multicast
/// profile (data/discovery to the group, feedback per `--feedback`).
fn open_transport(cli: &Cli, max_payload: usize) -> Result<UdpTransport, String> {
    let transport = match &cli.peer {
        Some(peer) => {
            if cli.id.is_none() {
                return Err(
                    "--peer requires an explicit --id; dynamic ID discovery needs a multicast channel"
                        .into(),
                );
            }
            let peer = parse_peer(peer, cli.port)?;
            UdpTransport::open(
                carrot_udp::Channel::Unicast { peer },
                cli.port,
                max_payload,
                !cli.no_batch,
                cli.socket_buffer,
            )
        }
        None => UdpTransport::bind_with_buffer(
            cli.group,
            cli.port,
            max_payload,
            !cli.no_batch,
            cli.interface,
            cli.socket_buffer,
        ),
    }
    .map_err(|error| error.to_string())?;
    match transport.peer() {
        Some(peer) => println!(
            "Channel: unicast, local port {} <-> peer {}",
            transport.port(),
            peer
        ),
        None => println!(
            "Channel: multicast {}:{} on interface {}",
            cli.group,
            cli.port,
            transport.interface()
        ),
    }
    let (recv_buffer, send_buffer) = transport.socket_buffers();
    println!(
        "Socket buffers (post-bind): recv requested {} KiB effective {} KiB; send requested {} KiB effective {} KiB",
        recv_buffer.requested / 1024,
        recv_buffer.effective / 1024,
        send_buffer.requested / 1024,
        send_buffer.effective / 1024
    );
    transport
        .set_multicast_loop(cli.loopback)
        .map_err(|error| error.to_string())?;
    Ok(transport)
}

fn run_receiver(cli: &Cli, max_payload: usize) -> Result<(), String> {
    if cli.id.is_some_and(|id| id >= 16384) {
        return Err("participant ID must be a 14-bit value".into());
    }
    let transport = open_transport(cli, max_payload)?;
    if matches!(cli.feedback, FeedbackArg::Unicast)
        || (matches!(cli.feedback, FeedbackArg::Auto) && cli.reliable)
    {
        transport.set_feedback_unicast(true);
    }
    if cli.wire_arena_mb == 0 {
        return Err("wire arena size must be greater than zero".into());
    }
    let wire_bytes = cli.wire_arena_mb.saturating_mul(1024 * 1024);
    let mut discovery_arena = Arena::new(1024 * 1024);
    let mut wire_arena = PayloadPool::new(wire_bytes, max_payload);
    let arena_bytes = cli.arena_mb.saturating_mul(1024 * 1024);
    let mut arena = Arena::new(1024 * 1024);
    let mut payload_pool = PayloadPool::new(arena_bytes, max_payload);
    let mut frames = [Frame::default(); 64];
    let mut out = vec![0u8; max_payload];
    let participant_id = match cli.id {
        Some(id) => id,
        None => negotiate_id(&transport, &mut out, &mut discovery_arena, max_payload)?,
    };
    BenchTransport::set_local_participant(&transport, participant_id)
        .map_err(|error| error.to_string())?;
    let mut core = BenchCore::new(make_config(cli, participant_id, max_payload)?)
        .map_err(|error| error.to_string())?;
    let clock_sync = cli.clock_sync && !cli.no_sync;
    let mut discard_out = vec![0u8; max_payload];
    let mut state = ReceiverState::new(clock_sync);
    state.auto_feedback = matches!(cli.feedback, FeedbackArg::Auto);
    state.metrics.verify_pattern = cli.verify_pattern;
    state.participant_id = participant_id;
    state.suppress_self_discovery = cli.loopback;
    let server_started = Instant::now();
    let mut last_report = Instant::now();
    let mut last_retry_poll = Instant::now();
    let mut discard_until: Option<Instant> = None;
    let mut pending_datagram: Option<(Vec<u8>, u64)> = None;

    'server_loop: loop {
        if let Some(deadline) = discard_until {
            if Instant::now() >= deadline {
                core.reset_for_next_test();
                discard_until = None;
            } else {
                transport
                    .set_nonblocking(true)
                    .map_err(|error| error.to_string())?;
                let received = transport.receive_datagram(&mut discard_out[..]);
                let reset = transport
                    .set_nonblocking(false)
                    .map_err(|error| error.to_string());
                let datagram = received.map_err(|error| error.to_string())?;
                reset.map_err(|error| error.to_string())?;
                if let Some(datagram) = datagram {
                    let mut discard_frames = [Frame::default(); 64];
                    let contains_start =
                        datagram_contains_start(&transport, datagram.bytes, &mut discard_frames)
                            .unwrap_or(false);
                    if contains_start {
                        // A new test must not be discarded with late traffic
                        // from the previous test. Preserve the datagram and
                        // reset before processing it in the normal path.
                        pending_datagram = Some((datagram.bytes.to_vec(), datagram.rx_ns));
                        core.reset_for_next_test();
                        discard_until = None;
                    }
                }
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
        }
        if cli.timeout_secs > 0 && server_started.elapsed() >= Duration::from_secs(cli.timeout_secs)
        {
            if state.test_active {
                print_receiver_summary(&state, cli.json, true);
            }
            break;
        }
        let mut received_any = false;
        for _ in 0..64 {
            let received = if let Some((bytes, rx_ns)) = pending_datagram.take() {
                Some(receive_persistent_bytes(
                    &core,
                    &transport,
                    &mut wire_arena,
                    &mut frames,
                    &bytes,
                    rx_ns,
                )?)
            } else {
                match receive_persistent(
                    &core,
                    &transport,
                    &mut out[..],
                    &mut wire_arena,
                    &mut frames,
                ) {
                    Ok(received) => received,
                    Err(error) => match note_decode_error(error) {
                        Some(fatal) => return Err(fatal),
                        None => None,
                    },
                }
            };
            if received.is_none() {
                break;
            }
            received_any = true;
            if let Some(received) = received {
                let rx_ns = received.rx_ns;
                for _ in 0..received.semantic_errors {
                    core.note_frame_parse_error()
                        .map_err(|error| error.to_string())?;
                }
                for frame in received.frames.iter().copied() {
                    if state.suppress_self_discovery
                        && suppress_loopback_frame(frame, participant_id)
                    {
                        continue;
                    }
                    if let Err(error) = core.receive_frame(frame, rx_ns) {
                        eprintln!("carrot: receive failed: {error:?} frame={frame:?}");
                        return Err(error.to_string());
                    }
                    drain_receiver_events(&mut core, &transport, &mut out, &mut state)?;
                    if state.setup_dirty {
                        let config = config_from_setup(&state.setup, participant_id, max_payload)?;
                        core.update_config(config)
                            .map_err(|error| error.to_string())?;
                        if state.auto_feedback {
                            transport.set_feedback_unicast(state.setup.reliable);
                        }
                        state.setup_dirty = false;
                    }
                }
                drain_receiver_events(&mut core, &transport, &mut out, &mut state)?;
                send_pending_echoes(
                    &mut core,
                    &transport,
                    &mut arena,
                    &mut out,
                    &mut frames,
                    &mut wire_arena,
                    &mut state,
                    &mut payload_pool,
                )?;
                if state.operation == Operation::Broadcast {
                    transport
                        .set_read_timeout(Some(Duration::from_millis(1)))
                        .map_err(|error| error.to_string())?;
                }
                if state.should_print_header() {
                    if !cli.json {
                        print_server_header(state.test_id);
                    }
                    state.mark_header_printed();
                    last_report = Instant::now();
                }
                if !state.metrics.stop_missing {
                    let stats = stats_message(&state, &mut arena)?;
                    for attempt in 0..cli.stats_retries.max(1) {
                        send_control(
                            &mut Endpoint::Server(&mut state),
                            &mut core,
                            &transport,
                            &mut arena,
                            &mut out,
                            &mut frames,
                            &mut wire_arena,
                            unix_ns(),
                            &stats,
                            None,
                        )?;
                        if attempt + 1 < cli.stats_retries.max(1) {
                            std::thread::sleep(Duration::from_millis(50));
                        }
                    }
                    collect_acks(
                        &mut core,
                        &transport,
                        &mut out,
                        &mut frames,
                        &mut wire_arena,
                        &mut state,
                        Duration::from_millis(50),
                    )?;
                    print_receiver_summary(&state, cli.json, true);
                    // Do not reset the core sequence state until late control
                    // retransmissions have been drained. In particular, a
                    // duplicate STOP after an immediate read-mode reset looks
                    // like a huge forward gap and can overflow gap reporting.
                    state.finish_test();
                    discard_until = Some(Instant::now() + control_drain_duration(cli));
                    last_report = Instant::now();
                    continue 'server_loop;
                }
            }
        }
        if last_retry_poll.elapsed() >= Duration::from_millis(1) {
            core.poll(unix_ns()).map_err(|error| error.to_string())?;
            drain_receiver_events(&mut core, &transport, &mut out, &mut state)?;
            last_retry_poll = Instant::now();
        }
        let duration_done = state.test_active
            && state.setup.message_count == 0
            && state.setup.duration_secs > 0
            && state.started.elapsed()
                >= Duration::from_secs(state.setup.duration_secs.into())
                    + Duration::from_millis(200);
        if duration_done && state.metrics.stop_missing {
            finalize_duration(
                &mut core,
                &transport,
                &mut arena,
                &mut out,
                &mut frames,
                &mut wire_arena,
                &mut state,
                cli,
                &mut discard_until,
            )?;
            last_report = Instant::now();
            continue 'server_loop;
        }
        maybe_broadcast_burst(
            &mut core,
            &transport,
            &mut arena,
            &mut out,
            &mut frames,
            &mut wire_arena,
            &mut state,
            &mut payload_pool,
        )?;
        let unthrottled_broadcast = state.test_active
            && state.operation == Operation::Broadcast
            && state.setup.rate_messages_per_sec == 0
            && state.setup.rate_megabits_per_sec_x1000 == 0;
        if !received_any {
            if state.test_active && state.operation == Operation::Broadcast {
                if let Some(next) = state.broadcast_next_send {
                    if let Some(delay) = next.checked_duration_since(Instant::now()) {
                        if !delay.is_zero() {
                            std::thread::sleep(delay);
                        }
                    }
                }
            } else if !unthrottled_broadcast {
                if state.test_active
                    && (state.setup.retry_enabled
                        || state.setup.strategy != ObservabilityStrategy::Rx)
                {
                    std::thread::yield_now();
                } else {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        if cli.stats_interval_secs > 0
            && state.should_print_periodic_row(
                last_report.elapsed() >= Duration::from_secs(cli.stats_interval_secs),
            )
        {
            if cli.json {
                print_receiver_summary(&state, true, false);
            } else {
                print_server_row(&receiver_summary(&state, false));
            }
            last_report = Instant::now();
        }
    }
    Ok(())
}

fn run(cli: Cli) -> Result<(), String> {
    if matches!(cli.transport, TransportKind::CanFd) {
        return Err("transport can-fd is not supported in V1".into());
    }
    if cli.client && cli.timeout_secs > 0 {
        return Err("--timeout-secs is server-only".into());
    }
    if cli.client && cli.reliable && matches!(cli.mode, Mode::Rx) {
        return Err("--reliable requires --mode tx or --mode hybrid".into());
    }
    if cli.server
        && (cli.messages.is_some() || cli.duration_secs.is_some() || cli.test_id.is_some())
    {
        return Err("--messages, --duration-secs, and --test-id are client-only".into());
    }
    let max_payload = max_udp_payload_for_mtu(cli.mtu, false).map_err(|error| error.to_string())?;
    match cli.role()? {
        Role::Client => run_sender(&cli, max_payload),
        Role::Server => run_receiver(&cli, max_payload),
    }
}

fn main() {
    let cli = Cli::parse();
    if let Err(error) = run(cli) {
        eprintln!("carrot-bench: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encoded(message: &BenchMessage<'_>) -> Vec<u8> {
        let mut bytes = vec![0u8; message.wire_len()];
        message.encode_into(&mut bytes).unwrap();
        bytes
    }

    fn carrot_data_bytes(payload: &[u8]) -> Vec<u8> {
        let frame = Frame::Data(carrot_core::frame::DataFrame {
            sender: 2,
            sequence: 0,
            chunk: 0,
            more: false,
            retry: false,
            retry_ordinal: 0,
            rollover: false,
            time_misalign: true,
            request_ack: false,
            payload,
            crc: carrot_core::crc16_ccitt_false(payload),
            origin_ns: 0,
        });
        let encoded = carrot_core::encode_frame(&frame).unwrap();
        let mut bytes = vec![0u8; encoded.len()];
        encoded.write_to(&mut bytes).unwrap();
        bytes
    }

    fn control(message_type: MessageType, test_id: u64, sequence: u64) -> BenchMessage<'static> {
        BenchMessage {
            message_type,
            test_id,
            message_sequence: sequence,
            payload: &[],
            total_messages: 1,
            total_bytes: 1,
        }
    }

    fn data(test_id: u64, sequence: u64) -> BenchMessage<'static> {
        BenchMessage {
            message_type: MessageType::Data,
            test_id,
            message_sequence: sequence,
            payload: b"a",
            total_messages: 0,
            total_bytes: 0,
        }
    }

    #[test]
    fn role_flags_require_exactly_one_role() {
        let server = Cli::try_parse_from(["carrot-bench", "-s", "--id", "2"]).unwrap();
        assert!(matches!(server.role().unwrap(), Role::Server));
        let client = Cli::try_parse_from(["carrot-bench", "-c", "--id", "1"]).unwrap();
        assert!(matches!(client.role().unwrap(), Role::Client));

        let neither = Cli::try_parse_from(["carrot-bench", "--id", "1"]).unwrap();
        assert!(neither.role().is_err());
        let both = Cli::try_parse_from(["carrot-bench", "-s", "-c", "--id", "1"]).unwrap();
        assert!(both.role().is_err());
    }

    #[test]
    fn rejects_unsupported_transport_and_wrong_role_options() {
        let can_fd = Cli::try_parse_from(["carrot-bench", "-c", "--transport", "can-fd"]).unwrap();
        assert!(run(can_fd).unwrap_err().contains("can-fd"));

        let server_messages =
            Cli::try_parse_from(["carrot-bench", "-s", "--messages", "1"]).unwrap();
        assert!(run(server_messages).is_err());

        let client_timeout =
            Cli::try_parse_from(["carrot-bench", "-c", "--timeout-secs", "1"]).unwrap();
        assert!(run(client_timeout).is_err());
    }

    #[test]
    fn defaults_and_retry_configuration_are_consistent() {
        let cli = Cli::try_parse_from(["carrot-bench", "-s", "--id", "2"]).unwrap();
        assert_eq!(cli.timeout_secs, 0);
        assert_eq!(cli.stats_interval_secs, 1);
        assert_eq!(cli.rate_messages_per_sec, 0);
        assert!(matches!(cli.mode, Mode::Rx));
        let config = make_config(&cli, 2, 1472).unwrap();
        assert_eq!(config.queue_capacity, 16);
        assert_eq!(config.retry_window, 8);
        assert_eq!(config.reorder_window, 8);
        assert_eq!(config.total_retries, Config::new(2).total_retries);
        assert_eq!(config.retry_period_us, Config::new(2).retry_period_us);
        assert!(!config.retry_enabled());
        assert!(!config.clock_sync);
        assert!(!config.latency_metrics);
    }

    #[test]
    fn start_detection_preserves_new_test_datagrams() {
        let transport = UdpTransport::bind(Ipv4Addr::new(239, 255, 0, 101), 0, 256, false).unwrap();
        let start = carrot_data_bytes(&encoded(&control(MessageType::Start, 7, 0)));
        let data_bytes = carrot_data_bytes(&encoded(&data(7, 0)));
        let mut frames = [Frame::default(); 64];
        assert!(datagram_contains_start(&transport, &start, &mut frames).unwrap());
        assert!(!datagram_contains_start(&transport, &data_bytes, &mut frames).unwrap());
    }

    #[test]
    fn control_drain_covers_stop_retransmissions() {
        let cli = Cli::try_parse_from(["carrot-bench", "-s", "--id", "2"]).unwrap();
        assert_eq!(control_drain_duration(&cli), Duration::from_millis(200));

        let mut custom = Cli::try_parse_from(["carrot-bench", "-s", "--id", "2"]).unwrap();
        custom.stop_retries = 10;
        custom.stop_retry_ms = 50;
        assert_eq!(control_drain_duration(&custom), Duration::from_millis(600));
    }

    #[test]
    fn large_gap_reports_fit_bench_event_queue() {
        let mut core = BenchCore::new(Config::new(1)).unwrap();
        let payload = b"x";
        core.receive_frame(
            Frame::Data(carrot_core::frame::DataFrame {
                sender: 2,
                sequence: 30_000,
                chunk: 0,
                more: false,
                retry: false,
                retry_ordinal: 0,
                rollover: false,
                time_misalign: true,
                request_ack: false,
                payload,
                crc: carrot_core::crc16_ccitt_false(payload),
                origin_ns: 0,
            }),
            0,
        )
        .unwrap();

        let mut nacks = 0;
        let mut gaps = 0;
        let mut deliveries = 0;
        while let Some(event) = core.poll_event() {
            match event {
                CoreEvent::Send(Frame::Ack(ack)) if ack.skipped => nacks += 1,
                CoreEvent::Gap { .. } => gaps += 1,
                CoreEvent::Delivered(_) => deliveries += 1,
                _ => {}
            }
        }
        assert_eq!(nacks, 118);
        assert_eq!(gaps, 1);
        assert_eq!(deliveries, 1);
    }

    #[test]
    fn retry_and_reliable_are_independent_and_validated() {
        let retry =
            Cli::try_parse_from(["carrot-bench", "-c", "--id", "1", "--mode", "tx", "--retry"])
                .unwrap();
        let setup = test_setup(&retry).unwrap();
        assert!(setup.retry_enabled);
        assert!(!setup.reliable);

        let reliable = Cli::try_parse_from([
            "carrot-bench",
            "-c",
            "--id",
            "1",
            "--mode",
            "hybrid",
            "--reliable",
        ])
        .unwrap();
        let setup = test_setup(&reliable).unwrap();
        assert!(setup.retry_enabled);
        assert!(setup.reliable);
        let config = make_config(&reliable, 1, 1472).unwrap();
        assert!(config.retry_enabled());
        assert!(config.reliable);

        let invalid = Cli::try_parse_from([
            "carrot-bench",
            "-c",
            "--id",
            "1",
            "--mode",
            "rx",
            "--reliable",
        ])
        .unwrap();
        assert!(run(invalid).unwrap_err().contains("requires --mode tx"));
    }

    #[test]
    fn server_test_lifecycle_and_id_filtering() {
        let mut state = ReceiverState::new(true);
        assert!(!state.test_active);
        assert!(!state.should_print_periodic_row(true));

        let start = control(MessageType::Start, 7, 0);
        state.handle_payload(&encoded(&start), 0, 0);
        assert!(state.test_active);
        assert_eq!(state.test_id, Some(7));
        assert!(state.should_print_header());
        state.mark_header_printed();
        assert!(!state.should_print_header());
        assert!(state.should_print_periodic_row(true));

        let other = data(8, 0);
        state.handle_payload(&encoded(&other), 1_000_000, 0);
        assert_eq!(state.metrics.other_test_messages, 1);
        assert_eq!(state.metrics.messages_received, 0);

        let stop = control(MessageType::Stop, 7, 1);
        state.handle_payload(&encoded(&stop), 2_000_000, 0);
        assert!(!state.metrics.stop_missing);
        state.finish_test();
        assert!(!state.test_active);
        assert!(state.test_id.is_none());
        assert!(!state.should_print_header());
        assert_eq!(state.metrics.messages_received, 0);
    }

    #[test]
    fn orphan_data_starts_a_test_without_start_message() {
        let mut state = ReceiverState::new(true);
        let message = data(9, 0);
        state.handle_payload(&encoded(&message), 1_000_000, 0);
        assert!(state.test_active);
        assert_eq!(state.metrics.orphan_messages, 1);
        assert!(state.metrics.start_missing);
        assert_eq!(state.metrics.messages_received, 1);
    }

    #[test]
    fn megabit_rate_conversion_and_unthrottled_default() {
        let mut cli =
            Cli::try_parse_from(["carrot-bench", "-c", "--id", "1", "--message-size", "1000"])
                .unwrap();
        assert_eq!(messages_per_second(&cli).unwrap(), None);
        cli.rate_megabits_per_sec = 1.0;
        assert_eq!(messages_per_second(&cli).unwrap(), Some(125.0));
        cli.rate_messages_per_sec = 10;
        assert!(messages_per_second(&cli).is_err());
        cli.rate_messages_per_sec = 0;
        cli.rate_megabits_per_sec = f64::NAN;
        assert!(messages_per_second(&cli).is_err());
    }

    #[test]
    fn retry_exhaustion_is_reported_not_fatal() {
        let transport = UdpTransport::bind(Ipv4Addr::new(239, 255, 0, 99), 0, 256, true).unwrap();
        let mut config = Config::new(1);
        config.strategy = ObservabilityStrategy::Tx;
        config.retry_enabled = true;
        config.total_retries = 0;
        config.retry_period_us = 0;
        let mut core = BenchCore::new(config).unwrap();
        core.queue_message(b"x", 0).unwrap();
        let mut output = [Frame::default(); 1];
        core.flush(&mut output).unwrap();
        core.retry_due(1000).unwrap();
        let mut metrics = Metrics::new(true);
        let mut out = vec![0u8; 256];
        drain_sender_events(&mut core, &transport, &mut out, &mut metrics).unwrap();
        assert_eq!(metrics.retry_exhausted, 1);
        assert_eq!(metrics.summary(1.0).retry_exhausted, 1);
    }

    #[test]
    fn echo_start_queues_echo_and_client_matches_rtt() {
        let mut state = ReceiverState::new(false);
        let setup = TestSetup {
            operation: Operation::Echo,
            message_size: 1,
            ..TestSetup::default()
        };
        let mut setup_bytes = [0u8; SETUP_LEN];
        setup.encode_into(&mut setup_bytes).unwrap();
        let start = BenchMessage {
            message_type: MessageType::Start,
            test_id: 7,
            message_sequence: 0,
            payload: &setup_bytes,
            total_messages: 1,
            total_bytes: 1,
        };
        state.handle_payload(&encoded(&start), 0, 0);
        assert_eq!(state.operation, Operation::Echo);

        let incoming = BenchMessage {
            message_type: MessageType::Data,
            test_id: 7,
            message_sequence: 0,
            payload: b"\0",
            total_messages: 0,
            total_bytes: 0,
        };
        state.handle_payload(&encoded(&incoming), 1_000_000, 0);
        assert_eq!(state.pending_echoes.len(), 1);
        let (_, _, echo_bytes) = &state.pending_echoes[0];
        let (echo, _) = BenchMessage::decode(echo_bytes).unwrap();
        assert_eq!(echo.message_type, MessageType::Echo);
        assert_eq!(echo.payload, b"\0");

        let mut metrics = Metrics::new(false);
        metrics.original_send_times.insert((7, 0), 1_000_000);
        record_client_stats(2, echo_bytes, 2_000_000, 0, &mut metrics);
        assert_eq!(metrics.rtt_samples.get(&2).unwrap(), &[1000]);
    }

    #[test]
    fn latency_table_text_is_compact_and_complete() {
        let mut metrics = Metrics::new(true);
        metrics.record_data(&data(1, 0), 1_000_000, 0);
        metrics.record_data(&data(1, 1), 3_000_000, 0);
        let summary = metrics.summary(1.0);
        assert_eq!(latency_text(&summary), "1000/2000.0/3000/3000/3000");
    }
}
