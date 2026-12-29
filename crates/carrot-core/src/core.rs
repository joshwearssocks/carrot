use crate::config::{Config, ConfigError, ObservabilityStrategy, StaleDataPolicy};
use crate::crc::crc16_ccitt_false;
use crate::frame::{AckFrame, DataFrame, DiscoveryFrame, Frame, Message};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoreError {
    Config(ConfigError),
    QueueFull,
    RetryWindowFull,
    EventQueueFull,
    BufferFull,
    TooManyOrigins,
    InvalidFrame,
    InvalidState,
    /// R1: the reliable receiver tracking table is full. The application is
    /// notified and decides; the feedback frame is not consumed and will be
    /// repeated by the peer.
    TooManyReceivers,
    /// R6.5: `change_id` rejected because the queue or retry window is not empty.
    ChangeIdNotQuiescent,
}

/// Reliable receiver tracking table capacity (R1). Configuration is validated
/// against this bound.
pub const MAX_TRACKED_RECEIVERS: usize = 32;

#[derive(Clone, Copy, Debug)]
struct TrackedReceiver {
    /// 0 marks a vacant slot. Participant ID 0 is a valid ID, so vacancy uses
    /// this companion flag instead.
    occupied: bool,
    id: u16,
    last_feedback_ns: u64,
    stale_announced: bool,
    /// D4: most recent advertised headroom (spec 6.4); `adv_valid` false
    /// until this receiver first advertises. Free bytes scaled: wire value
    /// times 256.
    adv_valid: bool,
    adv_slots: u16,
    adv_bytes: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObservabilityStats {
    pub strategy: ObservabilityStrategy,
    pub retry_enabled: bool,
    pub reliable: bool,
    pub ack_received: u64,
    pub loss_reports_received: u64,
    pub retries_sent: u64,
    pub retry_exhausted: u64,
    pub retry_evicted: u64,
    pub unacknowledged: usize,
    /// R1: with the reliable preset, the maximum across tracked receivers of
    /// retained frames that receiver has not acknowledged. Without tracked
    /// receivers this equals `unacknowledged`.
    pub tx_unconfirmed: u64,
    /// D6: current reliable slow-start admission window (hard cap for
    /// non-reliable senders).
    pub effective_window: u16,
}

impl core::fmt::Display for CoreError {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl From<ConfigError> for CoreError {
    fn from(value: ConfigError) -> Self {
        CoreError::Config(value)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct OwnedMessage<const N: usize> {
    pub sender: u16,
    pub receiver: u16,
    pub first_sequence: u16,
    pub last_sequence: u16,
    pub payload: [u8; N],
    pub payload_len: usize,
    pub origin_ns: u64,
    pub rx_ns: u64,
    pub complete: bool,
}

impl<const N: usize> OwnedMessage<N> {
    pub fn payload(&self) -> &[u8] {
        &self.payload[..self.payload_len]
    }
}

/// Discovery presence information reported for every observed discovery frame
/// (R6.2). The core keeps no peer table; applications build presence from
/// these events.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiscoveryInfo {
    pub sender: u16,
    pub established: bool,
    pub conflict: bool,
    pub announce_request: bool,
    pub id_request: bool,
    pub retry_ordinal: u8,
}

#[derive(Clone, Copy, Debug)]
pub enum CoreEvent<'a, const N: usize> {
    Delivered(Message<'a>),
    DeliveredOwned(OwnedMessage<N>),
    Send(Frame<'a>),
    /// A missing core-sequence range observed by a receiver.
    Gap {
        origin: u16,
        first_missing: u16,
        count: u16,
    },
    RetryExhausted {
        sender: u16,
        sequence: u16,
    },
    Error {
        origin: u16,
        reason: u8,
    },
    /// R6.2: presence event for every observed discovery frame.
    DiscoveryObserved(DiscoveryInfo),
    /// R1: a tracked reliable receiver has been silent past
    /// `receiver_liveness_timeout_us`. The application decides whether to
    /// accept the weakened guarantee; the core never evicts silently.
    ReceiverLiveness {
        receiver: u16,
        since_ns: u64,
    },
    /// R6.4: a discovery conflict backoff expired. The application should
    /// select a new candidate ID (`change_id` + `request_discovery_id`); the
    /// core never reassigns silently.
    RebindNeeded,
}

#[derive(Clone, Copy, Debug)]
struct DeliveryMeta {
    first_sequence: u16,
    last_sequence: u16,
    origin_ns: u64,
    rx_ns: u64,
    late: bool,
}

#[derive(Clone, Copy, Debug)]
struct RetryEntry<'a> {
    frame: Frame<'a>,
    count: u16,
    last_sent_ns: u64,
    requested: bool,
    /// R9: `Queued -> Sent`. Retry-eligible only after first flush handoff.
    sent: bool,
    /// R1: bit `r` set when tracked receiver slot `r` acknowledged this frame
    /// (frame ACK of its sequence or a covering cumulative ACK).
    acked_mask: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiscoveryState {
    Idle,
    Candidate,
    Established,
    Conflict,
}

#[derive(Clone, Copy, Debug)]
struct ReceiverState<
    'a,
    const MAX_FRAMES: usize,
    const REASSEMBLY_SIZE: usize,
    const MAX_DELIVERED: usize,
> {
    id: Option<u16>,
    expected: u16,
    pending: [Option<Frame<'a>>; MAX_FRAMES],
    delivered: [u16; MAX_DELIVERED],
    delivered_len: usize,
    late_delivered: [u16; MAX_DELIVERED],
    late_delivered_len: usize,
    assembly_active: bool,
    assembly_chunk: u32,
    assembly_len: usize,
    assembly_origin_ns: u64,
    assembly_first: u16,
    assembly_last_ns: u64,
    assembly: [u8; REASSEMBLY_SIZE],
    hybrid_count: u32,
    latest_delivered: Option<u16>,
    // R5 session identity.
    epoch_known: bool,
    epoch_bit: bool,
    backward_run: u16,
    backward_run_valid: bool,
    // R2 gap declaration and reporting state.
    gap_open: bool,
    gap_first: u16,
    gap_count: u16,
    gap_reported_ns: Option<u64>,
    holdoff_due_ns: Option<u64>,
    /// REORDER_TIMEOUT hole clock: start of the current pending hole.
    hole_since_ns: Option<u64>,
    /// D1: the current range has emitted its declaration metric event. The
    /// metric belongs to declaration, not detection.
    hole_declared: bool,
    /// D1: the current range was declared with declare-and-advance
    /// (abandoned). Abandoned ranges keep the bounded re-report cadence and
    /// are not closed by arrival-resolution; a covering retransmission or a
    /// slot reset cancels them. Under the reliable preset expected never
    /// advances on timeout, so this stays false and repair closes the range.
    gap_advanced: bool,
}

impl<'a, const MAX_FRAMES: usize, const REASSEMBLY_SIZE: usize, const MAX_DELIVERED: usize>
    ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>
{
    fn new() -> Self {
        Self {
            id: None,
            expected: 0,
            pending: [None; MAX_FRAMES],
            delivered: [0; MAX_DELIVERED],
            delivered_len: 0,
            late_delivered: [0; MAX_DELIVERED],
            late_delivered_len: 0,
            assembly_active: false,
            assembly_chunk: 0,
            assembly_len: 0,
            assembly_origin_ns: 0,
            assembly_first: 0,
            assembly_last_ns: 0,
            assembly: [0; REASSEMBLY_SIZE],
            hybrid_count: 0,
            latest_delivered: None,
            epoch_known: false,
            epoch_bit: false,
            backward_run: 0,
            backward_run_valid: false,
            gap_open: false,
            gap_first: 0,
            gap_count: 0,
            gap_reported_ns: None,
            holdoff_due_ns: None,
            hole_since_ns: None,
            hole_declared: false,
            gap_advanced: false,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct FlushStatus {
    pub sent: usize,
    pub remaining: usize,
}

pub struct Core<
    'a,
    const MAX_FRAMES: usize,
    const MAX_ORIGINS: usize,
    const MAX_DELIVERED: usize,
    const REASSEMBLY_SIZE: usize,
    const MAX_EVENTS: usize,
> {
    config: Config,
    next_sequence: u16,
    sequence_wrapped: bool,
    now_ns: u64,
    discovery_retry_ordinal: u8,
    discovery_state: DiscoveryState,
    last_established_announcement_ns: Option<u64>,
    /// R6 candidate window expiry.
    discovery_window_due_ns: Option<u64>,
    /// R6.4 conflict/rebind backoff expiry.
    rebind_due_ns: Option<u64>,
    /// R6.1 scheduled jittered announcement reply.
    announce_reply_due_ns: Option<u64>,
    queue: [Option<Frame<'a>>; MAX_FRAMES],
    queue_len: usize,
    retry: [Option<RetryEntry<'a>>; MAX_FRAMES],
    ack_received: u64,
    loss_reports_received: u64,
    retries_sent: u64,
    retry_exhausted: u64,
    retry_evicted: u64,
    frames_queued: u64,
    frames_acked: u64,
    /// D6: reliable slow-start admission window, in [floor, RETRY_WINDOW].
    effective_window: usize,
    period_start_ns: u64,
    period_repairs: u64,
    period_ack_base: u64,
    /// D5: timeout-driven repairs already emitted in the current period.
    period_timeout_repairs: u64,
    period_budget: usize,
    last_ack_sequence: Option<u16>,
    last_cumulative_ack: Option<u16>,
    /// R10.2: cumulative-ACK deltas are computed in the sender's own space,
    /// anchored at the first flushed frame.
    first_sent_sequence: Option<u16>,
    exact_ack_overflow: u64,
    receivers: [ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>; MAX_ORIGINS],
    tracked: [TrackedReceiver; MAX_TRACKED_RECEIVERS],
    events: [Option<CoreEvent<'a, REASSEMBLY_SIZE>>; MAX_EVENTS],
    event_head: usize,
    event_len: usize,
}

impl<
        'a,
        const MAX_FRAMES: usize,
        const MAX_ORIGINS: usize,
        const MAX_DELIVERED: usize,
        const REASSEMBLY_SIZE: usize,
        const MAX_EVENTS: usize,
    > Core<'a, MAX_FRAMES, MAX_ORIGINS, MAX_DELIVERED, REASSEMBLY_SIZE, MAX_EVENTS>
{
    pub fn new(config: Config) -> Result<Self, CoreError> {
        config.validate()?;
        Ok(Self {
            next_sequence: config.initial_sequence,
            sequence_wrapped: config.initial_wrapped,
            now_ns: 0,
            discovery_retry_ordinal: 0,
            discovery_state: if config.dynamic_discovery {
                DiscoveryState::Idle
            } else {
                DiscoveryState::Established
            },
            last_established_announcement_ns: None,
            discovery_window_due_ns: None,
            rebind_due_ns: None,
            announce_reply_due_ns: None,
            queue: [None; MAX_FRAMES],
            queue_len: 0,
            retry: [None; MAX_FRAMES],
            ack_received: 0,
            loss_reports_received: 0,
            retries_sent: 0,
            retry_exhausted: 0,
            retry_evicted: 0,
            frames_queued: 0,
            frames_acked: 0,
            effective_window: (config.retry_window / 4).max(1),
            period_start_ns: 0,
            period_repairs: 0,
            period_ack_base: 0,
            period_timeout_repairs: 0,
            period_budget: 1,
            last_ack_sequence: None,
            last_cumulative_ack: None,
            first_sent_sequence: None,
            exact_ack_overflow: 0,
            receivers: ::core::array::from_fn(|_| ReceiverState::new()),
            tracked: [TrackedReceiver {
                occupied: false,
                id: 0,
                last_feedback_ns: 0,
                stale_announced: false,
                adv_valid: false,
                adv_slots: 0,
                adv_bytes: 0,
            }; MAX_TRACKED_RECEIVERS],
            events: [None; MAX_EVENTS],
            event_head: 0,
            event_len: 0,
            config,
        })
    }

    /// Protocol-level `reset` (10.6): clears all protocol state while keeping
    /// configuration and the participant identity.
    pub fn reset(&mut self) {
        self.next_sequence = self.config.initial_sequence;
        self.sequence_wrapped = self.config.initial_wrapped;
        self.queue = [None; MAX_FRAMES];
        self.queue_len = 0;
        self.retry = [None; MAX_FRAMES];
        self.ack_received = 0;
        self.loss_reports_received = 0;
        self.retries_sent = 0;
        self.retry_exhausted = 0;
        self.retry_evicted = 0;
        self.frames_queued = 0;
        self.frames_acked = 0;
        self.effective_window = self.window_floor();
        self.period_start_ns = 0;
        self.period_repairs = 0;
        self.period_ack_base = 0;
        self.period_timeout_repairs = 0;
        self.period_budget = 1;
        self.last_ack_sequence = None;
        self.last_cumulative_ack = None;
        self.first_sent_sequence = None;
        self.exact_ack_overflow = 0;
        self.receivers = ::core::array::from_fn(|_| ReceiverState::new());
        self.tracked = [TrackedReceiver {
            occupied: false,
            id: 0,
            last_feedback_ns: 0,
            stale_announced: false,
            adv_valid: false,
            adv_slots: 0,
            adv_bytes: 0,
        }; MAX_TRACKED_RECEIVERS];
        self.events = [None; MAX_EVENTS];
        self.event_head = 0;
        self.event_len = 0;
        self.discovery_retry_ordinal = 0;
        self.discovery_state = if self.config.dynamic_discovery {
            DiscoveryState::Idle
        } else {
            DiscoveryState::Established
        };
        self.last_established_announcement_ns = None;
        self.discovery_window_due_ns = None;
        self.rebind_due_ns = None;
        self.announce_reply_due_ns = None;
    }

    /// Retained compatibility name for the protocol `reset` operation.
    pub fn reset_for_next_test(&mut self) {
        self.reset();
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn payload_in_use(&self, payload: &[u8]) -> bool {
        if payload.is_empty() {
            return false;
        }
        let start = payload.as_ptr() as usize;
        let end = start.saturating_add(payload.len());
        let mut found = false;
        self.for_each_payload(&mut |candidate| {
            if candidate.is_empty() || found {
                return;
            }
            let candidate_start = candidate.as_ptr() as usize;
            let candidate_end = candidate_start.saturating_add(candidate.len());
            if start < candidate_end && candidate_start < end {
                found = true;
            }
        });
        found
    }

    /// Visit every payload slice the core currently retains a reference to
    /// (send queue, retry buffer, reorder pending, and queued events). This
    /// is the O(frames) primitive buffer owners use to build an in-use
    /// snapshot; `payload_in_use` is the single-slice convenience query on
    /// top of it.
    pub fn for_each_payload(&self, visit: &mut dyn FnMut(&[u8])) {
        fn frame_payload<'a>(frame: &Frame<'a>) -> Option<&'a [u8]> {
            match frame {
                Frame::Data(data) => Some(data.payload),
                _ => None,
            }
        }
        for frame in self.queue.iter().flatten() {
            if let Some(payload) = frame_payload(frame) {
                visit(payload);
            }
        }
        for entry in self.retry.iter().flatten() {
            if let Some(payload) = frame_payload(&entry.frame) {
                visit(payload);
            }
        }
        for state in self.receivers.iter() {
            for frame in state.pending.iter().flatten() {
                if let Some(payload) = frame_payload(frame) {
                    visit(payload);
                }
            }
        }
        for event in self.events.iter().flatten() {
            match event {
                CoreEvent::Send(frame) => {
                    if let Some(payload) = frame_payload(frame) {
                        visit(payload);
                    }
                }
                CoreEvent::Delivered(message) => visit(message.payload),
                _ => {}
            }
        }
    }

    /// General configuration update. Participant-ID changes are rejected here:
    /// `change_id` (9.5) is the only ID-change path.
    pub fn update_config(&mut self, config: Config) -> Result<(), CoreError> {
        if config.participant_id != self.config.participant_id {
            return Err(CoreError::InvalidState);
        }
        config.validate().map_err(CoreError::Config)?;
        self.config = config;
        Ok(())
    }

    /// R6.5: change the participant ID at quiescence. Resets sender and
    /// receiver protocol state; the application then follows the normal
    /// ID_REQUEST / ID_ESTABLISHED flow under the new ID.
    pub fn change_id(&mut self, new_id: u16) -> Result<(), CoreError> {
        let mut updated = self.config;
        updated.participant_id = new_id;
        updated.validate().map_err(CoreError::Config)?;
        if self.queue_len > 0 || self.retry_len() > 0 {
            return Err(CoreError::ChangeIdNotQuiescent);
        }
        self.config = updated;
        self.reset();
        Ok(())
    }

    pub fn queued_len(&self) -> usize {
        self.queue_len
    }

    pub fn retry_len(&self) -> usize {
        self.retry.iter().flatten().count()
    }

    pub fn discovery_state(&self) -> DiscoveryState {
        self.discovery_state
    }

    pub fn observability_stats(&self) -> ObservabilityStats {
        let unacknowledged = self.frames_queued.saturating_sub(self.frames_acked) as usize;
        let mut tx_unconfirmed = unacknowledged as u64;
        if self.config.reliable {
            let tracked = self.tracked_receiver_bits();
            if tracked != 0 {
                let mut max_unconfirmed = 0u64;
                for slot in 0..MAX_TRACKED_RECEIVERS {
                    if !self.tracked[slot].occupied {
                        continue;
                    }
                    let bit = 1u32 << slot;
                    let count = self
                        .retry
                        .iter()
                        .flatten()
                        .filter(|entry| entry.acked_mask & bit == 0)
                        .count() as u64;
                    if count > max_unconfirmed {
                        max_unconfirmed = count;
                    }
                }
                tx_unconfirmed = max_unconfirmed;
            }
        }
        ObservabilityStats {
            strategy: self.config.strategy,
            retry_enabled: self.config.retry_enabled(),
            reliable: self.config.reliable,
            ack_received: self.ack_received,
            loss_reports_received: self.loss_reports_received,
            retries_sent: self.retries_sent,
            retry_exhausted: self.retry_exhausted,
            retry_evicted: self.retry_evicted,
            unacknowledged,
            tx_unconfirmed,
            effective_window: self.admission_window() as u16,
        }
    }

    fn tracking_enabled(&self) -> bool {
        self.config.strategy != ObservabilityStrategy::Rx || self.config.retry_enabled()
    }

    /// R6.3: caller-supplied randomness. With no draw registered the core is
    /// deterministically minimal (zero jitter/draws).
    fn draw(&mut self) -> u64 {
        match self.config.draw {
            Some(function) => function(&mut self.config.draw_state),
            None => 0,
        }
    }

    /// RX has no positive ACK with which to release retry candidates. Keep a
    /// bounded, most-recent-first cache instead of blocking forever. Eviction
    /// releases only retransmission state; the original frame was already sent.
    fn evict_oldest_rx_retry(&mut self) {
        let mut oldest: Option<(usize, u16)> = None;
        for (index, entry) in self.retry.iter().enumerate() {
            let Some(entry) = entry else {
                continue;
            };
            let Frame::Data(data) = entry.frame else {
                continue;
            };
            let age = Self::sequence_distance(data.sequence, self.next_sequence);
            if age < 32768 && oldest.is_none_or(|(_, oldest_age)| age > oldest_age) {
                oldest = Some((index, age));
            }
        }
        if let Some((index, _)) = oldest {
            self.retry[index] = None;
            self.retry_evicted = self.retry_evicted.saturating_add(1);
        }
    }

    fn push_event(&mut self, event: CoreEvent<'a, REASSEMBLY_SIZE>) -> Result<(), CoreError> {
        if self.event_len == MAX_EVENTS {
            return Err(CoreError::EventQueueFull);
        }
        let tail = (self.event_head + self.event_len) % MAX_EVENTS;
        self.events[tail] = Some(event);
        self.event_len += 1;
        Ok(())
    }

    pub fn poll_event(&mut self) -> Option<CoreEvent<'a, REASSEMBLY_SIZE>> {
        if self.event_len == 0 {
            return None;
        }
        let event = self.events[self.event_head].take();
        self.event_head = (self.event_head + 1) % MAX_EVENTS;
        self.event_len -= 1;
        event
    }

    fn next_sequence(sequence: u16) -> u16 {
        sequence.wrapping_add(1)
    }

    fn previous_sequence(sequence: u16) -> u16 {
        sequence.wrapping_sub(1)
    }

    fn sequence_distance(from: u16, to: u16) -> u16 {
        to.wrapping_sub(from)
    }

    fn seq_older_or_equal(candidate: u16, reference: u16) -> bool {
        candidate == reference || Self::sequence_distance(candidate, reference) < 32768
    }

    fn chunk_count(&self, payload_len: usize) -> usize {
        let max_payload = self.config.max_frame_size - 24;
        if payload_len == 0 {
            1
        } else {
            payload_len.div_ceil(max_payload)
        }
    }

    pub fn clock_tick(&mut self, now_ns: u64) {
        self.now_ns = now_ns;
    }

    /// R2.1: the unified time entry point. Drives retry pacing, REORDER_TIMEOUT
    /// gap declaration, loss-report holdoffs and re-reports, discovery windows
    /// and backoffs, and reliable receiver liveness.
    pub fn poll(&mut self, now_ns: u64) -> Result<(), CoreError> {
        self.now_ns = now_ns;
        self.retry_due(now_ns)?;
        self.declare_timeout_holes()?;
        self.check_gap_reports(now_ns)?;
        self.expire_assemblies(now_ns)?;
        self.poll_discovery(now_ns)?;
        self.check_receiver_liveness(now_ns)?;
        Ok(())
    }

    /// D6 floor: one quarter of `RETRY_WINDOW`, at least one frame. The same
    /// derived value bounds the D5 per-period repair budget.
    fn admission_window(&self) -> usize {
        if self.config.reliable {
            self.effective_window
        } else {
            self.config.retry_window.min(MAX_FRAMES)
        }
    }

    fn window_floor(&self) -> usize {
        (self.config.retry_window / 4).max(1)
    }

    /// D6 (spec 7.5): reliable slow-start clocked by RETRY_PERIOD boundaries.
    /// Growth requires acknowledgement progress and zero retransmissions;
    /// any period with a retransmission halves the pipeline depth.
    fn update_repair_window(&mut self, now_ns: u64) {
        if !self.config.retry_enabled() {
            return;
        }
        let period_ns = self.config.retry_period_us as u64 * 1000;
        if now_ns.saturating_sub(self.period_start_ns) < period_ns {
            return;
        }
        if self.config.reliable {
            if self.period_repairs > 0 {
                self.effective_window =
                    (self.effective_window / 2).max(self.window_floor());
            } else if self.frames_acked > self.period_ack_base {
                self.effective_window = (self.effective_window * 2)
                    .min(self.config.retry_window.min(MAX_FRAMES));
            }
        }
        // D5: the per-period timeout-repair budget resets at the boundary.
        self.period_timeout_repairs = 0;
        self.period_budget = (self.config.retry_window / 4).max(1);
        self.period_repairs = 0;
        self.period_ack_base = self.frames_acked;
        self.period_start_ns = now_ns;
    }

    pub fn queue_message_now(&mut self, payload: &'a [u8]) -> Result<(), CoreError> {
        self.queue_message(payload, self.now_ns)
    }

    pub fn queue_message_optional(
        &mut self,
        payload: &'a [u8],
        origin_ns: Option<u64>,
    ) -> Result<(), CoreError> {
        self.queue_message(payload, origin_ns.unwrap_or(self.now_ns))
    }

    pub fn queue_message(&mut self, payload: &'a [u8], origin_ns: u64) -> Result<(), CoreError> {
        self.queue_message_with_tracking(payload, origin_ns, true)
    }

    /// Queue a message whose DATA frames request immediate acknowledgement
    /// even under hybrid observability (see `DataFrame::request_ack`).
    pub fn queue_message_requesting_ack(
        &mut self,
        payload: &'a [u8],
        origin_ns: u64,
    ) -> Result<(), CoreError> {
        self.queue_message_inner(payload, origin_ns, true, true)
    }

    pub fn queue_message_with_tracking(
        &mut self,
        payload: &'a [u8],
        origin_ns: u64,
        track: bool,
    ) -> Result<(), CoreError> {
        self.queue_message_inner(payload, origin_ns, track, false)
    }

    fn queue_message_inner(
        &mut self,
        payload: &'a [u8],
        origin_ns: u64,
        track: bool,
        request_ack: bool,
    ) -> Result<(), CoreError> {
        let chunks = self.chunk_count(payload.len());
        if self.queue_len + chunks > self.config.queue_capacity
            || self.queue_len + chunks > MAX_FRAMES
        {
            return Err(CoreError::QueueFull);
        }
        // R9: window admission counts from queue time (committed storage bound).
        if track
            && self.config.retry_enabled()
            && self.config.strategy != ObservabilityStrategy::Rx
            // R9 hard ring bound (D6 slow-start gates egress in flush, not here).
            && (self.retry_len() + chunks > self.config.retry_window
                || self.retry_len() + chunks > MAX_FRAMES)
        {
            return Err(CoreError::RetryWindowFull);
        }
        // D4 (spec 6.4): reliable-preset clamp to advertised receiver
        // headroom. Receivers that never advertise impose no clamp; the
        // retained-payload byte total is bounded by the minimum advertised
        // byte headroom. Message-granular admission (all chunks or none).
        if self.config.reliable {
            let mut found = false;
            let mut min_slots = u64::MAX;
            let mut min_bytes = u64::MAX;
            for tracked in self.tracked.iter() {
                if tracked.occupied && tracked.adv_valid {
                    found = true;
                    min_slots = min_slots.min(u64::from(tracked.adv_slots));
                    min_bytes = min_bytes.min(u64::from(tracked.adv_bytes));
                }
            }
            if found {
                let outstanding = self.frames_queued.saturating_sub(self.frames_acked);
                if outstanding >= min_slots {
                    return Err(CoreError::RetryWindowFull);
                }
                if self.retained_payload_bytes() >= min_bytes {
                    return Err(CoreError::RetryWindowFull);
                }
            }
        }

        let max_payload = self.config.max_frame_size - 24;
        let mut offset = 0usize;
        let mut chunk = if payload.len() > max_payload { 1 } else { 0 };
        loop {
            let length = if payload.is_empty() {
                0
            } else {
                (payload.len() - offset).min(max_payload)
            };
            let more = offset + length < payload.len();
            let sequence = self.next_sequence;
            let frame = Frame::Data(DataFrame {
                sender: self.config.participant_id,
                sequence,
                chunk,
                more,
                retry: false,
                retry_ordinal: 0,
                // R5: sticky epoch bit for the whole post-wrap epoch.
                rollover: self.sequence_wrapped,
                time_misalign: !self.config.clock_sync,
                request_ack,
                payload: &payload[offset..offset + length],
                crc: crc16_ccitt_false(&payload[offset..offset + length]),
                origin_ns,
            });
            self.queue[self.queue_len] = Some(frame);
            self.queue_len += 1;
            if track && self.tracking_enabled() {
                self.frames_queued = self.frames_queued.saturating_add(1);
                if self.config.strategy == ObservabilityStrategy::Rx
                    && self.retry_len() >= self.config.retry_window.min(MAX_FRAMES)
                {
                    self.evict_oldest_rx_retry();
                }
                // With retry disabled this is count-only observability. If the
                // fixed retransmission array is full, ACK sequence accounting
                // still tracks the count and never applies backpressure.
                if let Some(slot) = self.retry.iter_mut().find(|entry| entry.is_none()) {
                    *slot = Some(RetryEntry {
                        frame,
                        count: 0,
                        last_sent_ns: 0,
                        requested: false,
                        sent: false,
                        acked_mask: 0,
                    });
                }
            }
            if sequence == u16::MAX {
                self.next_sequence = 0;
                self.sequence_wrapped = true;
            } else {
                self.next_sequence = sequence + 1;
            }
            offset += length;
            chunk += 1;
            if payload.is_empty() || offset >= payload.len() {
                break;
            }
        }
        Ok(())
    }

    /// R9: frames handed off by a successful flush transition `Queued -> Sent`
    /// and start their retry clock at the current time.
    pub fn flush(&mut self, out: &mut [Frame<'a>]) -> Result<FlushStatus, CoreError> {
        // D6: slow-start gates EGRESS, not application admission. Queued
        // frames stay in storage (like a TCP socket buffer) until the
        // effective window has room for sent-but-unacknowledged data.
        let mut sent = self.queue_len.min(out.len());
        if self.config.reliable && self.config.retry_enabled() {
            let sent_unacked = self.retry.iter().flatten().filter(|entry| entry.sent).count();
            sent = sent.min(self.effective_window.saturating_sub(sent_unacked));
        }
        for (index, slot) in out.iter_mut().enumerate().take(sent) {
            let frame = self.queue[index].take().expect("queued frame missing");
            if let Frame::Data(data) = frame {
                for entry in self.retry.iter_mut().flatten() {
                    if let Frame::Data(retained) = entry.frame {
                        if retained.sequence == data.sequence && !entry.sent {
                            entry.sent = true;
                            entry.last_sent_ns = self.now_ns;
                        }
                    }
                }
                if self.first_sent_sequence.is_none() {
                    self.first_sent_sequence = Some(data.sequence);
                }
            }
            *slot = frame;
        }
        for index in sent..self.queue_len {
            self.queue[index - sent] = self.queue[index].take();
        }
        for index in self.queue_len - sent..self.queue_len {
            self.queue[index] = None;
        }
        self.queue_len -= sent;
        Ok(FlushStatus {
            sent,
            remaining: self.queue_len,
        })
    }

    pub fn retry_due(&mut self, now_ns: u64) -> Result<(), CoreError> {
        self.now_ns = now_ns;
        if !self.config.retry_enabled() {
            return Ok(());
        }
        self.update_repair_window(now_ns);
        let retry_period_ns = self.config.retry_period_us as u64 * 1000;
        let rx_only = self.config.strategy == ObservabilityStrategy::Rx;
        // Classify due entries, then process oldest-sequence-first so the
        // D5 budget always advances the head of the retry ring.
        let mut slots = [(0usize, 0u16, 0u32, false); MAX_FRAMES];
        let mut due_count = 0usize;
        for index in 0..MAX_FRAMES {
            let Some(entry) = self.retry[index] else {
                continue;
            };
            // R9: Queued entries are never retry-eligible at any age.
            let mut due = false;
            let mut requested = false;
            if entry.sent {
                if entry.requested {
                    // R3: one fast retransmit (original sent, never
                    // retransmitted) is exempt from the floor; every later
                    // retransmission obeys the strict RETRY_PERIOD.
                    if entry.count == 0
                        || now_ns.saturating_sub(entry.last_sent_ns) >= retry_period_ns
                    {
                        due = true;
                        requested = true;
                    }
                } else if !rx_only
                    // Per-entry exponential backoff: the k-th retransmission
                    // waits RETRY_PERIOD * 2^min(k,6). Requested repairs keep
                    // the fast R3 rules so skip reports stay effective.
                    && now_ns.saturating_sub(entry.last_sent_ns)
                        >= retry_period_ns.saturating_mul(1u64 << entry.count.min(6))
                {
                    due = true;
                }
            }
            if !due {
                continue;
            }
            let sequence = match entry.frame {
                Frame::Data(frame) => frame.sequence,
                _ => return Err(CoreError::InvalidState),
            };
            slots[due_count] = (
                index,
                sequence,
                u32::from(self.next_sequence.wrapping_sub(sequence)),
                requested,
            );
            due_count += 1;
        }
        for unsorted in 1..due_count {
            let candidate = slots[unsorted];
            let mut shifted = unsorted;
            while shifted > 0 && slots[shifted - 1].2 < candidate.2 {
                slots[shifted] = slots[shifted - 1];
                shifted -= 1;
            }
            slots[shifted] = candidate;
        }
        let mut budget =
            self.period_budget.saturating_sub(self.period_timeout_repairs as usize);
        for candidate_index in 0..due_count {
            let (index, sequence, _, requested) = slots[candidate_index];
            let Some(mut entry) = self.retry[index] else {
                continue;
            };
            if !self.config.reliable && entry.count >= self.config.total_retries {
                self.push_event(CoreEvent::RetryExhausted {
                    sender: self.config.participant_id,
                    sequence,
                })?;
                self.retry_exhausted = self.retry_exhausted.saturating_add(1);
                self.retry[index] = None;
                continue;
            }
            // D5: requested (NACK/fast) retransmissions are exempt from the
            // budget; timeout-driven repairs are limited per period.
            if !requested && budget == 0 {
                continue;
            }
            let mut retry = entry.frame;
            if let Frame::Data(ref mut data) = retry {
                data.retry = true;
                data.retry_ordinal = data.retry_ordinal.wrapping_add(1);
            }
            self.push_event(CoreEvent::Send(retry))?;
            self.retries_sent = self.retries_sent.saturating_add(1);
            self.period_repairs = self.period_repairs.saturating_add(1);
            if !requested {
                budget -= 1;
                self.period_timeout_repairs = self.period_timeout_repairs.saturating_add(1);
            }
            entry.frame = retry;
            entry.count = if self.config.reliable {
                entry.count.saturating_add(1)
            } else {
                entry.count + 1
            };
            entry.last_sent_ns = now_ns;
            entry.requested = false;
            self.retry[index] = Some(entry);
        }
        Ok(())
    }

    fn receiver_slot(&mut self, origin: u16) -> Result<usize, CoreError> {
        if let Some(index) = self
            .receivers
            .iter()
            .position(|state| state.id == Some(origin))
        {
            return Ok(index);
        }
        if let Some(index) = self.receivers.iter().position(|state| state.id.is_none()) {
            self.receivers[index] = ReceiverState::new();
            self.receivers[index].id = Some(origin);
            self.receivers[index].expected = self.config.initial_sequence;
            return Ok(index);
        }
        Err(CoreError::TooManyOrigins)
    }

    /// R5: atomic per-origin slot reset. All receiver state for one origin is
    /// cleared together and re-anchored at `expected` with the given epoch bit.
    fn reset_receiver_slot(&mut self, slot: usize, expected: u16, epoch_bit: bool) {
        let id = self.receivers[slot].id;
        self.receivers[slot] = ReceiverState::new();
        self.receivers[slot].id = id;
        self.receivers[slot].expected = expected;
        self.receivers[slot].epoch_known = true;
        self.receivers[slot].epoch_bit = epoch_bit;
    }

    fn is_delivered(
        state: &ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>,
        sequence: u16,
    ) -> bool {
        state.delivered[..state.delivered_len].contains(&sequence)
    }

    fn mark_delivered(
        state: &mut ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>,
        sequence: u16,
    ) {
        if MAX_DELIVERED == 0 {
            return;
        }
        if state.delivered_len == MAX_DELIVERED {
            for index in 1..MAX_DELIVERED {
                state.delivered[index - 1] = state.delivered[index];
            }
            state.delivered_len -= 1;
        }
        state.delivered[state.delivered_len] = sequence;
        state.delivered_len += 1;
    }

    fn is_late_delivered(
        state: &ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>,
        sequence: u16,
    ) -> bool {
        state.late_delivered[..state.late_delivered_len].contains(&sequence)
    }

    fn mark_late_delivered(
        state: &mut ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>,
        sequence: u16,
    ) {
        if MAX_DELIVERED == 0 {
            return;
        }
        if state.late_delivered_len == MAX_DELIVERED {
            for index in 1..MAX_DELIVERED {
                state.late_delivered[index - 1] = state.late_delivered[index];
            }
            state.late_delivered_len -= 1;
        }
        state.late_delivered[state.late_delivered_len] = sequence;
        state.late_delivered_len += 1;
    }

    fn pending_insert(
        state: &mut ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>,
        frame: Frame<'a>,
    ) -> Result<(), CoreError> {
        if let Some(slot) = state.pending.iter_mut().find(|entry| entry.is_none()) {
            *slot = Some(frame);
            Ok(())
        } else {
            Err(CoreError::BufferFull)
        }
    }

    fn pending_take(
        state: &mut ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>,
        sequence: u16,
    ) -> Option<Frame<'a>> {
        let index = state.pending.iter().position(
            |entry| matches!(entry, Some(Frame::Data(data)) if data.sequence == sequence),
        )?;
        state.pending[index].take()
    }

    fn contains_pending(
        state: &ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>,
        sequence: u16,
    ) -> bool {
        state
            .pending
            .iter()
            .any(|entry| matches!(entry, Some(Frame::Data(data)) if data.sequence == sequence))
    }

    pub fn receive_frame(&mut self, frame: Frame<'a>, rx_ns: u64) -> Result<(), CoreError> {
        // R10.1 per-input-frame atomicity: reserve enough event capacity for
        // this frame's worst-case event count before committing any state. If
        // capacity is insufficient, abort with no state change so the peer's
        // normal retry can recover the frame later.
        let reserve = match frame {
            Frame::Data(data) => self.data_event_reserve(data),
            Frame::Ack(_) => 0,
            Frame::Discovery(_) => 5,
        };
        if self.event_len + reserve > MAX_EVENTS {
            return Err(CoreError::EventQueueFull);
        }
        self.now_ns = rx_ns;
        match frame {
            Frame::Ack(ack) => self.accept_ack(ack),
            Frame::Discovery(discovery) => self.accept_discovery(discovery, rx_ns),
            Frame::Data(data) => self.receive_data(data, rx_ns),
        }
    }

    /// Worst-case event count for one incoming data frame: error or gap event,
    /// NACK chunks, delivery, assembly error, duplicate assist, hybrid ACK.
    fn data_event_reserve(&self, data: DataFrame<'a>) -> usize {
        if data.crc != crc16_ccitt_false(data.payload) {
            return 1;
        }
        let expected = self
            .receivers
            .iter()
            .find(|state| state.id == Some(data.sender))
            .map(|state| state.expected)
            .unwrap_or(self.config.initial_sequence);
        let distance = Self::sequence_distance(expected, data.sequence);
        let declared = if distance >= 32768 { 0 } else { distance };
        1 + usize::from(declared.div_ceil(255)) + 4
    }

    /// Transport-reported core error for one batch entry that failed core
    /// frame rules while its envelope stayed valid (R8.2 per-entry isolation).
    pub fn note_frame_parse_error(&mut self) -> Result<(), CoreError> {
        self.push_event(CoreEvent::Error {
            origin: 0,
            reason: 14,
        })
    }

    fn receive_data(&mut self, data: DataFrame<'a>, rx_ns: u64) -> Result<(), CoreError> {
        let origin = data.sender;
        if data.sender == self.config.participant_id {
            // R6 addendum: foreign non-loopback use of our own participant ID
            // raises an ID-conflict event and is never silently dropped; the
            // revealing frame is still processed normally.
            self.push_event(CoreEvent::Error {
                origin: self.config.participant_id,
                reason: 8,
            })?;
        }
        let slot = self.receiver_slot(origin)?;
        if data.crc != crc16_ccitt_false(data.payload) {
            return self.push_event(CoreEvent::Error { origin, reason: 1 });
        }

        // R5: sticky epoch bit classification.
        let (epoch_known, epoch_bit) = (
            self.receivers[slot].epoch_known,
            self.receivers[slot].epoch_bit,
        );
        let mut force_backward = false;
        if epoch_known {
            if epoch_bit && !data.rollover {
                if data.retry {
                    // A retry inherits its bit unchanged: a bit-0 retry seen
                    // past the wrap is a stale pre-wrap copy, not instance
                    // evidence. Never reset, never deliver as new.
                    force_backward = true;
                } else {
                    // Definite new instance: atomic slot reset, then this frame
                    // is the new instance's first frame.
                    self.reset_receiver_slot(slot, data.sequence, false);
                }
            } else if !epoch_bit && data.rollover {
                // Wrap of the continuing instance.
                self.receivers[slot].epoch_bit = true;
            }
        } else {
            self.receivers[slot].epoch_known = true;
            self.receivers[slot].epoch_bit = data.rollover;
        }

        let expected = self.receivers[slot].expected;
        let sequence = data.sequence;
        if force_backward {
            return self.handle_backward(slot, &data, rx_ns);
        }

        if sequence == expected {
            self.receivers[slot].backward_run_valid = false;
            self.accept_data(slot, data, rx_ns)?;
            self.receivers[slot].expected = Self::next_sequence(expected);
            self.release_pending(slot)?;
            self.maybe_hybrid_ack(slot, &data, rx_ns)?;
        } else {
            let distance = Self::sequence_distance(expected, sequence);
            if distance >= 32768 {
                // R4: the backward half-space is never delivered as a new
                // sequence, regardless of delivered-history contents.
                return self.handle_backward(slot, &data, rx_ns);
            }
            if Self::is_delivered(&self.receivers[slot], sequence)
                || Self::contains_pending(&self.receivers[slot], sequence)
            {
                self.duplicate_assist(slot, &data, rx_ns)?;
                return Ok(());
            }
            if distance <= self.config.reorder_window as u16 {
                // D1: the buffered arrival jumped over expected and detects
                // the range [expected, sequence). The REORDER_TIMEOUT hole
                // clock starts at first evidence of the hole.
                if self.receivers[slot].hole_since_ns.is_none() {
                    self.receivers[slot].hole_since_ns = Some(self.now_ns);
                }
                Self::pending_insert(&mut self.receivers[slot], Frame::Data(data))?;
                self.detect_hole(slot, sequence)?;
                self.check_hole_resolved(slot)?;
                return Ok(());
            }
            // R2: window overflow => declare and advance. Applies to fragments
            // as well as unfragmented frames (clause 4).
            self.declare_gap(slot, expected, distance)?;
            self.receivers[slot].gap_advanced = true;
            if self.receivers[slot].assembly_active {
                Self::reset_assembly(&mut self.receivers[slot]);
                self.push_event(CoreEvent::Error { origin, reason: 12 })?;
            }
            self.receivers[slot].pending = [None; MAX_FRAMES];
            self.receivers[slot].hole_since_ns = None;
            self.receivers[slot].expected = sequence;
            self.accept_data(slot, data, rx_ns)?;
            self.receivers[slot].expected = Self::next_sequence(sequence);
            self.release_pending(slot)?;
            self.maybe_hybrid_ack(slot, &data, rx_ns)?;
        }
        Ok(())
    }

    /// R4 + R5: backward half-space handling.
    fn handle_backward(
        &mut self,
        slot: usize,
        data: &DataFrame<'a>,
        rx_ns: u64,
    ) -> Result<(), CoreError> {
        // R5.3: consecutive-run rule. Two advancing non-retry frames within
        // the backward half-space can only mean stale receiver state.
        if !data.retry {
            if self.receivers[slot].backward_run_valid
                && data.sequence == Self::next_sequence(self.receivers[slot].backward_run)
            {
                self.reset_receiver_slot(slot, data.sequence, data.rollover);
                self.accept_data(slot, *data, rx_ns)?;
                self.receivers[slot].expected = Self::next_sequence(data.sequence);
                self.release_pending(slot)?;
                self.maybe_hybrid_ack(slot, data, rx_ns)?;
                return Ok(());
            }
            self.receivers[slot].backward_run = data.sequence;
            self.receivers[slot].backward_run_valid = true;
        } else if self.receivers[slot].gap_open {
            // A retransmission covering an open declared gap cancels its report
            // and any pending re-declaration (R2 clause 2).
            if Self::sequence_distance(self.receivers[slot].gap_first, data.sequence)
                < self.receivers[slot].gap_count
            {
                self.receivers[slot].gap_open = false;
                self.receivers[slot].holdoff_due_ns = None;
                self.receivers[slot].gap_reported_ns = None;
                self.receivers[slot].hole_declared = false;
                self.receivers[slot].gap_advanced = false;
            }
        }

        // Release-assist ACKs, emitted only when the epoch bit matches, so a
        // stale instance can never release a current instance's buffers.
        self.duplicate_assist(slot, data, rx_ns)?;

        // Stale policy effects: a skipped frame arriving late may be delivered
        // at most once under ALL, never under DROP, and never as a new sequence.
        if self.config.stale_policy == StaleDataPolicy::All
            && !Self::is_delivered(&self.receivers[slot], data.sequence)
            && !Self::is_late_delivered(&self.receivers[slot], data.sequence)
        {
            Self::mark_late_delivered(&mut self.receivers[slot], data.sequence);
            self.deliver_borrowed_message(
                slot,
                data.payload,
                DeliveryMeta {
                    first_sequence: data.sequence,
                    last_sequence: data.sequence,
                    origin_ns: data.origin_ns,
                    rx_ns,
                    late: true,
                },
            )?;
        }
        Ok(())
    }

    /// R4: release-assist acknowledgement shapes. TX frame-ACKs the sequence;
    /// hybrid sends a cumulative watermark ACK at `expected - 1`; RX is
    /// silent. Emission requires a matching epoch bit.
    fn duplicate_assist(
        &mut self,
        slot: usize,
        data: &DataFrame<'a>,
        rx_ns: u64,
    ) -> Result<(), CoreError> {
        let state = &self.receivers[slot];
        if state.epoch_known && state.epoch_bit != data.rollover {
            return Ok(());
        }
        match self.config.strategy {
            // D2: RX answers a release-assist duplicate of a flagged frame
            // with the single frame acknowledgement (opt-in exception).
            ObservabilityStrategy::Rx => {
                if data.request_ack {
                    self.send_frame_ack(slot, data, rx_ns)?;
                }
                Ok(())
            }
            ObservabilityStrategy::Tx => self.send_frame_ack(slot, data, rx_ns),
            ObservabilityStrategy::Hybrid => {
                let mut ack = AckFrame {
                    receiver: self.config.participant_id,
                    origin: data.sender,
                    sequence: Self::previous_sequence(self.receivers[slot].expected),
                    ok: true,
                    late: false,
                    skipped: false,
                    cumulative: true,
                    time_misalign: !self.config.clock_sync,
                    has_timestamp: self.config.latency_metrics,
                    missed: 0,
                    rx_ns,
                    flow_control: false,
                    free_slots: 0,
                    free_bytes: 0,
                };
                self.apply_flow_control(slot, &mut ack);
                self.push_event(CoreEvent::Send(Frame::Ack(ack)))
            }
        }
    }

    /// D1 (spec 7.1): a forward-jump arrival detects [expected, arriving) and
    /// reports it immediately under every strategy (RX behind the holdoff,
    /// which starts at detection). No gap metric event, no expected advance.
    /// An arrival that extends an already-open range purchases no fresh
    /// report; the shared re-report bound governs.
    fn detect_hole(&mut self, slot: usize, arriving: u16) -> Result<(), CoreError> {
        let expected = self.receivers[slot].expected;
        let distance = Self::sequence_distance(expected, arriving);
        if distance == 0 {
            return Ok(());
        }
        let open = self.receivers[slot].gap_open;
        if !open {
            self.open_gap_report(slot, expected, distance)?;
            return Ok(());
        }
        let first = self.receivers[slot].gap_first;
        let count = self.receivers[slot].gap_count;
        let span = Self::sequence_distance(first, arriving);
        if span > count {
            self.receivers[slot].gap_count = span;
        }
        Ok(())
    }

    /// D1: resolution. Once every position of the open range has arrived
    /// (buffered in pending or released through expected), the range closes
    /// silently: an unfired RX holdoff report is cancelled and re-reporting
    /// stops. Abandoned (declare-and-advance) ranges are exempt: they keep
    /// the bounded re-report cadence until a covering retransmission arrives.
    /// Under the reliable preset expected never advances on timeout, so a
    /// passed position there is always genuine delivery.
    fn check_hole_resolved(&mut self, slot: usize) -> Result<(), CoreError> {
        let state = &self.receivers[slot];
        if !state.gap_open || state.gap_advanced {
            return Ok(());
        }
        let first = state.gap_first;
        let count = state.gap_count;
        let expected = state.expected;
        for offset in 0..count {
            let sequence = first.wrapping_add(offset);
            let passed = Self::sequence_distance(expected, sequence) >= 32768;
            if !passed && !Self::contains_pending(state, sequence) {
                return Ok(());
            }
        }
        let state = &mut self.receivers[slot];
        state.gap_open = false;
        state.holdoff_due_ns = None;
        state.gap_reported_ns = None;
        state.hole_declared = false;
        Ok(())
    }

    /// D4 (spec 6.4): receiver headroom, measured when the acknowledgement
    /// coverage is computed: free reorder-window slots and free reassembly
    /// bytes in 256-byte units, saturating. Positive acknowledgements only;
    /// loss reports omit the block.
    fn apply_flow_control(&self, slot: usize, ack: &mut AckFrame) {
        if !self.config.flow_control_advertise {
            return;
        }
        let state = &self.receivers[slot];
        let used = state.pending.iter().filter(|entry| entry.is_some()).count();
        ack.flow_control = true;
        ack.free_slots = self
            .config
            .reorder_window
            .saturating_sub(used)
            .min(u16::MAX as usize) as u16;
        let free = self.config.reassembly_buffer_size.saturating_sub(state.assembly_len) / 256;
        ack.free_bytes = free.min(u16::MAX as usize) as u16;
    }

    fn release_pending(&mut self, slot: usize) -> Result<(), CoreError> {
        loop {
            let expected = self.receivers[slot].expected;
            let Some(frame) = Self::pending_take(&mut self.receivers[slot], expected) else {
                break;
            };
            let Frame::Data(data) = frame else {
                return Err(CoreError::InvalidState);
            };
            self.accept_data(slot, data, self.now_ns)?;
            self.receivers[slot].expected = Self::next_sequence(expected);
            self.maybe_hybrid_ack(slot, &data, self.now_ns)?;
        }
        // The hole clock follows expected: it stops when nothing is pending
        // and restarts when a new hole is in front of the window.
        if self.receivers[slot]
            .pending
            .iter()
            .all(|entry| entry.is_none())
        {
            self.receivers[slot].hole_since_ns = None;
        } else {
            self.receivers[slot].hole_since_ns = Some(self.now_ns);
        }
        self.check_hole_resolved(slot)?;
        Ok(())
    }

    fn reset_assembly(state: &mut ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>) {
        state.assembly_active = false;
        state.assembly_chunk = 0;
        state.assembly_len = 0;
        state.assembly_origin_ns = 0;
        state.assembly_first = 0;
        state.assembly_last_ns = 0;
    }

    fn accept_data(
        &mut self,
        slot: usize,
        data: DataFrame<'a>,
        rx_ns: u64,
    ) -> Result<(), CoreError> {
        let origin = data.sender;
        let late = self.data_is_late(&data, rx_ns);
        Self::mark_delivered(&mut self.receivers[slot], data.sequence);
        if self.config.strategy == ObservabilityStrategy::Tx {
            self.send_frame_ack(slot, &data, rx_ns)?;
        }
        if self.config.strategy == ObservabilityStrategy::Rx && data.request_ack {
            // D2: RX single-frame acknowledgement is the opt-in exception to
            // RX silence.
            self.send_frame_ack(slot, &data, rx_ns)?;
        }

        if data.chunk == 0 {
            if self.receivers[slot].assembly_active {
                Self::reset_assembly(&mut self.receivers[slot]);
                self.push_event(CoreEvent::Error { origin, reason: 4 })?;
            }
            self.deliver_borrowed_message(
                slot,
                data.payload,
                DeliveryMeta {
                    first_sequence: data.sequence,
                    last_sequence: data.sequence,
                    origin_ns: data.origin_ns,
                    rx_ns,
                    late,
                },
            )?;
        } else if data.chunk == 1 {
            if self.receivers[slot].assembly_active || !data.more {
                Self::reset_assembly(&mut self.receivers[slot]);
                self.push_event(CoreEvent::Error { origin, reason: 5 })?;
            } else if data.payload.len() > self.config.reassembly_buffer_size.min(REASSEMBLY_SIZE) {
                Self::reset_assembly(&mut self.receivers[slot]);
                self.push_event(CoreEvent::Error { origin, reason: 10 })?;
            } else {
                let state = &mut self.receivers[slot];
                state.assembly_active = true;
                state.assembly_chunk = 1;
                state.assembly_len = data.payload.len();
                state.assembly[..data.payload.len()].copy_from_slice(data.payload);
                state.assembly_origin_ns = data.origin_ns;
                state.assembly_first = data.sequence;
                state.assembly_last_ns = rx_ns;
            }
        } else {
            let mut assembled = [0u8; REASSEMBLY_SIZE];
            let mut complete = false;
            let mut first = 0u16;
            let mut origin_ns = 0u64;
            let mut length = 0usize;
            {
                let state = &mut self.receivers[slot];
                if !state.assembly_active || data.chunk != state.assembly_chunk + 1 {
                    Self::reset_assembly(state);
                    self.push_event(CoreEvent::Error { origin, reason: 6 })?;
                } else if state.assembly_len + data.payload.len()
                    > self.config.reassembly_buffer_size.min(REASSEMBLY_SIZE)
                {
                    Self::reset_assembly(state);
                    self.push_event(CoreEvent::Error { origin, reason: 11 })?;
                } else {
                    let start = state.assembly_len;
                    state.assembly[start..start + data.payload.len()].copy_from_slice(data.payload);
                    state.assembly_len += data.payload.len();
                    state.assembly_chunk = data.chunk;
                    state.assembly_last_ns = rx_ns;
                    if !data.more {
                        first = state.assembly_first;
                        origin_ns = state.assembly_origin_ns;
                        length = state.assembly_len;
                        assembled[..length].copy_from_slice(&state.assembly[..length]);
                        complete = true;
                    }
                }
            }
            if complete {
                self.deliver_owned_message(
                    slot,
                    &assembled[..length],
                    DeliveryMeta {
                        first_sequence: first,
                        last_sequence: data.sequence,
                        origin_ns,
                        rx_ns,
                        late,
                    },
                )?;
                Self::reset_assembly(&mut self.receivers[slot]);
            }
        }
        Ok(())
    }

    fn data_is_late(&self, data: &DataFrame<'a>, rx_ns: u64) -> bool {
        self.config.clock_sync
            && rx_ns >= data.origin_ns
            && rx_ns - data.origin_ns > self.config.latency_deadline_us as u64 * 1000
    }

    fn prepare_delivery(&mut self, slot: usize, meta: DeliveryMeta) -> Result<bool, CoreError> {
        let origin = self.receivers[slot].id.unwrap_or(0);
        if meta.late && self.config.stale_policy == StaleDataPolicy::Drop {
            self.push_event(CoreEvent::Error { origin, reason: 20 })?;
            return Ok(false);
        }
        if self.config.stale_policy == StaleDataPolicy::Latest {
            if let Some(latest) = self.receivers[slot].latest_delivered {
                if meta.first_sequence != latest
                    && Self::seq_older_or_equal(meta.first_sequence, latest)
                {
                    self.push_event(CoreEvent::Error { origin, reason: 21 })?;
                    return Ok(false);
                }
            }
            let mut candidates = self.receivers[slot].pending;
            for entry in &mut candidates {
                if let Some(Frame::Data(data)) = entry {
                    if Self::seq_older_or_equal(data.sequence, meta.last_sequence) {
                        *entry = None;
                    }
                }
            }
            self.receivers[slot].pending = candidates;
        }
        Ok(true)
    }

    fn deliver_borrowed_message(
        &mut self,
        slot: usize,
        payload: &'a [u8],
        meta: DeliveryMeta,
    ) -> Result<(), CoreError> {
        if !self.prepare_delivery(slot, meta)? {
            return Ok(());
        }
        let origin = self.receivers[slot].id.unwrap_or(0);
        let receiver = self.config.participant_id;
        self.push_event(CoreEvent::Delivered(Message {
            sender: origin,
            receiver,
            first_sequence: meta.first_sequence,
            last_sequence: meta.last_sequence,
            payload,
            origin_ns: meta.origin_ns,
            rx_ns: meta.rx_ns,
            complete: true,
        }))?;
        self.receivers[slot].latest_delivered = Some(meta.last_sequence);
        Ok(())
    }

    fn deliver_owned_message(
        &mut self,
        slot: usize,
        payload: &[u8],
        meta: DeliveryMeta,
    ) -> Result<(), CoreError> {
        if !self.prepare_delivery(slot, meta)? {
            return Ok(());
        }
        if payload.len() > self.config.reassembly_buffer_size.min(REASSEMBLY_SIZE) {
            return Err(CoreError::BufferFull);
        }
        let origin = self.receivers[slot].id.unwrap_or(0);
        let receiver = self.config.participant_id;
        let mut message = OwnedMessage {
            sender: origin,
            receiver,
            first_sequence: meta.first_sequence,
            last_sequence: meta.last_sequence,
            payload: [0; REASSEMBLY_SIZE],
            payload_len: payload.len(),
            origin_ns: meta.origin_ns,
            rx_ns: meta.rx_ns,
            complete: true,
        };
        message.payload[..payload.len()].copy_from_slice(payload);
        self.push_event(CoreEvent::DeliveredOwned(message))?;
        self.receivers[slot].latest_delivered = Some(meta.last_sequence);
        Ok(())
    }

    fn send_frame_ack(
        &mut self,
        slot: usize,
        data: &DataFrame<'a>,
        rx_ns: u64,
    ) -> Result<(), CoreError> {
        let origin = data.sender;
        let late = self.data_is_late(data, rx_ns);
        let mut ack = AckFrame {
            receiver: self.config.participant_id,
            origin,
            sequence: data.sequence,
            ok: true,
            late,
            skipped: false,
            cumulative: false,
            time_misalign: !self.config.clock_sync || rx_ns < data.origin_ns,
            has_timestamp: self.config.latency_metrics,
            missed: 0,
            rx_ns,
            flow_control: false,
            free_slots: 0,
            free_bytes: 0,
        };
        self.apply_flow_control(slot, &mut ack);
        self.push_event(CoreEvent::Send(Frame::Ack(ack)))
    }

    fn maybe_hybrid_ack(
        &mut self,
        slot: usize,
        data: &DataFrame<'a>,
        rx_ns: u64,
    ) -> Result<(), CoreError> {
        if self.config.strategy != ObservabilityStrategy::Hybrid {
            return Ok(());
        }
        let triggered = {
            let state = &mut self.receivers[slot];
            state.hybrid_count += 1;
            state.hybrid_count >= self.config.hybrid_ack_interval
                || data.request_ack
                || (data.chunk > 0 && !data.more)
        };
        if triggered {
            let mut ack = AckFrame {
                receiver: self.config.participant_id,
                origin: data.sender,
                sequence: Self::previous_sequence(self.receivers[slot].expected),
                ok: true,
                late: false,
                skipped: false,
                cumulative: true,
                time_misalign: !self.config.clock_sync || rx_ns < data.origin_ns,
                has_timestamp: self.config.latency_metrics,
                missed: 0,
                rx_ns,
                flow_control: false,
                free_slots: 0,
                free_bytes: 0,
            };
            self.apply_flow_control(slot, &mut ack);
            self.receivers[slot].hybrid_count = 0;
            self.push_event(CoreEvent::Send(Frame::Ack(ack)))?;
        }
        Ok(())
    }

    pub fn flush_hybrid_acks(&mut self) -> Result<(), CoreError> {
        if self.config.strategy != ObservabilityStrategy::Hybrid {
            return Ok(());
        }
        for slot in 0..MAX_ORIGINS {
            let state = &self.receivers[slot];
            if state.hybrid_count == 0 {
                continue;
            }
            let origin = state.id.unwrap_or(0);
            let mut ack = AckFrame {
                receiver: self.config.participant_id,
                origin,
                sequence: Self::previous_sequence(state.expected),
                ok: true,
                late: false,
                skipped: false,
                cumulative: true,
                time_misalign: !self.config.clock_sync,
                has_timestamp: self.config.latency_metrics,
                missed: 0,
                rx_ns: self.now_ns,
                flow_control: false,
                free_slots: 0,
                free_bytes: 0,
            };
            self.apply_flow_control(slot, &mut ack);
            self.push_event(CoreEvent::Send(Frame::Ack(ack)))?;
            self.receivers[slot].hybrid_count = 0;
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // R2 gap declaration, holdoff, and re-declaration.
    // ------------------------------------------------------------------

    /// Declare a gap (spec 7.1): emit the coalesced metric event once, then
    /// open the reporting phase for the range.
    fn declare_gap(
        &mut self,
        slot: usize,
        first_missing: u16,
        count: u16,
    ) -> Result<(), CoreError> {
        let origin = self.receivers[slot].id.unwrap_or(0);
        self.push_event(CoreEvent::Gap {
            origin,
            first_missing,
            count,
        })?;
        self.receivers[slot].hole_declared = true;
        self.open_gap_report(slot, first_missing, count)
    }

    /// D1: reporting phase for one range (detected or declared): one report,
    /// either immediately or behind the RX holdoff. The shared
    /// once-per-REORDER_TIMEOUT re-report bound in check_gap_reports governs
    /// from here.
    fn open_gap_report(
        &mut self,
        slot: usize,
        first_missing: u16,
        count: u16,
    ) -> Result<(), CoreError> {
        let delay_us = self.effective_nack_delay_us();
        let holdoff = if self.config.strategy == ObservabilityStrategy::Rx && delay_us > 0 {
            let draw = if self.config.draw.is_some() {
                self.draw() % (delay_us as u64 + 1)
            } else {
                // Deterministic default without a registered draw: no delay.
                0
            };
            Some(self.now_ns.saturating_add(draw * 1000))
        } else {
            None
        };
        // A zero-jitter draw reports immediately rather than waiting for the
        // next poll; only a strictly future holdoff defers the report.
        let holdoff = holdoff.filter(|due| *due > self.now_ns);
        {
            let state = &mut self.receivers[slot];
            state.gap_open = true;
            state.gap_first = first_missing;
            state.gap_count = count;
            state.gap_reported_ns = None;
            state.gap_advanced = false;
            state.holdoff_due_ns = holdoff;
        }
        if holdoff.is_none() {
            self.emit_gap_report(slot)?;
        }
        Ok(())
    }

    fn effective_nack_delay_us(&self) -> u32 {
        let cap = (self.config.latency_deadline_us as u64
            * self.config.nack_delay_deadline_percent as u64
            / 100) as u32;
        self.config.nack_report_delay_us.min(cap)
    }

    fn emit_gap_report(&mut self, slot: usize) -> Result<(), CoreError> {
        let origin = self.receivers[slot].id.unwrap_or(0);
        let first = self.receivers[slot].gap_first;
        let mut remaining = self.receivers[slot].gap_count;
        let mut sequence = first;
        while remaining > 0 {
            let chunk = remaining.min(255);
            let ack = AckFrame {
                receiver: self.config.participant_id,
                origin,
                sequence,
                ok: false,
                late: false,
                skipped: true,
                cumulative: false,
                time_misalign: !self.config.clock_sync,
                has_timestamp: self.config.latency_metrics,
                missed: chunk as u8,
                rx_ns: self.now_ns,
                flow_control: false,
                free_slots: 0,
                free_bytes: 0,
            };
            self.push_event(CoreEvent::Send(Frame::Ack(ack)))?;
            sequence = sequence.wrapping_add(chunk);
            remaining -= chunk;
        }
        self.receivers[slot].gap_reported_ns = Some(self.now_ns);
        Ok(())
    }

    /// R2 clause 1: a silent in-window hole becomes a declared gap once
    /// REORDER_TIMEOUT elapses without the missing frames arriving.
    fn declare_timeout_holes(&mut self) -> Result<(), CoreError> {
        let timeout_ns = self.config.reorder_timeout_us as u64 * 1000;
        for slot in 0..MAX_ORIGINS {
            if self.receivers[slot].id.is_none() {
                continue;
            }
            let hole = match self.receivers[slot].hole_since_ns {
                Some(hole) if self.now_ns.saturating_sub(hole) >= timeout_ns => hole,
                _ => continue,
            };
            let _ = hole;
            // Declare the smallest pending hole and advance.
            let expected = self.receivers[slot].expected;
            let mut first: Option<u16> = None;
            let mut first_distance = u16::MAX;
            for entry in self.receivers[slot].pending.iter().flatten() {
                if let Frame::Data(data) = entry {
                    let distance = Self::sequence_distance(expected, data.sequence);
                    if distance < first_distance {
                        first = Some(data.sequence);
                        first_distance = distance;
                    }
                }
            }
            if let Some(first) = first {
                if self.config.reliable {
                    // D3 (spec 7.1): reliable never abandons through the
                    // watermark. Timeout declaration does NOT advance expected
                    // past unresolved holes; the range stays reported under
                    // the shared bound (check_gap_reports paces re-reports)
                    // and the cumulative ACK watermark therefore remains
                    // below the oldest hole.
                    if !self.receivers[slot].gap_open {
                        self.open_gap_report(slot, expected, first_distance)?;
                    }
                    if !self.receivers[slot].hole_declared {
                        self.receivers[slot].hole_declared = true;
                        let origin = self.receivers[slot].id.unwrap_or(0);
                        self.push_event(CoreEvent::Gap {
                            origin,
                            first_missing: expected,
                            count: first_distance,
                        })?;
                    }
                    self.receivers[slot].hole_since_ns = None;
                    continue;
                }
                self.declare_gap(slot, expected, first_distance)?;
                self.receivers[slot].gap_advanced = true;
                self.receivers[slot].hole_since_ns = None;
                self.receivers[slot].expected = first;
                self.release_pending(slot)?;
            } else {
                self.receivers[slot].hole_since_ns = None;
            }
        }
        Ok(())
    }

    /// R2 clause 2: holdoff firing and re-declaration at most once per
    /// REORDER_TIMEOUT while a declared range stays open.
    fn check_gap_reports(&mut self, now_ns: u64) -> Result<(), CoreError> {
        let timeout_ns = self.config.reorder_timeout_us as u64 * 1000;
        for slot in 0..MAX_ORIGINS {
            if self.receivers[slot].id.is_none() || !self.receivers[slot].gap_open {
                continue;
            }
            if let Some(due) = self.receivers[slot].holdoff_due_ns {
                if now_ns >= due {
                    self.receivers[slot].holdoff_due_ns = None;
                    self.emit_gap_report(slot)?;
                }
                continue;
            }
            if let Some(reported) = self.receivers[slot].gap_reported_ns {
                if now_ns.saturating_sub(reported) >= timeout_ns {
                    let origin = self.receivers[slot].id.unwrap_or(0);
                    let first = self.receivers[slot].gap_first;
                    let count = self.receivers[slot].gap_count;
                    self.push_event(CoreEvent::Gap {
                        origin,
                        first_missing: first,
                        count,
                    })?;
                    self.emit_gap_report(slot)?;
                }
            }
        }
        Ok(())
    }

    fn expire_assemblies(&mut self, now_ns: u64) -> Result<(), CoreError> {
        let timeout_ns = self.config.message_timeout_us as u64 * 1000;
        for slot in 0..MAX_ORIGINS {
            let state = &mut self.receivers[slot];
            if state.id.is_none() || !state.assembly_active {
                continue;
            }
            if now_ns.saturating_sub(state.assembly_last_ns) >= timeout_ns {
                let origin = state.id.unwrap_or(0);
                Self::reset_assembly(state);
                self.push_event(CoreEvent::Error { origin, reason: 3 })?;
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // R1 reliable per-receiver release accounting.
    // ------------------------------------------------------------------

    fn tracked_receiver_bits(&self) -> u32 {
        let mut bits = 0u32;
        for slot in 0..MAX_TRACKED_RECEIVERS {
            if self.tracked[slot].occupied {
                bits |= 1u32 << slot;
            }
        }
        bits
    }

    fn tracked_slot_for(&self, receiver: u16) -> Option<usize> {
        (0..MAX_TRACKED_RECEIVERS)
            .find(|index| self.tracked[*index].occupied && self.tracked[*index].id == receiver)
    }

    /// D4: total payload bytes of retained (queued-but-unreleased) frames.
    fn retained_payload_bytes(&self) -> u64 {
        self.retry
            .iter()
            .flatten()
            .map(|entry| match entry.frame {
                Frame::Data(data) => data.payload.len() as u64,
                Frame::Ack(_) | Frame::Discovery(_) => 0,
            })
            .sum()
    }

    /// Implicit join on first feedback. Returns `Err(TooManyReceivers)` after
    /// notifying the application when the bounded table is full.
    fn join_tracked(&mut self, receiver: u16) -> Result<usize, CoreError> {
        if let Some(slot) = self.tracked_slot_for(receiver) {
            return Ok(slot);
        }
        if self.tracked_receiver_bits().count_ones() as usize
            >= self.config.max_tracked_receivers.min(MAX_TRACKED_RECEIVERS)
        {
            self.push_event(CoreEvent::Error {
                origin: receiver,
                reason: 42,
            })?;
            return Err(CoreError::TooManyReceivers);
        }
        let slot = (0..MAX_TRACKED_RECEIVERS)
            .find(|index| !self.tracked[*index].occupied)
            .expect("checked capacity above");
        self.tracked[slot] = TrackedReceiver {
            occupied: true,
            id: receiver,
            last_feedback_ns: self.now_ns,
            stale_announced: false,
            adv_valid: false,
            adv_slots: 0,
            adv_bytes: 0,
        };
        Ok(slot)
    }

    fn touch_tracked(&mut self, slot: usize) {
        self.tracked[slot].last_feedback_ns = self.now_ns;
        self.tracked[slot].stale_announced = false;
    }

    fn check_receiver_liveness(&mut self, now_ns: u64) -> Result<(), CoreError> {
        if !self.config.reliable || self.config.receiver_liveness_timeout_us == 0 {
            return Ok(());
        }
        let timeout_ns = self.config.receiver_liveness_timeout_us as u64 * 1000;
        for slot in 0..MAX_TRACKED_RECEIVERS {
            if !self.tracked[slot].occupied || self.tracked[slot].stale_announced {
                continue;
            }
            if now_ns.saturating_sub(self.tracked[slot].last_feedback_ns) >= timeout_ns {
                let receiver = self.tracked[slot].id;
                let since = self.tracked[slot].last_feedback_ns;
                self.tracked[slot].stale_announced = true;
                self.push_event(CoreEvent::ReceiverLiveness {
                    receiver,
                    since_ns: since,
                })?;
            }
        }
        Ok(())
    }

    /// Application-controlled release of a silent tracked receiver after a
    /// `ReceiverLiveness` event. This deliberately weakens the reliable
    /// guarantee and is only ever initiated by the embedding application.
    pub fn drop_tracked_receiver(&mut self, receiver: u16) -> Result<(), CoreError> {
        if let Some(slot) = self.tracked_slot_for(receiver) {
            self.tracked[slot] = TrackedReceiver {
                occupied: false,
                id: 0,
                last_feedback_ns: 0,
                stale_announced: false,
                adv_valid: false,
                adv_slots: 0,
                adv_bytes: 0,
            };
        }
        Ok(())
    }

    fn accept_ack(&mut self, ack: AckFrame) -> Result<(), CoreError> {
        if ack.origin != self.config.participant_id {
            return Ok(());
        }
        if self.config.reliable && ack.flow_control {
            // D4: any acknowledgement kind refreshes the receiver's advertised
            // headroom; the reporting receiver joins the tracked set.
            let slot = self.join_tracked(ack.receiver)?;
            let tracked = &mut self.tracked[slot];
            tracked.adv_valid = true;
            tracked.adv_slots = ack.free_slots;
            tracked.adv_bytes = u32::from(ack.free_bytes).saturating_mul(256);
            self.touch_tracked(slot);
        }
        if ack.skipped {
            self.loss_reports_received = self.loss_reports_received.saturating_add(1);
            if self.config.reliable {
                // A loss report is feedback: the reporting receiver joins the
                // tracked set so its later ACK is required for release.
                self.join_tracked(ack.receiver)?;
                self.touch_tracked(self.tracked_slot_for(ack.receiver).unwrap_or(0));
            }
            if !self.config.retry_enabled() {
                return Ok(());
            }
            for offset in 0..ack.missed {
                let sequence = ack.sequence.wrapping_add(offset as u16);
                for entry in self.retry.iter_mut().flatten() {
                    if let Frame::Data(data) = entry.frame {
                        if data.sequence == sequence {
                            entry.requested = true;
                        }
                    }
                }
            }
            return Ok(());
        }
        if !ack.ok {
            return Ok(());
        }
        self.ack_received = self.ack_received.saturating_add(1);

        if self.config.reliable {
            return self.accept_reliable_ack(ack);
        }

        let mut removed = 0u64;
        for entry in self.retry.iter_mut().flatten() {
            let Frame::Data(data) = entry.frame else {
                continue;
            };
            if (ack.cumulative && Self::seq_older_or_equal(data.sequence, ack.sequence))
                || (!ack.cumulative && data.sequence == ack.sequence)
            {
                entry.requested = false;
                entry.count = u16::MAX;
                removed = removed.saturating_add(1);
            }
        }
        for index in 0..MAX_FRAMES {
            if self.retry[index]
                .map(|entry| entry.count == u16::MAX)
                .unwrap_or(false)
            {
                self.retry[index] = None;
            }
        }
        self.frames_acked = self.frames_acked.saturating_add(removed);

        let covered_by_cumulative = !ack.cumulative
            && self
                .last_cumulative_ack
                .is_some_and(|last| Self::seq_older_or_equal(ack.sequence, last));
        let new_acked = if ack.cumulative {
            match self.last_cumulative_ack {
                Some(last) if Self::seq_older_or_equal(ack.sequence, last) => 0,
                Some(last) => ack.sequence.wrapping_sub(last) as u64,
                None => match self.first_sent_sequence {
                    // R10.2: deltas are measured in the sender's own space.
                    Some(first) if Self::seq_older_or_equal(first, ack.sequence) => {
                        u64::from(Self::sequence_distance(first, ack.sequence)) + 1
                    }
                    _ => 0,
                },
            }
        } else if covered_by_cumulative || self.last_ack_sequence == Some(ack.sequence) {
            0
        } else {
            1
        };
        let already_counted = if ack.cumulative {
            removed + self.exact_ack_overflow
        } else {
            removed
        };
        let additional = new_acked.saturating_sub(already_counted);
        let unacked = self.frames_queued.saturating_sub(self.frames_acked);
        self.frames_acked = self.frames_acked.saturating_add(additional.min(unacked));
        if ack.cumulative {
            self.exact_ack_overflow = 0;
        } else if removed == 0 && new_acked > 0 {
            self.exact_ack_overflow = self.exact_ack_overflow.saturating_add(1);
        }

        if ack.cumulative {
            if self
                .last_cumulative_ack
                .is_none_or(|last| Self::seq_older_or_equal(last, ack.sequence))
            {
                self.last_cumulative_ack = Some(ack.sequence);
            }
        } else if self
            .last_ack_sequence
            .is_none_or(|last| Self::seq_older_or_equal(last, ack.sequence))
        {
            self.last_ack_sequence = Some(ack.sequence);
        }
        Ok(())
    }

    /// R1: reliable release requires every tracked receiver's coverage of the
    /// frame: a frame ACK of that sequence or a cumulative ACK at or past it.
    fn accept_reliable_ack(&mut self, ack: AckFrame) -> Result<(), CoreError> {
        let slot = self.join_tracked(ack.receiver)?;
        self.touch_tracked(slot);
        let bit = 1u32 << slot;
        let tracked = self.tracked_receiver_bits();
        let mut release: [bool; MAX_FRAMES] = [false; MAX_FRAMES];
        for (index, entry) in self.retry.iter_mut().enumerate() {
            let Some(entry) = entry else {
                continue;
            };
            let Frame::Data(data) = entry.frame else {
                continue;
            };
            let covered = (ack.cumulative && Self::seq_older_or_equal(data.sequence, ack.sequence))
                || (!ack.cumulative && data.sequence == ack.sequence);
            if covered {
                entry.acked_mask |= bit;
            }
            if entry.acked_mask & tracked == tracked {
                release[index] = true;
            }
        }
        for (entry, release) in self.retry.iter_mut().zip(release.iter()) {
            if *release {
                *entry = None;
                self.frames_acked = self.frames_acked.saturating_add(1);
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // R6 discovery: deterministic arbiter with presence events.
    // ------------------------------------------------------------------

    fn accept_discovery(
        &mut self,
        discovery: DiscoveryFrame,
        _rx_ns: u64,
    ) -> Result<(), CoreError> {
        // R6.2: every observed discovery frame produces exactly one presence
        // event. The core keeps no peer table. TIME state is never touched
        // here (R7): the core never changes clock or clock_sync from a frame.
        self.push_event(CoreEvent::DiscoveryObserved(DiscoveryInfo {
            sender: discovery.sender,
            established: discovery.established,
            conflict: discovery.conflict,
            announce_request: discovery.announce_request,
            id_request: discovery.id_request,
            retry_ordinal: discovery.retry_ordinal,
        }))?;
        if self.config.reliable
            && discovery.established
            && discovery.sender != self.config.participant_id
        {
            // R1 membership: explicit interest via establishment announcements.
            let slot = self.join_tracked(discovery.sender)?;
            self.touch_tracked(slot);
        }
        if discovery.sender == self.config.participant_id {
            if discovery.id_request {
                if self.discovery_state == DiscoveryState::Established {
                    // R6.1: the holder answers a probe for its own ID.
                    self.send_discovery(false)?;
                }
                return Ok(());
            }
            if discovery.established || discovery.conflict {
                self.push_event(CoreEvent::Error {
                    origin: self.config.participant_id,
                    reason: 8,
                })?;
                if self.discovery_state == DiscoveryState::Established && discovery.established {
                    self.discovery_state = DiscoveryState::Conflict;
                    self.send_discovery_conflict()?;
                }
                if self.config.dynamic_discovery {
                    // R6.4: abandon the candidate/contested ID behind a
                    // randomized backoff, then request a rebind from the app.
                    self.begin_rebind()?;
                }
            }
            return Ok(());
        }
        if discovery.id_request {
            // R6.1: a non-holder never responds; a node in its own candidate
            // window responds to nothing.
            return Ok(());
        }
        if discovery.announce_request {
            if self.discovery_state == DiscoveryState::Established {
                // R6.1: answer after an integrator-supplied jitter draw.
                let jitter = if self.config.draw.is_some() {
                    self.draw() % (self.config.discovery_retry_period_us as u64 + 1)
                } else {
                    0
                };
                if jitter == 0 {
                    self.send_discovery(false)?;
                } else {
                    self.announce_reply_due_ns = Some(self.now_ns.saturating_add(jitter * 1000));
                }
            }
            return Ok(());
        }
        Ok(())
    }

    fn begin_rebind(&mut self) -> Result<(), CoreError> {
        // Randomized backoff in [DISCOVERY_BACKOFF_MIN_US, MAX_US] (R6.4). The
        // integrator/helper library supplies the draw (R6.3); without one the
        // core uses the configured minimum deterministically.
        let span = self
            .config
            .discovery_backoff_max_us
            .saturating_sub(self.config.discovery_backoff_min_us) as u64;
        let draw = if self.config.draw.is_some() && span > 0 {
            self.draw() % (span + 1)
        } else {
            0
        };
        self.rebind_due_ns = Some(
            self.now_ns
                .saturating_add((self.config.discovery_backoff_min_us as u64 + draw) * 1000),
        );
        Ok(())
    }

    fn poll_discovery(&mut self, now_ns: u64) -> Result<(), CoreError> {
        if let Some(due) = self.rebind_due_ns {
            if now_ns >= due {
                self.rebind_due_ns = None;
                self.push_event(CoreEvent::RebindNeeded)?;
            }
        }
        if let Some(due) = self.announce_reply_due_ns {
            if now_ns >= due {
                self.announce_reply_due_ns = None;
                if self.discovery_state == DiscoveryState::Established {
                    self.send_discovery(false)?;
                }
            }
        }
        if let Some(due) = self.discovery_window_due_ns {
            if now_ns >= due && self.discovery_state == DiscoveryState::Candidate {
                self.discovery_window_due_ns = None;
                self.discovery_state = DiscoveryState::Established;
                self.send_discovery(false)?;
            }
        }
        if self.discovery_state == DiscoveryState::Established
            && self.config.discovery_announce_period_us > 0
        {
            let period_ns = self.config.discovery_announce_period_us as u64 * 1000;
            let due = match self.last_established_announcement_ns {
                None => true,
                Some(last) => now_ns.saturating_sub(last) >= period_ns,
            };
            if due {
                self.send_discovery(false)?;
            }
        }
        Ok(())
    }

    fn send_discovery(&mut self, request: bool) -> Result<(), CoreError> {
        let discovery = DiscoveryFrame {
            sender: self.config.participant_id,
            established: !request,
            conflict: false,
            announce_request: false,
            id_request: request,
            retry_ordinal: self.discovery_retry_ordinal,
            origin_ns: self.now_ns,
        };
        self.discovery_retry_ordinal = self.discovery_retry_ordinal.wrapping_add(1);
        if !request {
            self.discovery_state = DiscoveryState::Established;
            self.last_established_announcement_ns = Some(self.now_ns);
        }
        self.push_event(CoreEvent::Send(Frame::Discovery(discovery)))
    }

    /// Manual discovery-window completion path for integrators that own the
    /// discovery timer; `poll` drives the same transition automatically when
    /// `request_discovery_id` armed the window.
    pub fn discovery_window_elapsed(&mut self) -> Result<(), CoreError> {
        if self.discovery_state == DiscoveryState::Candidate {
            self.discovery_window_due_ns = None;
            self.discovery_state = DiscoveryState::Established;
            self.send_discovery(false)?;
        } else if self.discovery_state == DiscoveryState::Established {
            let period = self.config.discovery_announce_period_us as u64 * 1000;
            let due = self.last_established_announcement_ns.is_none()
                || self
                    .now_ns
                    .saturating_sub(self.last_established_announcement_ns.unwrap_or(self.now_ns))
                    >= period;
            if self.last_established_announcement_ns.is_none() || (period > 0 && due) {
                self.send_discovery(false)?;
            }
        } else {
            self.discovery_state = DiscoveryState::Established;
            self.send_discovery(false)?;
        }
        Ok(())
    }

    fn send_discovery_conflict(&mut self) -> Result<(), CoreError> {
        let discovery = DiscoveryFrame {
            sender: self.config.participant_id,
            established: false,
            conflict: true,
            announce_request: false,
            id_request: false,
            retry_ordinal: 0,
            origin_ns: self.now_ns,
        };
        self.push_event(CoreEvent::Send(Frame::Discovery(discovery)))
    }

    pub fn request_discovery_established(&mut self) -> Result<(), CoreError> {
        self.send_discovery(false)
    }

    /// Begin (or re-begin after conflict backoff) a dynamic candidate window
    /// under the configured ID. The window expiry is driven by `poll`, and at
    /// expiry the core announces `ID_ESTABLISHED`.
    pub fn request_discovery_id(&mut self) -> Result<(), CoreError> {
        self.discovery_state = DiscoveryState::Candidate;
        self.discovery_window_due_ns = Some(
            self.now_ns
                .saturating_add(self.config.discovery_window_us as u64 * 1000),
        );
        self.send_discovery(true)
    }

    pub fn message_timeout(&mut self, origin: u16) -> Result<(), CoreError> {
        let slot = self.receiver_slot(origin)?;
        if self.receivers[slot].assembly_active {
            Self::reset_assembly(&mut self.receivers[slot]);
            self.push_event(CoreEvent::Error { origin, reason: 3 })?;
        }
        Ok(())
    }

    pub fn reorder_timeout(&mut self, origin: u16) -> Result<(), CoreError> {
        let slot = self.receiver_slot(origin)?;
        let expected = self.receivers[slot].expected;
        let mut first = None;
        let mut first_distance = u16::MAX;
        for entry in self.receivers[slot].pending.iter().flatten() {
            if let Frame::Data(data) = entry {
                let distance = Self::sequence_distance(expected, data.sequence);
                if distance < first_distance {
                    first = Some(data.sequence);
                    first_distance = distance;
                }
            }
        }
        if let Some(first) = first {
            self.declare_gap(slot, expected, first_distance)?;
            self.receivers[slot].hole_since_ns = None;
            self.receivers[slot].expected = first;
            self.release_pending(slot)?;
        }
        Ok(())
    }
}
