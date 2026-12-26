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
    assembly_active: bool,
    assembly_chunk: u32,
    assembly_len: usize,
    assembly_origin_ns: u64,
    assembly_first: u16,
    assembly: [u8; REASSEMBLY_SIZE],
    hybrid_count: u32,
    latest_delivered: Option<u16>,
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
            assembly_active: false,
            assembly_chunk: 0,
            assembly_len: 0,
            assembly_origin_ns: 0,
            assembly_first: 0,
            assembly: [0; REASSEMBLY_SIZE],
            hybrid_count: 0,
            latest_delivered: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
    discovery_established: bool,
    last_established_announcement_ns: Option<u64>,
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
    last_ack_sequence: Option<u16>,
    last_cumulative_ack: Option<u16>,
    exact_ack_overflow: u64,
    receivers: [ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>; MAX_ORIGINS],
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
            discovery_established: !config.dynamic_discovery,
            last_established_announcement_ns: None,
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
            last_ack_sequence: None,
            last_cumulative_ack: None,
            exact_ack_overflow: 0,
            receivers: ::core::array::from_fn(|_| ReceiverState::new()),
            events: [None; MAX_EVENTS],
            event_head: 0,
            event_len: 0,
            config,
        })
    }

    pub fn reset_for_next_test(&mut self) {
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
        self.last_ack_sequence = None;
        self.last_cumulative_ack = None;
        self.exact_ack_overflow = 0;
        self.receivers = ::core::array::from_fn(|_| ReceiverState::new());
        self.events = [None; MAX_EVENTS];
        self.event_head = 0;
        self.event_len = 0;
        self.discovery_retry_ordinal = 0;
        self.discovery_established = !self.config.dynamic_discovery;
        self.last_established_announcement_ns = None;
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
        let overlaps = |candidate: &[u8]| {
            if candidate.is_empty() {
                return false;
            }
            let candidate_start = candidate.as_ptr() as usize;
            let candidate_end = candidate_start.saturating_add(candidate.len());
            start < candidate_end && candidate_start < end
        };
        let frame_in_use = |frame: &Frame<'_>| match frame {
            Frame::Data(data) => overlaps(data.payload),
            _ => false,
        };
        self.queue.iter().flatten().any(&frame_in_use)
            || self
                .retry
                .iter()
                .flatten()
                .any(|entry| frame_in_use(&entry.frame))
            || self
                .receivers
                .iter()
                .any(|state| state.pending.iter().flatten().any(&frame_in_use))
            || self.events.iter().flatten().any(|event| match event {
                CoreEvent::Send(frame) => frame_in_use(frame),
                CoreEvent::Delivered(message) => overlaps(message.payload),
                _ => false,
            })
    }

    pub fn update_config(&mut self, config: Config) -> Result<(), CoreError> {
        if config.participant_id != self.config.participant_id {
            return Err(CoreError::InvalidState);
        }
        config.validate().map_err(CoreError::Config)?;
        self.config = config;
        Ok(())
    }

    pub fn queued_len(&self) -> usize {
        self.queue_len
    }

    pub fn retry_len(&self) -> usize {
        self.retry.iter().flatten().count()
    }

    pub fn observability_stats(&self) -> ObservabilityStats {
        ObservabilityStats {
            strategy: self.config.strategy,
            retry_enabled: self.config.retry_enabled(),
            reliable: self.config.reliable,
            ack_received: self.ack_received,
            loss_reports_received: self.loss_reports_received,
            retries_sent: self.retries_sent,
            retry_exhausted: self.retry_exhausted,
            retry_evicted: self.retry_evicted,
            unacknowledged: self.frames_queued.saturating_sub(self.frames_acked) as usize,
        }
    }

    fn tracking_enabled(&self) -> bool {
        self.config.strategy != ObservabilityStrategy::Rx || self.config.retry_enabled()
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

    pub fn queue_message_with_tracking(
        &mut self,
        payload: &'a [u8],
        origin_ns: u64,
        track: bool,
    ) -> Result<(), CoreError> {
        let chunks = self.chunk_count(payload.len());
        if self.queue_len + chunks > self.config.queue_capacity
            || self.queue_len + chunks > MAX_FRAMES
        {
            return Err(CoreError::QueueFull);
        }
        if track
            && self.config.retry_enabled()
            && self.config.strategy != ObservabilityStrategy::Rx
            && (self.retry_len() + chunks > self.config.retry_window
                || self.retry_len() + chunks > MAX_FRAMES)
        {
            return Err(CoreError::RetryWindowFull);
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
                rollover: self.sequence_wrapped && sequence == 0,
                time_misalign: !self.config.clock_sync,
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
                        last_sent_ns: self.now_ns,
                        requested: false,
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

    pub fn flush(&mut self, out: &mut [Frame<'a>]) -> Result<FlushStatus, CoreError> {
        let sent = self.queue_len.min(out.len());
        for (index, slot) in out.iter_mut().enumerate().take(sent) {
            *slot = self.queue[index].take().expect("queued frame missing");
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
        let retry_period_ns = self.config.retry_period_us as u64 * 1000;
        let rx_only = self.config.strategy == ObservabilityStrategy::Rx;
        for index in 0..MAX_FRAMES {
            let Some(mut entry) = self.retry[index] else {
                continue;
            };
            let due = entry.requested
                || (!rx_only && now_ns.saturating_sub(entry.last_sent_ns) >= retry_period_ns);
            if !due {
                continue;
            }
            let sequence = match entry.frame {
                Frame::Data(frame) => frame.sequence,
                _ => return Err(CoreError::InvalidState),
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
            let mut retry = entry.frame;
            if let Frame::Data(ref mut data) = retry {
                data.retry = true;
                data.retry_ordinal = data.retry_ordinal.wrapping_add(1);
            }
            self.push_event(CoreEvent::Send(retry))?;
            self.retries_sent = self.retries_sent.saturating_add(1);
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
            self.receivers[index].id = Some(origin);
            self.receivers[index].expected = self.config.initial_sequence;
            return Ok(index);
        }
        Err(CoreError::TooManyOrigins)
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

    fn pending_insert(
        state: &mut ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>,
        frame: Frame<'a>,
    ) -> Result<(), CoreError> {
        let sequence = match frame {
            Frame::Data(data) => data.sequence,
            _ => return Err(CoreError::InvalidFrame),
        };
        if let Some(slot) = state.pending.iter_mut().find(|entry| entry.is_none()) {
            *slot = Some(frame);
            Ok(())
        } else {
            let _ = sequence;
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

    pub fn receive_frame(&mut self, frame: Frame<'a>, rx_ns: u64) -> Result<(), CoreError> {
        self.now_ns = rx_ns;
        match frame {
            Frame::Ack(ack) => self.accept_ack(ack),
            Frame::Discovery(discovery) => self.accept_discovery(discovery, rx_ns),
            Frame::Data(data) => {
                if data.sender == self.config.participant_id {
                    return Ok(());
                }
                self.receive_data(data, rx_ns)
            }
        }
    }

    fn receive_data(&mut self, data: DataFrame<'a>, rx_ns: u64) -> Result<(), CoreError> {
        let origin = data.sender;
        let slot = self.receiver_slot(origin)?;
        if data.crc != crc16_ccitt_false(data.payload) {
            return self.push_event(CoreEvent::Error { origin, reason: 1 });
        }
        let expected = self.receivers[slot].expected;
        let sequence = data.sequence;
        if Self::is_delivered(&self.receivers[slot], sequence)
            || self.receivers[slot].pending.iter().any(
                |entry| matches!(entry, Some(Frame::Data(pending)) if pending.sequence == sequence),
            )
        {
            if self.config.strategy != ObservabilityStrategy::Rx {
                // A duplicate may be the only indication that the original
                // ACK was lost. TX and hybrid both acknowledge it so a reliable
                // sender can release its retained frame.
                self.send_frame_ack(slot, &data, rx_ns)?;
            }
            return Ok(());
        }

        if sequence == expected {
            self.accept_data(slot, data, rx_ns)?;
            self.receivers[slot].expected = Self::next_sequence(expected);
            self.release_pending(slot)?;
            self.maybe_hybrid_ack(slot, &data, rx_ns)?;
        } else {
            let distance = Self::sequence_distance(expected, sequence);
            if distance < 32768 && distance <= self.config.reorder_window as u16 {
                Self::pending_insert(&mut self.receivers[slot], Frame::Data(data))?;
                if distance > 0 {
                    self.report_gap(slot, expected, distance)?;
                }
            } else if distance < 32768 && data.chunk == 0 {
                // The reorder window expired. Declare the missing range and
                // advance past it so later complete frames and teardown are
                // not stranded behind a permanently missing sequence.
                self.report_gap(slot, expected, distance)?;
                Self::reset_assembly(&mut self.receivers[slot]);
                self.receivers[slot].pending = [None; MAX_FRAMES];
                self.receivers[slot].expected = sequence;
                self.accept_data(slot, data, rx_ns)?;
                self.receivers[slot].expected = Self::next_sequence(sequence);
                self.release_pending(slot)?;
                self.maybe_hybrid_ack(slot, &data, rx_ns)?;
            } else {
                if distance < 32768 {
                    self.report_gap(slot, expected, distance)?;
                }
                self.push_event(CoreEvent::Error { origin, reason: 2 })?;
            }
        }
        Ok(())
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
        Ok(())
    }

    fn reset_assembly(state: &mut ReceiverState<'a, MAX_FRAMES, REASSEMBLY_SIZE, MAX_DELIVERED>) {
        state.assembly_active = false;
        state.assembly_chunk = 0;
        state.assembly_len = 0;
        state.assembly_origin_ns = 0;
        state.assembly_first = 0;
    }

    fn accept_data(
        &mut self,
        slot: usize,
        data: DataFrame<'a>,
        rx_ns: u64,
    ) -> Result<(), CoreError> {
        let origin = data.sender;
        let late = self.config.clock_sync
            && rx_ns >= data.origin_ns
            && rx_ns - data.origin_ns > self.config.latency_deadline_us as u64 * 1000;
        Self::mark_delivered(&mut self.receivers[slot], data.sequence);
        if self.config.strategy == ObservabilityStrategy::Tx {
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
        let late = self.config.clock_sync
            && rx_ns >= data.origin_ns
            && rx_ns - data.origin_ns > self.config.latency_deadline_us as u64 * 1000;
        let ack = AckFrame {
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
        };
        let _ = slot;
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
        let state = &mut self.receivers[slot];
        state.hybrid_count += 1;
        if state.hybrid_count >= self.config.hybrid_ack_interval || (data.chunk > 0 && !data.more) {
            let sequence = Self::previous_sequence(state.expected);
            let late = self.config.clock_sync
                && rx_ns >= data.origin_ns
                && rx_ns - data.origin_ns > self.config.latency_deadline_us as u64 * 1000;
            let ack = AckFrame {
                receiver: self.config.participant_id,
                origin: data.sender,
                sequence,
                ok: true,
                late,
                skipped: false,
                cumulative: true,
                time_misalign: !self.config.clock_sync || rx_ns < data.origin_ns,
                has_timestamp: self.config.latency_metrics,
                missed: 0,
                rx_ns,
            };
            state.hybrid_count = 0;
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
            let sequence = Self::previous_sequence(state.expected);
            let ack = AckFrame {
                receiver: self.config.participant_id,
                origin,
                sequence,
                ok: true,
                late: false,
                skipped: false,
                cumulative: true,
                time_misalign: !self.config.clock_sync,
                has_timestamp: self.config.latency_metrics,
                missed: 0,
                rx_ns: self.now_ns,
            };
            self.push_event(CoreEvent::Send(Frame::Ack(ack)))?;
            self.receivers[slot].hybrid_count = 0;
        }
        Ok(())
    }

    fn report_gap(&mut self, slot: usize, first_missing: u16, count: u16) -> Result<(), CoreError> {
        // Gap/NACK reports are observability feedback in every mode. Retry
        // controls only whether the sender acts on the report, not whether the
        // receiver emits it.
        self.send_gap(slot, first_missing, count)
    }

    fn send_gap(&mut self, slot: usize, first_missing: u16, count: u16) -> Result<(), CoreError> {
        let origin = self.receivers[slot].id.unwrap_or(0);
        // Keep one metric event for the complete range. NACKs still cover every
        // 255-frame chunk, but reporting the same range once avoids multiplying
        // event-queue pressure by the number of chunks.
        self.push_event(CoreEvent::Gap {
            origin,
            first_missing,
            count,
        })?;
        let mut remaining = count;
        let mut first = first_missing;
        while remaining > 0 {
            let chunk = remaining.min(255);
            let ack = AckFrame {
                receiver: self.config.participant_id,
                origin,
                sequence: first,
                ok: false,
                late: false,
                skipped: true,
                cumulative: false,
                time_misalign: !self.config.clock_sync,
                has_timestamp: self.config.latency_metrics,
                missed: chunk as u8,
                rx_ns: self.now_ns,
            };
            self.push_event(CoreEvent::Send(Frame::Ack(ack)))?;
            first = first.wrapping_add(chunk);
            remaining -= chunk;
        }
        Ok(())
    }

    fn accept_ack(&mut self, ack: AckFrame) -> Result<(), CoreError> {
        if ack.origin != self.config.participant_id {
            return Ok(());
        }
        if ack.skipped {
            self.loss_reports_received = self.loss_reports_received.saturating_add(1);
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
                None => ack.sequence.wrapping_add(1) as u64,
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

    fn accept_discovery(&mut self, discovery: DiscoveryFrame, rx_ns: u64) -> Result<(), CoreError> {
        if discovery.id_request && discovery.sender != self.config.participant_id {
            self.send_discovery(false)?;
            return Ok(());
        }
        if discovery.sender == self.config.participant_id {
            if discovery.established {
                self.push_event(CoreEvent::Error {
                    origin: self.config.participant_id,
                    reason: 8,
                })?;
            } else if discovery.id_request {
                self.send_discovery_conflict()?;
            } else if discovery.conflict {
                self.push_event(CoreEvent::Error {
                    origin: self.config.participant_id,
                    reason: 8,
                })?;
            }
            return Ok(());
        }
        if discovery.announce_request {
            self.send_discovery(false)?;
        }
        if discovery.time_announce {
            self.now_ns = rx_ns;
            self.config.clock_sync = true;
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
            time_announce: false,
            retry_ordinal: self.discovery_retry_ordinal,
            origin_ns: self.now_ns,
        };
        self.discovery_retry_ordinal = self.discovery_retry_ordinal.wrapping_add(1);
        if !request {
            self.discovery_established = true;
            self.last_established_announcement_ns = Some(self.now_ns);
        }
        self.push_event(CoreEvent::Send(Frame::Discovery(discovery)))
    }

    pub fn discovery_window_elapsed(&mut self) -> Result<(), CoreError> {
        if !self.discovery_established || self.last_established_announcement_ns.is_none() {
            self.discovery_established = true;
            self.send_discovery(false)?;
        } else if self.config.discovery_announce_period_us > 0 {
            let elapsed = self
                .now_ns
                .saturating_sub(self.last_established_announcement_ns.unwrap_or(self.now_ns));
            if elapsed >= self.config.discovery_announce_period_us as u64 * 1000 {
                self.send_discovery(false)?;
            }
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
            time_announce: false,
            retry_ordinal: 0,
            origin_ns: self.now_ns,
        };
        self.push_event(CoreEvent::Send(Frame::Discovery(discovery)))
    }

    pub fn request_discovery_established(&mut self) -> Result<(), CoreError> {
        self.send_discovery(false)
    }

    pub fn request_discovery_id(&mut self) -> Result<(), CoreError> {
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
            self.report_gap(slot, expected, first_distance)?;
            self.receivers[slot].expected = first;
            self.release_pending(slot)?;
        }
        Ok(())
    }
}
