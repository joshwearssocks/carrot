use crate::profile::{AggregateStats, BenchMessage, MessageType};
use carrot_core::config::ObservabilityStrategy;
use carrot_core::core::ObservabilityStats;
use serde::Serialize;
use std::collections::{HashMap, HashSet};

#[derive(Debug)]
pub struct Metrics {
    pub messages_received: u64,
    pub sent_messages: u64,
    pub bytes_received: u64,
    pub duplicate_messages: u64,
    pub reordered_messages: u64,
    pub invalid_messages: u64,
    pub other_test_messages: u64,
    pub orphan_messages: u64,
    pub pattern_errors: u64,
    pub core_errors: u64,
    pub retry_exhausted: u64,
    pub observability_strategy: u8,
    pub retry_enabled: bool,
    pub reliable: bool,
    pub ack_received: u64,
    pub loss_reports_received: u64,
    pub retries_sent: u64,
    pub retry_evicted: u64,
    pub backpressure_dropped: u64,
    pub data_backpressure_dropped: u64,
    pub tx_unconfirmed: Option<u64>,
    track_retry_loss: bool,
    pub aggregate: Option<AggregateStats>,
    pub aggregates: HashMap<u16, AggregateStats>,
    pub original_send_times: HashMap<(u64, u64), u64>,
    pub rtt_samples: HashMap<u16, Vec<u64>>,
    pub observed_senders: HashSet<u16>,
    pub suppress_self_discovery: bool,
    pub server_mode: bool,
    pub client_broadcast: bool,
    pub client_echo: bool,
    pub track_gaps: bool,
    pub verify_pattern: bool,
    pub latency_invalid: u64,
    pub start_missing: bool,
    pub stop_missing: bool,
    pub clock_sync: bool,
    pub expected_messages: Option<u64>,
    pub expected_bytes: Option<u64>,
    pub highest_sequence: Option<u64>,
    /// Set when STOP was received; forces the final expected-count baseline.
    complete: bool,
    pub first_data_rx_ns: Option<u64>,
    pub last_data_rx_ns: Option<u64>,
    seen: HashSet<(u16, u64)>,
    highest_by_sender: HashMap<u16, u64>,
    gap_ranges: HashMap<u16, Vec<(u32, u32)>>,
    latency_samples: Vec<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Summary {
    pub messages_received: u64,
    pub sent_messages: u64,
    pub bytes_received: u64,
    pub goodput_mbps: f64,
    pub lost_messages: u64,
    pub loss_ratio: f64,
    pub loss_ratio_valid: bool,
    pub duplicate_messages: u64,
    pub reordered_messages: u64,
    pub invalid_messages: u64,
    pub other_test_messages: u64,
    pub orphan_messages: u64,
    pub pattern_errors: u64,
    pub core_errors: u64,
    pub retry_exhausted: u64,
    pub observability_strategy: u8,
    pub retry_enabled: bool,
    pub reliable: bool,
    pub ack_received: u64,
    pub loss_reports_received: u64,
    pub retries_sent: u64,
    pub retry_evicted: u64,
    pub backpressure_dropped: u64,
    pub data_backpressure_dropped: u64,
    pub tx_unconfirmed: Option<u64>,
    pub latency_samples: usize,
    pub latency_invalid: u64,
    pub latency_min_us: Option<u64>,
    pub latency_mean_us: Option<f64>,
    pub latency_p95_us: Option<u64>,
    pub latency_p99_us: Option<u64>,
    pub latency_max_us: Option<u64>,
    pub start_missing: bool,
    pub stop_missing: bool,
    pub elapsed_seconds: f64,
    pub clock_sync: bool,
}

impl Metrics {
    pub fn new(clock_sync: bool) -> Self {
        Self {
            messages_received: 0,
            sent_messages: 0,
            bytes_received: 0,
            duplicate_messages: 0,
            reordered_messages: 0,
            invalid_messages: 0,
            other_test_messages: 0,
            orphan_messages: 0,
            pattern_errors: 0,
            core_errors: 0,
            retry_exhausted: 0,
            observability_strategy: 0,
            retry_enabled: false,
            reliable: false,
            ack_received: 0,
            loss_reports_received: 0,
            retries_sent: 0,
            retry_evicted: 0,
            backpressure_dropped: 0,
            data_backpressure_dropped: 0,
            tx_unconfirmed: None,
            track_retry_loss: false,
            aggregate: None,
            aggregates: HashMap::new(),
            original_send_times: HashMap::new(),
            rtt_samples: HashMap::new(),
            observed_senders: HashSet::new(),
            suppress_self_discovery: false,
            server_mode: false,
            client_broadcast: false,
            client_echo: false,
            track_gaps: true,
            verify_pattern: false,
            latency_invalid: 0,
            start_missing: true,
            stop_missing: true,
            clock_sync,
            expected_messages: None,
            expected_bytes: None,
            highest_sequence: None,
            complete: false,
            first_data_rx_ns: None,
            last_data_rx_ns: None,
            seen: HashSet::new(),
            highest_by_sender: HashMap::new(),
            gap_ranges: HashMap::new(),
            latency_samples: Vec::new(),
        }
    }

    pub fn update_observability(&mut self, stats: ObservabilityStats) {
        self.observability_strategy = match stats.strategy {
            ObservabilityStrategy::Rx => 0,
            ObservabilityStrategy::Tx => 1,
            ObservabilityStrategy::Hybrid => 2,
        };
        self.retry_enabled = stats.retry_enabled;
        self.reliable = stats.reliable;
        self.ack_received = stats.ack_received;
        self.loss_reports_received = stats.loss_reports_received;
        self.retries_sent = stats.retries_sent;
        self.retry_evicted = stats.retry_evicted;
        self.retry_exhausted = stats.retry_exhausted;
        self.track_retry_loss =
            !self.server_mode && (stats.retry_enabled || self.data_backpressure_dropped > 0);
        // R1: reliable senders report the per-receiver worst-case unconfirmed
        // count from the core; other modes use the unacknowledged total.
        self.tx_unconfirmed = if stats.strategy != ObservabilityStrategy::Rx {
            let core_unconfirmed = if stats.reliable {
                stats.tx_unconfirmed
            } else {
                stats.unacknowledged as u64
            };
            Some(core_unconfirmed + self.backpressure_dropped)
        } else {
            None
        };
    }

    pub fn record_control(&mut self, message: &BenchMessage<'_>) {
        match message.message_type {
            MessageType::Start => {
                self.start_missing = false;
                self.expected_messages = Some(message.total_messages as u64);
                self.expected_bytes = Some(message.total_bytes);
            }
            MessageType::Stop => {
                self.stop_missing = false;
                self.complete = true;
                self.expected_messages = Some(message.total_messages as u64);
                self.expected_bytes = Some(message.total_bytes);
            }
            MessageType::Data | MessageType::Stats | MessageType::Echo => {}
        }
    }

    pub fn record_data(&mut self, message: &BenchMessage<'_>, rx_ns: u64, origin_ns: u64) {
        self.record_data_from(0, message, rx_ns, origin_ns);
    }

    pub fn record_data_from(
        &mut self,
        sender: u16,
        message: &BenchMessage<'_>,
        rx_ns: u64,
        origin_ns: u64,
    ) {
        self.record_data_impl(sender, message, rx_ns, origin_ns, true);
    }

    pub fn record_echo(&mut self, sender: u16, message: &BenchMessage<'_>, rx_ns: u64) {
        self.record_data_impl(sender, message, rx_ns, rx_ns, false);
    }

    fn record_data_impl(
        &mut self,
        sender: u16,
        message: &BenchMessage<'_>,
        rx_ns: u64,
        origin_ns: u64,
        measure_latency: bool,
    ) {
        let sequence = message.message_sequence;
        if !self.seen.insert((sender, sequence)) {
            self.duplicate_messages += 1;
            return;
        }
        if self
            .highest_by_sender
            .get(&sender)
            .is_some_and(|highest| sequence < *highest)
        {
            self.reordered_messages += 1;
        }
        self.highest_by_sender
            .entry(sender)
            .and_modify(|highest| *highest = (*highest).max(sequence))
            .or_insert(sequence);
        self.highest_sequence = Some(
            self.highest_sequence
                .map_or(sequence, |highest| highest.max(sequence)),
        );
        self.messages_received += 1;
        self.bytes_received += message.payload.len() as u64;
        self.first_data_rx_ns.get_or_insert(rx_ns);
        self.last_data_rx_ns = Some(rx_ns);

        if self.verify_pattern {
            for (index, byte) in message.payload.iter().enumerate() {
                let expected = (index as u64 + sequence) as u8;
                if *byte != expected {
                    self.pattern_errors += 1;
                }
            }
        }

        if measure_latency {
            if self.clock_sync && rx_ns >= origin_ns {
                self.latency_samples.push((rx_ns - origin_ns) / 1000);
            } else {
                self.latency_invalid += 1;
            }
        }
    }

    fn add_interval(ranges: &mut Vec<(u32, u32)>, start: u32, end: u32) {
        if start >= end {
            return;
        }
        ranges.push((start, end));
        ranges.sort_unstable();
        let mut merged: Vec<(u32, u32)> = Vec::with_capacity(ranges.len());
        for (next_start, next_end) in ranges.drain(..) {
            if let Some(last) = merged.last_mut() {
                if next_start <= last.1 {
                    last.1 = last.1.max(next_end);
                    continue;
                }
            }
            merged.push((next_start, next_end));
        }
        *ranges = merged;
    }

    fn subtract_interval(ranges: &mut Vec<(u32, u32)>, start: u32, end: u32) {
        if start >= end {
            return;
        }
        let mut remaining = Vec::with_capacity(ranges.len() + 1);
        for (range_start, range_end) in ranges.drain(..) {
            if end <= range_start || start >= range_end {
                remaining.push((range_start, range_end));
                continue;
            }
            if range_start < start {
                remaining.push((range_start, start.min(range_end)));
            }
            if range_end > end {
                remaining.push((end.max(range_start), range_end));
            }
        }
        *ranges = remaining;
    }

    pub fn record_gap(&mut self, origin: u16, first_missing: u16, count: u16) {
        if count == 0 {
            return;
        }
        let ranges = self.gap_ranges.entry(origin).or_default();
        let mut start = first_missing as u32;
        let mut remaining = count as u32;
        while remaining > 0 {
            let chunk = remaining.min(65_536 - start);
            Self::add_interval(ranges, start, start + chunk);
            start = (start + chunk) % 65_536;
            remaining -= chunk;
        }
    }

    pub fn record_delivered(&mut self, origin: u16, first: u16, last: u16) {
        let Some(ranges) = self.gap_ranges.get_mut(&origin) else {
            return;
        };
        let count = last.wrapping_sub(first) as u32 + 1;
        let mut start = first as u32;
        let mut remaining = count;
        while remaining > 0 {
            let chunk = remaining.min(65_536 - start);
            Self::subtract_interval(ranges, start, start + chunk);
            start = (start + chunk) % 65_536;
            remaining -= chunk;
        }
    }

    fn tracked_gap_messages(&self) -> u64 {
        self.gap_ranges
            .values()
            .flatten()
            .map(|(start, end)| (end - start) as u64)
            .sum()
    }

    /// Baseline the sender appears to have transmitted so far: the observed
    /// per-sender sequence high-water mark.
    fn send_high_water(&self) -> u64 {
        if self.highest_by_sender.is_empty() {
            self.highest_sequence.map_or(0, |sequence| sequence + 1)
        } else {
            self.highest_by_sender
                .values()
                .map(|sequence| sequence.saturating_add(1))
                .sum()
        }
    }

    pub fn summary(&self, elapsed_seconds: f64) -> Summary {
        self.summary_inner(elapsed_seconds, false)
    }

    /// Final-report summary: the run is over, so the explicit START/STOP
    /// expected count is authoritative and a shortfall is real loss.
    pub fn summary_final(&self, elapsed_seconds: f64) -> Summary {
        self.summary_inner(elapsed_seconds, true)
    }

    fn summary_inner(&self, elapsed_seconds: f64, force_complete: bool) -> Summary {
        let explicit_expected = self.expected_messages.filter(|expected| *expected > 0);
        // Periodic rows must not count the not-yet-sent tail as loss: while
        // the transfer is still in flight the loss baseline is the observed
        // send high-water mark, not the final expected count. Completion is
        // a received STOP, delivery of every expected message, or the
        // caller's final-report context.
        let complete = force_complete
            || self.complete
            || explicit_expected.is_some_and(|total| self.messages_received >= total);
        let expected = match explicit_expected {
            Some(total) if complete => total,
            Some(total) => self.send_high_water().min(total),
            None => self.send_high_water(),
        };
        let sequence_lost = expected.saturating_sub(self.messages_received);
        let tracked_gaps = if self.track_gaps {
            self.tracked_gap_messages()
        } else {
            0
        };
        let retry_loss = if self.track_retry_loss {
            self.retry_exhausted + self.data_backpressure_dropped
        } else {
            0
        };
        let mut lost = sequence_lost.max(tracked_gaps).max(retry_loss);
        if explicit_expected.is_some() {
            lost = lost.min(expected);
        }
        let has_receive_baseline = expected > 0
            || self.messages_received > 0
            || !self.highest_by_sender.is_empty()
            || (self.track_gaps && self.tracked_gap_messages() > 0);
        let loss_denominator = if has_receive_baseline {
            expected.max(self.messages_received.saturating_add(lost))
        } else if self.sent_messages > 0 && self.track_retry_loss {
            self.sent_messages
        } else {
            expected.max(self.messages_received.saturating_add(lost))
        };
        // Spec: `loss_ratio_valid = false` / human `n/a` whenever no
        // meaningful denominator exists — a read-mode client has no
        // receive-side baseline and must never display a valid-looking zero;
        // its send-side losses remain visible through nonzero `lost_messages`
        // (retry exhaustion, backpressure drops).
        let loss_ratio_valid = loss_denominator > 0 && (has_receive_baseline || lost > 0);
        let loss_ratio = if loss_ratio_valid && loss_denominator > 0 {
            (lost as f64 / loss_denominator as f64).min(1.0)
        } else {
            0.0
        };
        let goodput = if elapsed_seconds > 0.0 {
            self.bytes_received as f64 * 8.0 / elapsed_seconds / 1_000_000.0
        } else {
            0.0
        };
        let mut samples = self.latency_samples.clone();
        samples.sort_unstable();
        let (min, mean, p95, p99, max) = if samples.is_empty() {
            (None, None, None, None, None)
        } else {
            let min = Some(samples[0]);
            let max = Some(*samples.last().unwrap());
            let mean = Some(samples.iter().sum::<u64>() as f64 / samples.len() as f64);
            let percentile = |fraction: f64| {
                let rank = ((samples.len() as f64 * fraction).ceil() as usize).max(1);
                Some(samples[rank.min(samples.len()) - 1])
            };
            (min, mean, percentile(0.95), percentile(0.99), max)
        };
        Summary {
            messages_received: self.messages_received,
            sent_messages: self.sent_messages,
            bytes_received: self.bytes_received,
            goodput_mbps: goodput,
            lost_messages: lost,
            loss_ratio,
            loss_ratio_valid,
            duplicate_messages: self.duplicate_messages,
            reordered_messages: self.reordered_messages,
            invalid_messages: self.invalid_messages,
            other_test_messages: self.other_test_messages,
            orphan_messages: self.orphan_messages,
            pattern_errors: self.pattern_errors,
            core_errors: self.core_errors,
            retry_exhausted: self.retry_exhausted,
            observability_strategy: self.observability_strategy,
            retry_enabled: self.retry_enabled,
            reliable: self.reliable,
            ack_received: self.ack_received,
            loss_reports_received: self.loss_reports_received,
            retries_sent: self.retries_sent,
            retry_evicted: self.retry_evicted,
            backpressure_dropped: self.backpressure_dropped,
            data_backpressure_dropped: self.data_backpressure_dropped,
            tx_unconfirmed: self.tx_unconfirmed,
            latency_samples: samples.len(),
            latency_invalid: self.latency_invalid,
            latency_min_us: min,
            latency_mean_us: mean,
            latency_p95_us: p95,
            latency_p99_us: p99,
            latency_max_us: max,
            start_missing: self.start_missing,
            stop_missing: self.stop_missing,
            elapsed_seconds,
            clock_sync: self.clock_sync,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(sequence: u64, payload: &[u8]) -> BenchMessage<'_> {
        BenchMessage {
            message_type: MessageType::Data,
            test_id: 1,
            message_sequence: sequence,
            payload,
            total_messages: 0,
            total_bytes: 0,
        }
    }

    #[test]
    fn computes_loss_duplicates_reordering_and_latency() {
        let mut metrics = Metrics::new(true);
        metrics.record_data(&data(0, b"a"), 1_000_000, 0);
        metrics.record_data(&data(0, b"a"), 1_000_000, 0);
        metrics.record_data(&data(2, b"c"), 3_000_000, 0);
        metrics.record_data(&data(1, b"b"), 2_000_000, 0);
        let summary = metrics.summary(1.0);
        assert_eq!(summary.messages_received, 3);
        assert_eq!(summary.duplicate_messages, 1);
        assert_eq!(summary.reordered_messages, 1);
        assert_eq!(summary.lost_messages, 0);
        assert_eq!(summary.latency_samples, 3);
        assert_eq!(summary.latency_min_us, Some(1000));
        assert_eq!(summary.latency_max_us, Some(3000));
    }

    #[test]
    fn tracks_sequences_per_sender_and_treats_zero_expected_as_unknown() {
        let mut metrics = Metrics::new(false);
        metrics.record_data_from(1, &data(0, b"a"), 1_000_000, 0);
        metrics.record_data_from(2, &data(0, b"a"), 1_000_000, 0);
        metrics.record_data_from(1, &data(0, b"a"), 1_000_000, 0);
        let summary = metrics.summary(1.0);
        assert_eq!(summary.messages_received, 2);
        assert_eq!(summary.duplicate_messages, 1);
        assert_eq!(summary.lost_messages, 0);

        let mut missing = Metrics::new(false);
        missing.record_data_from(1, &data(1, b"b"), 1_000_000, 0);
        assert_eq!(missing.summary(1.0).lost_messages, 1);

        let mut gaps = Metrics::new(false);
        gaps.record_gap(1, 10, 3);
        gaps.record_gap(1, 11, 3);
        assert_eq!(gaps.tracked_gap_messages(), 4);
        gaps.record_delivered(1, 11, 12);
        assert_eq!(gaps.tracked_gap_messages(), 2);
        gaps.record_gap(2, 65_535, 2);
        assert_eq!(gaps.tracked_gap_messages(), 4);
        gaps.record_delivered(2, 65_535, 0);
        assert_eq!(gaps.tracked_gap_messages(), 2);
    }

    #[test]
    fn observability_snapshot_drives_tx_unconfirmed_and_retry_loss() {
        let mut metrics = Metrics::new(false);
        metrics.update_observability(ObservabilityStats {
            strategy: ObservabilityStrategy::Tx,
            retry_enabled: false,
            reliable: false,
            ack_received: 4,
            loss_reports_received: 1,
            retries_sent: 0,
            retry_exhausted: 0,
            retry_evicted: 0,
            unacknowledged: 2,
            tx_unconfirmed: 2,
            effective_window: 8,
        });
        let summary = metrics.summary(1.0);
        assert_eq!(summary.tx_unconfirmed, Some(2));
        assert_eq!(summary.lost_messages, 0);
        assert_eq!(summary.ack_received, 4);
        assert_eq!(summary.loss_reports_received, 1);

        metrics.sent_messages = 10;
        metrics.backpressure_dropped = 2;
        metrics.data_backpressure_dropped = 1;
        metrics.update_observability(ObservabilityStats {
            strategy: ObservabilityStrategy::Tx,
            retry_enabled: true,
            reliable: false,
            ack_received: 4,
            loss_reports_received: 1,
            retries_sent: 2,
            retry_exhausted: 1,
            retry_evicted: 0,
            unacknowledged: 1,
            tx_unconfirmed: 1,
            effective_window: 8,
        });
        let summary = metrics.summary(1.0);
        assert_eq!(summary.tx_unconfirmed, Some(3));
        assert_eq!(summary.lost_messages, 2);
        assert_eq!(summary.retries_sent, 2);
        assert_eq!(summary.backpressure_dropped, 2);
        assert_eq!(summary.data_backpressure_dropped, 1);
        assert!(summary.loss_ratio_valid);
        assert_eq!(summary.loss_ratio, 0.2);
    }

    #[test]
    fn computes_goodput_and_percentiles() {
        let mut metrics = Metrics::new(true);
        for sequence in 0..4 {
            metrics.record_data(&data(sequence, b"abcd"), (sequence + 1) * 1_000_000, 0);
        }
        let summary = metrics.summary(2.0);
        assert_eq!(summary.bytes_received, 16);
        assert_eq!(summary.goodput_mbps, 0.000064);
        assert_eq!(summary.latency_p95_us, Some(4000));
        assert_eq!(summary.latency_p99_us, Some(4000));
    }
}

#[cfg(test)]
mod inflight_tests {
    use super::*;

    fn data_message<'a>(sequence: u64, payload: &'a [u8]) -> BenchMessage<'a> {
        BenchMessage {
            message_type: MessageType::Data,
            test_id: 1,
            message_sequence: sequence,
            total_messages: 0,
            total_bytes: 0,
            payload,
        }
    }

    #[test]
    fn in_flight_rows_do_not_count_unsent_tail_as_loss() {
        let mut metrics = Metrics::new(false);
        metrics.expected_messages = Some(1000);
        // 100 of 1000 delivered, contiguous from zero.
        for sequence in 0..100u64 {
            let message = data_message(sequence, b"x");
            metrics.record_data_from(2, &message, 0, 0);
        }
        let interim = metrics.summary(1.0);
        assert_eq!(interim.lost_messages, 0);
        assert!(interim.loss_ratio_valid);
        assert_eq!(interim.loss_ratio, 0.0);

        // A real hole below the high-water mark is visible mid-run.
        let message = data_message(101, b"x");
        metrics.record_data_from(2, &message, 0, 0);
        let interim = metrics.summary(1.0);
        assert_eq!(interim.lost_messages, 1);
        // Baseline is the send high-water mark (102), not 1000.
        assert!(interim.loss_ratio > 0.005 && interim.loss_ratio < 0.02);

        // Before completion the final count still must not swamp the row.
        metrics.expected_messages = Some(1000);
        let interim = metrics.summary(1.0);
        assert!(interim.loss_ratio < 0.02);

        // Final report: the explicit expected count is authoritative.
        let final_summary = metrics.summary_final(1.0);
        assert_eq!(final_summary.lost_messages, 899); // 101 sent-through + tail
        assert!(final_summary.loss_ratio > 0.85);
    }

    #[test]
    fn stop_control_marks_completion_for_the_expected_baseline() {
        let mut metrics = Metrics::new(false);
        let mut start = data_message(0, b"");
        start.message_type = MessageType::Start;
        start.total_messages = 10;
        metrics.record_control(&start);
        for sequence in 0..5u64 {
            let message = data_message(sequence, b"x");
            metrics.record_data_from(2, &message, 0, 0);
        }
        assert_eq!(metrics.summary(1.0).lost_messages, 0);
        let mut stop = data_message(0, b"");
        stop.message_type = MessageType::Stop;
        stop.total_messages = 10;
        metrics.record_control(&stop);
        assert_eq!(metrics.summary(1.0).lost_messages, 5);
    }
}
