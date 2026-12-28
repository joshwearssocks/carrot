#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObservabilityStrategy {
    Rx,
    Tx,
    Hybrid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StaleDataPolicy {
    Drop,
    All,
    Latest,
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub participant_id: u16,
    pub strategy: ObservabilityStrategy,
    pub stale_policy: StaleDataPolicy,
    pub latency_deadline_us: u32,
    pub retry_period_us: u32,
    pub total_retries: u16,
    pub hybrid_ack_interval: u32,
    pub retry_window: usize,
    pub reorder_window: usize,
    pub reorder_timeout_us: u32,
    pub message_timeout_us: u32,
    pub clock_sync: bool,
    pub latency_metrics: bool,
    pub max_frame_size: usize,
    pub queue_capacity: usize,
    pub reassembly_buffer_size: usize,
    /// Append the flow-control headroom block to positive acknowledgements
    /// (spec 6.1/6.4). Acted on only by reliable-preset senders.
    pub flow_control_advertise: bool,
    pub retry_enabled: bool,
    pub reliable: bool,
    pub initial_sequence: u16,
    pub initial_wrapped: bool,
    pub dynamic_discovery: bool,
    pub discovery_window_us: u32,
    pub discovery_announce_period_us: u32,
    pub discovery_retry_period_us: u32,
    pub discovery_max_retries: u16,
    pub discovery_backoff_min_us: u32,
    pub discovery_backoff_max_us: u32,
    /// R2: maximum RX-strategy loss-report holdoff in microseconds.
    pub nack_report_delay_us: u32,
    /// R2: effective holdoff cap as a percentage of the latency deadline.
    pub nack_delay_deadline_percent: u32,
    /// R1: reliable receiver tracking table bound.
    pub max_tracked_receivers: usize,
    /// R1: silent tracked receiver liveness event timeout; 0 disables.
    pub receiver_liveness_timeout_us: u32,
    /// R6.3: caller-supplied randomness draw (state -> value). With `None`
    /// every randomized behavior collapses to its deterministic minimum.
    pub draw: Option<fn(&mut u64) -> u64>,
    pub draw_state: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigError {
    InvalidParticipantId,
    InvalidRetryWindow,
    InvalidReorderWindow,
    InvalidHybridInterval,
    InvalidFrameSize,
    InvalidQueueCapacity,
    InvalidReassemblySize,
    InvalidDiscoveryWindow,
    InvalidDiscoveryBackoff,
    InvalidReliableStrategy,
    InvalidReliableRetry,
    InvalidWindowCombination,
    InvalidTrackedReceivers,
    InvalidNackDelay,
}

impl Config {
    pub fn new(participant_id: u16) -> Self {
        Self {
            participant_id,
            strategy: ObservabilityStrategy::Rx,
            stale_policy: StaleDataPolicy::Drop,
            latency_deadline_us: 1_000_000,
            retry_period_us: 10_000,
            total_retries: 3,
            hybrid_ack_interval: 8,
            retry_window: 8,
            reorder_window: 8,
            reorder_timeout_us: 50_000,
            message_timeout_us: 1_000_000,
            clock_sync: false,
            latency_metrics: false,
            max_frame_size: 1472,
            queue_capacity: 16,
            reassembly_buffer_size: 4096,
            flow_control_advertise: false,
            retry_enabled: false,
            reliable: false,
            initial_sequence: 0,
            initial_wrapped: false,
            dynamic_discovery: false,
            discovery_window_us: 1_000_000,
            discovery_announce_period_us: 1_000_000,
            discovery_retry_period_us: 200_000,
            discovery_max_retries: 2,
            discovery_backoff_min_us: 100_000,
            discovery_backoff_max_us: 900_000,
            nack_report_delay_us: 100,
            nack_delay_deadline_percent: 10,
            max_tracked_receivers: 16,
            receiver_liveness_timeout_us: 1_000_000,
            draw: None,
            draw_state: 0,
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.participant_id >= 16384 {
            return Err(ConfigError::InvalidParticipantId);
        }
        if self.retry_window == 0 || self.retry_window >= 32768 {
            return Err(ConfigError::InvalidRetryWindow);
        }
        if self.reorder_window == 0 || self.reorder_window >= 32768 {
            return Err(ConfigError::InvalidReorderWindow);
        }
        // R10.7: retention and reorder spans must stay below the half-space.
        if self.retry_window + self.reorder_window >= 32768 {
            return Err(ConfigError::InvalidWindowCombination);
        }
        if self.max_tracked_receivers == 0 || self.max_tracked_receivers > 32 {
            return Err(ConfigError::InvalidTrackedReceivers);
        }
        if self.nack_delay_deadline_percent > 100 {
            return Err(ConfigError::InvalidNackDelay);
        }
        if self.hybrid_ack_interval == 0 {
            return Err(ConfigError::InvalidHybridInterval);
        }
        if self.max_frame_size <= 24 {
            return Err(ConfigError::InvalidFrameSize);
        }
        if self.queue_capacity == 0 {
            return Err(ConfigError::InvalidQueueCapacity);
        }
        if self.discovery_window_us == 0 {
            return Err(ConfigError::InvalidDiscoveryWindow);
        }
        if self.discovery_backoff_min_us > self.discovery_backoff_max_us {
            return Err(ConfigError::InvalidDiscoveryBackoff);
        }
        if self.reliable && self.strategy == ObservabilityStrategy::Rx {
            return Err(ConfigError::InvalidReliableStrategy);
        }
        if self.reliable && !self.retry_enabled {
            return Err(ConfigError::InvalidReliableRetry);
        }
        Ok(())
    }

    pub fn retry_enabled(&self) -> bool {
        self.retry_enabled
    }

    /// Construct the reliable preset. The core remains single-threaded; the
    /// embedding application is responsible for polling/blocking on backpressure.
    pub fn with_reliable(mut self) -> Result<Self, ConfigError> {
        self.reliable = true;
        self.retry_enabled = true;
        self.validate()?;
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_validation() {
        let config = Config::new(1);
        assert!(config.validate().is_ok());
        assert!(!config.retry_enabled());
        let mut all = config;
        all.stale_policy = StaleDataPolicy::All;
        assert!(!all.retry_enabled());
        let mut reliable = config;
        reliable.strategy = ObservabilityStrategy::Tx;
        reliable.reliable = true;
        assert_eq!(reliable.validate(), Err(ConfigError::InvalidReliableRetry));
        reliable.retry_enabled = true;
        assert!(reliable.validate().is_ok());
        let tx = Config {
            strategy: ObservabilityStrategy::Tx,
            ..Config::new(1)
        };
        assert!(tx.with_reliable().is_ok());
        assert!(Config::new(1).with_reliable().is_err());
        let mut invalid_reliable = config;
        invalid_reliable.reliable = true;
        invalid_reliable.retry_enabled = true;
        assert_eq!(
            invalid_reliable.validate(),
            Err(ConfigError::InvalidReliableStrategy)
        );
        let mut invalid = config;
        invalid.participant_id = 16384;
        assert_eq!(invalid.validate(), Err(ConfigError::InvalidParticipantId));
        let mut window = config;
        window.retry_window = 32768;
        assert_eq!(window.validate(), Err(ConfigError::InvalidRetryWindow));
        assert_eq!(config.discovery_announce_period_us, 1_000_000);
        let mut backoff = config;
        backoff.discovery_backoff_min_us = 900_000;
        backoff.discovery_backoff_max_us = 100_000;
        assert_eq!(
            backoff.validate(),
            Err(ConfigError::InvalidDiscoveryBackoff)
        );
    }
}
