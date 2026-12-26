use carrot_core::config::{ObservabilityStrategy, StaleDataPolicy};
use core::fmt;
use serde::Serialize;

pub const MAGIC: u16 = 0x4250;
pub const VERSION: u8 = 2;
pub const HEADER_LEN: usize = 36;
pub const SETUP_LEN: usize = 72;
pub const AGGREGATE_STATS_LEN: usize = 76;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageType {
    Start,
    Data,
    Stop,
    Stats,
    Echo,
}

impl MessageType {
    fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Start),
            1 => Some(Self::Data),
            2 => Some(Self::Stop),
            3 => Some(Self::Stats),
            4 => Some(Self::Echo),
            _ => None,
        }
    }

    fn as_u8(self) -> u8 {
        match self {
            Self::Start => 0,
            Self::Data => 1,
            Self::Stop => 2,
            Self::Stats => 3,
            Self::Echo => 4,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Read,
    Echo,
    Broadcast,
}

impl Operation {
    fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Read),
            1 => Some(Self::Echo),
            2 => Some(Self::Broadcast),
            _ => None,
        }
    }

    fn as_u8(self) -> u8 {
        match self {
            Self::Read => 0,
            Self::Echo => 1,
            Self::Broadcast => 2,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TestSetup {
    pub operation: Operation,
    pub strategy: ObservabilityStrategy,
    pub stale_policy: StaleDataPolicy,
    pub duration_secs: u32,
    pub message_count: u64,
    pub message_size: u32,
    pub rate_messages_per_sec: u32,
    pub rate_megabits_per_sec_x1000: u64,
    pub hybrid_ack_interval: u32,
    pub latency_deadline_us: u32,
    pub total_retries: u16,
    pub retry_window: u16,
    pub reorder_window: u16,
    pub retry_period_us: u32,
    pub reorder_timeout_us: u32,
    pub message_timeout_us: u32,
    pub queue_capacity: u32,
    pub reassembly_buffer_size: u32,
    pub max_frame_size: u32,
    pub retry_enabled: bool,
    pub reliable: bool,
    pub clock_sync: bool,
    pub latency_metrics: bool,
    pub initial_wrapped: bool,
    pub dynamic_discovery: bool,
}

impl Default for TestSetup {
    fn default() -> Self {
        Self {
            operation: Operation::Read,
            strategy: ObservabilityStrategy::Rx,
            stale_policy: StaleDataPolicy::Drop,
            duration_secs: 10,
            message_count: 0,
            message_size: 1024,
            rate_messages_per_sec: 0,
            rate_megabits_per_sec_x1000: 0,
            hybrid_ack_interval: 8,
            latency_deadline_us: 1_000_000,
            total_retries: 3,
            retry_window: 8,
            reorder_window: 8,
            retry_period_us: 10_000,
            reorder_timeout_us: 50_000,
            message_timeout_us: 1_000_000,
            queue_capacity: 0,
            reassembly_buffer_size: 0,
            max_frame_size: 0,
            retry_enabled: false,
            reliable: false,
            clock_sync: false,
            latency_metrics: false,
            initial_wrapped: false,
            dynamic_discovery: false,
        }
    }
}

impl TestSetup {
    fn flags(&self) -> u8 {
        (self.retry_enabled as u8)
            | ((self.clock_sync as u8) << 1)
            | ((self.latency_metrics as u8) << 2)
            | ((self.initial_wrapped as u8) << 3)
            | ((self.dynamic_discovery as u8) << 4)
            | ((self.reliable as u8) << 5)
    }

    fn set_flags(&mut self, flags: u8) -> Result<(), ProfileError> {
        if flags & 0xC0 != 0 {
            return Err(ProfileError::InvalidFlags);
        }
        self.retry_enabled = flags & 1 != 0;
        self.reliable = flags & (1 << 5) != 0;
        self.clock_sync = flags & (1 << 1) != 0;
        self.latency_metrics = flags & (1 << 2) != 0;
        self.initial_wrapped = flags & (1 << 3) != 0;
        self.dynamic_discovery = flags & (1 << 4) != 0;
        Ok(())
    }

    pub fn encode_into(&self, out: &mut [u8]) -> Result<usize, ProfileError> {
        if out.len() < SETUP_LEN {
            return Err(ProfileError::BufferTooSmall);
        }
        if self.message_size == 0 {
            return Err(ProfileError::InvalidTotals);
        }
        if self.rate_messages_per_sec > 0 && self.rate_megabits_per_sec_x1000 > 0 {
            return Err(ProfileError::InvalidTotals);
        }
        if self.reliable && (self.strategy == ObservabilityStrategy::Rx || !self.retry_enabled) {
            return Err(ProfileError::InvalidFlags);
        }
        out[0] = self.operation.as_u8();
        out[1] = match self.strategy {
            ObservabilityStrategy::Rx => 0,
            ObservabilityStrategy::Tx => 1,
            ObservabilityStrategy::Hybrid => 2,
        };
        out[2] = match self.stale_policy {
            StaleDataPolicy::Drop => 0,
            StaleDataPolicy::All => 1,
            StaleDataPolicy::Latest => 2,
        };
        out[3] = self.flags();
        put_u32(out, 4, self.duration_secs);
        put_u64(out, 8, self.message_count);
        put_u32(out, 16, self.message_size);
        put_u32(out, 20, self.rate_messages_per_sec);
        put_u64(out, 24, self.rate_megabits_per_sec_x1000);
        put_u32(out, 32, self.hybrid_ack_interval);
        put_u32(out, 36, self.latency_deadline_us);
        put_u16(out, 40, self.total_retries);
        put_u16(out, 42, self.retry_window);
        put_u16(out, 44, self.reorder_window);
        put_u16(out, 46, 0);
        put_u32(out, 48, self.retry_period_us);
        put_u32(out, 52, self.reorder_timeout_us);
        put_u32(out, 56, self.message_timeout_us);
        put_u32(out, 60, self.queue_capacity);
        put_u32(out, 64, self.reassembly_buffer_size);
        put_u32(out, 68, self.max_frame_size);
        Ok(SETUP_LEN)
    }

    pub fn decode(bytes: &[u8]) -> Result<(Self, usize), ProfileError> {
        if bytes.len() != SETUP_LEN {
            return Err(ProfileError::InvalidLength);
        }
        let operation = Operation::from_u8(bytes[0]).ok_or(ProfileError::InvalidType)?;
        let strategy = match bytes[1] {
            0 => ObservabilityStrategy::Rx,
            1 => ObservabilityStrategy::Tx,
            2 => ObservabilityStrategy::Hybrid,
            _ => return Err(ProfileError::InvalidType),
        };
        let stale_policy = match bytes[2] {
            0 => StaleDataPolicy::Drop,
            1 => StaleDataPolicy::All,
            2 => StaleDataPolicy::Latest,
            _ => return Err(ProfileError::InvalidType),
        };
        let mut setup = Self {
            operation,
            strategy,
            stale_policy,
            duration_secs: read_u32(bytes, 4),
            message_count: read_u64(bytes, 8),
            message_size: read_u32(bytes, 16),
            rate_messages_per_sec: read_u32(bytes, 20),
            rate_megabits_per_sec_x1000: read_u64(bytes, 24),
            hybrid_ack_interval: read_u32(bytes, 32),
            latency_deadline_us: read_u32(bytes, 36),
            total_retries: read_u16(bytes, 40),
            retry_window: read_u16(bytes, 42),
            reorder_window: read_u16(bytes, 44),
            retry_period_us: read_u32(bytes, 48),
            reorder_timeout_us: read_u32(bytes, 52),
            message_timeout_us: read_u32(bytes, 56),
            queue_capacity: read_u32(bytes, 60),
            reassembly_buffer_size: read_u32(bytes, 64),
            max_frame_size: read_u32(bytes, 68),
            ..Self::default()
        };
        setup.set_flags(bytes[3])?;
        if read_u16(bytes, 46) != 0 {
            return Err(ProfileError::InvalidFlags);
        }
        if setup.message_size == 0
            || (setup.rate_messages_per_sec > 0 && setup.rate_megabits_per_sec_x1000 > 0)
        {
            return Err(ProfileError::InvalidTotals);
        }
        if setup.reliable && (setup.strategy == ObservabilityStrategy::Rx || !setup.retry_enabled) {
            return Err(ProfileError::InvalidFlags);
        }
        Ok((setup, SETUP_LEN))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct AggregateStats {
    pub total_messages: u64,
    pub total_bytes: u64,
    pub average_goodput_mbps_x1000: u64,
    pub lost_messages: u64,
    pub loss_ratio_ppm: u32,
    pub latency_min_us: u64,
    pub latency_mean_us: u64,
    pub latency_p95_us: u64,
    pub latency_p99_us: u64,
    pub latency_max_us: u64,
}

impl AggregateStats {
    pub fn encode_into(&self, out: &mut [u8]) -> Result<usize, ProfileError> {
        if out.len() < AGGREGATE_STATS_LEN {
            return Err(ProfileError::BufferTooSmall);
        }
        put_u64(out, 0, self.total_messages);
        put_u64(out, 8, self.total_bytes);
        put_u64(out, 16, self.average_goodput_mbps_x1000);
        put_u64(out, 24, self.lost_messages);
        put_u32(out, 32, self.loss_ratio_ppm);
        put_u64(out, 36, self.latency_min_us);
        put_u64(out, 44, self.latency_mean_us);
        put_u64(out, 52, self.latency_p95_us);
        put_u64(out, 60, self.latency_p99_us);
        put_u64(out, 68, self.latency_max_us);
        Ok(AGGREGATE_STATS_LEN)
    }

    pub fn decode(bytes: &[u8]) -> Result<(Self, usize), ProfileError> {
        if bytes.len() != AGGREGATE_STATS_LEN {
            return Err(ProfileError::InvalidLength);
        }
        Ok((
            Self {
                total_messages: read_u64(bytes, 0),
                total_bytes: read_u64(bytes, 8),
                average_goodput_mbps_x1000: read_u64(bytes, 16),
                lost_messages: read_u64(bytes, 24),
                loss_ratio_ppm: read_u32(bytes, 32),
                latency_min_us: read_u64(bytes, 36),
                latency_mean_us: read_u64(bytes, 44),
                latency_p95_us: read_u64(bytes, 52),
                latency_p99_us: read_u64(bytes, 60),
                latency_max_us: read_u64(bytes, 68),
            },
            AGGREGATE_STATS_LEN,
        ))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct RttStats {
    pub server_id: u16,
    pub samples: u64,
    pub min_us: u64,
    pub mean_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BenchMessage<'a> {
    pub message_type: MessageType,
    pub test_id: u64,
    pub message_sequence: u64,
    pub payload: &'a [u8],
    pub total_messages: u32,
    pub total_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProfileError {
    BufferTooSmall,
    InvalidMagic,
    InvalidVersion,
    InvalidType,
    InvalidLength,
    InvalidTotals,
    InvalidFlags,
}

impl fmt::Display for ProfileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

fn put_u16(out: &mut [u8], offset: usize, value: u16) {
    out[offset..offset + 2].copy_from_slice(&value.to_be_bytes());
}

fn put_u32(out: &mut [u8], offset: usize, value: u32) {
    out[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
}

fn put_u64(out: &mut [u8], offset: usize, value: u64) {
    out[offset..offset + 8].copy_from_slice(&value.to_be_bytes());
}

fn read_u16(bytes: &[u8], offset: usize) -> u16 {
    u16::from_be_bytes([bytes[offset], bytes[offset + 1]])
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ])
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    let mut value = [0u8; 8];
    value.copy_from_slice(&bytes[offset..offset + 8]);
    u64::from_be_bytes(value)
}

impl<'a> BenchMessage<'a> {
    pub fn wire_len(&self) -> usize {
        HEADER_LEN + self.payload.len()
    }

    fn validate(&self) -> Result<(), ProfileError> {
        match self.message_type {
            MessageType::Start => {
                if !self.payload.is_empty() && self.payload.len() != SETUP_LEN {
                    return Err(ProfileError::InvalidLength);
                }
                if self.message_sequence != 0 {
                    return Err(ProfileError::InvalidTotals);
                }
            }
            MessageType::Data | MessageType::Echo => {
                if self.total_messages != 0 || self.total_bytes != 0 {
                    return Err(ProfileError::InvalidTotals);
                }
            }
            MessageType::Stop => {
                if !self.payload.is_empty() {
                    return Err(ProfileError::InvalidTotals);
                }
                if self.message_sequence != self.total_messages as u64 {
                    return Err(ProfileError::InvalidTotals);
                }
            }
            MessageType::Stats => {
                if self.payload.len() != AGGREGATE_STATS_LEN {
                    return Err(ProfileError::InvalidLength);
                }
                if self.message_sequence != self.total_messages as u64 {
                    return Err(ProfileError::InvalidTotals);
                }
            }
        }
        Ok(())
    }

    pub fn encode_into(&self, out: &mut [u8]) -> Result<usize, ProfileError> {
        self.validate()?;
        let required = self.wire_len();
        if out.len() < required {
            return Err(ProfileError::BufferTooSmall);
        }
        put_u16(out, 0, MAGIC);
        out[2] = VERSION;
        out[3] = self.message_type.as_u8();
        put_u64(out, 4, self.test_id);
        put_u64(out, 12, self.message_sequence);
        put_u32(out, 20, self.payload.len() as u32);
        put_u32(out, 24, self.total_messages);
        put_u64(out, 28, self.total_bytes);
        out[HEADER_LEN..required].copy_from_slice(self.payload);
        Ok(required)
    }

    pub fn decode(bytes: &'a [u8]) -> Result<(Self, usize), ProfileError> {
        if bytes.len() < HEADER_LEN {
            return Err(ProfileError::InvalidLength);
        }
        if read_u16(bytes, 0) != MAGIC {
            return Err(ProfileError::InvalidMagic);
        }
        if bytes[2] != VERSION {
            return Err(ProfileError::InvalidVersion);
        }
        let message_type = MessageType::from_u8(bytes[3]).ok_or(ProfileError::InvalidType)?;
        let payload_length = read_u32(bytes, 20) as usize;
        let required = HEADER_LEN
            .checked_add(payload_length)
            .ok_or(ProfileError::InvalidLength)?;
        if bytes.len() != required {
            return Err(ProfileError::InvalidLength);
        }
        let message = Self {
            message_type,
            test_id: read_u64(bytes, 4),
            message_sequence: read_u64(bytes, 12),
            payload: &bytes[HEADER_LEN..],
            total_messages: read_u32(bytes, 24),
            total_bytes: read_u64(bytes, 28),
        };
        message.validate()?;
        Ok((message, required))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(message_type: MessageType) -> BenchMessage<'static> {
        BenchMessage {
            message_type,
            test_id: 42,
            message_sequence: if message_type == MessageType::Stop {
                3
            } else {
                0
            },
            payload: if message_type == MessageType::Data {
                b"abc"
            } else {
                b""
            },
            total_messages: if message_type == MessageType::Data {
                0
            } else {
                3
            },
            total_bytes: if message_type == MessageType::Data {
                0
            } else {
                9
            },
        }
    }

    #[test]
    fn round_trip_all_message_types() {
        for message_type in [MessageType::Start, MessageType::Data, MessageType::Stop] {
            let message = message(message_type);
            let mut bytes = [0u8; 64];
            let written = message.encode_into(&mut bytes).unwrap();
            let (decoded, consumed) = BenchMessage::decode(&bytes[..written]).unwrap();
            assert_eq!(consumed, written);
            assert_eq!(decoded, message);
        }
    }

    #[test]
    fn setup_and_aggregate_stats_round_trip() {
        let setup = TestSetup {
            operation: Operation::Echo,
            strategy: ObservabilityStrategy::Hybrid,
            stale_policy: StaleDataPolicy::All,
            duration_secs: 0,
            message_count: 25,
            message_size: 1024,
            rate_messages_per_sec: 0,
            rate_megabits_per_sec_x1000: 1000,
            hybrid_ack_interval: 4,
            latency_deadline_us: 2_000_000,
            total_retries: 5,
            retry_window: 16,
            reorder_window: 16,
            retry_period_us: 50_000,
            reorder_timeout_us: 100_000,
            message_timeout_us: 2_000_000,
            queue_capacity: 32,
            reassembly_buffer_size: 2048,
            max_frame_size: 1400,
            retry_enabled: true,
            reliable: true,
            clock_sync: true,
            latency_metrics: true,
            initial_wrapped: true,
            dynamic_discovery: true,
        };
        let mut bytes = [0u8; SETUP_LEN];
        assert_eq!(setup.encode_into(&mut bytes).unwrap(), SETUP_LEN);
        let (decoded, consumed) = TestSetup::decode(&bytes).unwrap();
        assert_eq!(consumed, SETUP_LEN);
        assert_eq!(decoded, setup);

        let stats = AggregateStats {
            total_messages: 25,
            total_bytes: 25_600,
            average_goodput_mbps_x1000: 1024,
            lost_messages: 2,
            loss_ratio_ppm: 80_000,
            latency_min_us: 10,
            latency_mean_us: 20,
            latency_p95_us: 30,
            latency_p99_us: 40,
            latency_max_us: 50,
        };
        let mut stats_bytes = [0u8; AGGREGATE_STATS_LEN];
        assert_eq!(
            stats.encode_into(&mut stats_bytes).unwrap(),
            AGGREGATE_STATS_LEN
        );
        let (decoded_stats, consumed) = AggregateStats::decode(&stats_bytes).unwrap();
        assert_eq!(consumed, AGGREGATE_STATS_LEN);
        assert_eq!(decoded_stats, stats);
    }

    #[test]
    fn reliable_setup_requires_retry_and_tx_or_hybrid() {
        let mut setup = TestSetup {
            strategy: ObservabilityStrategy::Tx,
            reliable: true,
            ..TestSetup::default()
        };
        let mut bytes = [0u8; SETUP_LEN];
        assert_eq!(
            setup.encode_into(&mut bytes),
            Err(ProfileError::InvalidFlags)
        );
        setup.retry_enabled = true;
        setup.encode_into(&mut bytes).unwrap();
        assert!(TestSetup::decode(&bytes).is_ok());
        setup.strategy = ObservabilityStrategy::Rx;
        assert_eq!(
            setup.encode_into(&mut bytes),
            Err(ProfileError::InvalidFlags)
        );
    }

    #[test]
    fn rejects_invalid_headers_and_lengths() {
        let message = message(MessageType::Data);
        let mut bytes = [0u8; 64];
        let written = message.encode_into(&mut bytes).unwrap();
        bytes[0] = 0;
        assert_eq!(
            BenchMessage::decode(&bytes[..written]),
            Err(ProfileError::InvalidMagic)
        );
        bytes[0] = 0x42;
        bytes[2] = VERSION + 1;
        assert_eq!(
            BenchMessage::decode(&bytes[..written]),
            Err(ProfileError::InvalidVersion)
        );
        bytes[2] = VERSION;
        assert!(BenchMessage::decode(&bytes[..written - 1]).is_err());
    }

    #[test]
    fn empty_data_message_is_valid() {
        let message = BenchMessage {
            message_type: MessageType::Data,
            test_id: 1,
            message_sequence: 0,
            payload: b"",
            total_messages: 0,
            total_bytes: 0,
        };
        let mut bytes = [0u8; 36];
        let written = message.encode_into(&mut bytes).unwrap();
        assert_eq!(written, 36);
        assert!(BenchMessage::decode(&bytes).is_ok());
    }

    #[test]
    fn setup_rejects_invalid_rates_and_reserved_bits() {
        let mut setup = TestSetup {
            rate_messages_per_sec: 1,
            rate_megabits_per_sec_x1000: 1,
            ..TestSetup::default()
        };
        let mut bytes = [0u8; SETUP_LEN];
        assert!(setup.encode_into(&mut bytes).is_err());
        setup.rate_messages_per_sec = 0;
        setup.encode_into(&mut bytes).unwrap();
        bytes[46] = 1;
        assert!(TestSetup::decode(&bytes).is_err());
    }
}
