#![no_std]

//! Carrot core protocol types and wire codecs.
//!
//! The core uses fixed-width values and borrowed payload slices. It does not
//! require an allocator, operating system, or target-specific cache policy.

pub mod codec;
pub mod config;
pub mod core;
pub mod crc;
pub mod frame;
pub mod transport;

pub use codec::{
    decode_datagram_into, decode_frame, encode_datagram_into, encode_frame, DecodedDatagram,
    EncodedFrame,
};
pub use config::{Config, ConfigError, ObservabilityStrategy, StaleDataPolicy};
pub use core::{
    Core, CoreError, CoreEvent, DiscoveryInfo, DiscoveryState, FlushStatus,
    ObservabilityStats, OwnedMessage, MAX_TRACKED_RECEIVERS,
};
pub use crc::crc16_ccitt_false;
pub use frame::{AckFrame, DataFrame, DiscoveryFrame, Frame, FrameKind, Message};
pub use transport::{ReceivedDatagram, SourceIdentity, Transport, TransportError};
