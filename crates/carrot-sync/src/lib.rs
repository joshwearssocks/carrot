//! `carrot-sync` transfer semantics: message codec, SHA-256, payload pool,
//! and the pure decision functions of the transfer state machine.
//!
//! The wire is ordinary Carrot DATA payloads (spec `file_transfer_tool.md`);
//! nothing here changes the core, codec, or frame formats.

pub mod codec;
pub mod pool;
pub mod sha256;
pub mod transfer;

pub use codec::{FailReason, Message, TransferKind};
pub use pool::SlotPool;
pub use sha256::Sha256;
pub use transfer::{Outcome, SenderPhase};
