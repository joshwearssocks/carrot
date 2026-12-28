//! Wire codec for the five `carrot-sync` message kinds. All integers are
//! big-endian, matching the Carrot convention.

pub const DIGEST_SHA256: u8 = 1;

/// Fixed wire sizes before variable tails.
pub const START_HEAD: usize = 23;
pub const DATA_HEAD: usize = 17; // kind + transfer_id + chunk index (u64)
pub const END_WIRE: usize = 49;
pub const OK_WIRE: usize = 9;
pub const FAIL_WIRE: usize = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TransferKind {
    Start = 0,
    Data = 1,
    End = 2,
    Ok = 3,
    Fail = 4,
}

impl TransferKind {
    fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Start),
            1 => Some(Self::Data),
            2 => Some(Self::End),
            3 => Some(Self::Ok),
            4 => Some(Self::Fail),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FailReason {
    /// `.part` or target already exists and overwrite is disabled.
    Exists = 1,
    /// Declared file size exceeds the receiver's `--max-size`.
    TooBig = 2,
    /// Unsupported digest algorithm.
    UnsupportedDigest = 3,
    /// Final size, chunk count, or digest verification failed.
    Verify = 4,
    /// Receiver could not create or write the output file.
    Io = 5,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Start<'a> {
    pub transfer_id: u64,
    pub file_size: u64,
    pub chunk_size: u32,
    pub digest_alg: u8,
    pub name: &'a [u8],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct End {
    pub transfer_id: u64,
    pub chunk_count: u64,
    pub digest: [u8; 32],
}

/// A decoded `carrot-sync` message borrowing the original payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Message<'a> {
    Start(Start<'a>),
    Data {
        transfer_id: u64,
        chunk_index: u64,
        bytes: &'a [u8],
    },
    End(End),
    Ok {
        transfer_id: u64,
    },
    Fail {
        transfer_id: u64,
        reason: FailReason,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodecError {
    Truncated,
    NameTooLong,
    Reason,
}

impl core::fmt::Display for CodecError {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(formatter, "{self:?}")
    }
}

fn put_u32(out: &mut [u8], offset: usize, value: u32) {
    out[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
}

fn put_u64(out: &mut [u8], offset: usize, value: u64) {
    out[offset..offset + 8].copy_from_slice(&value.to_be_bytes());
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes(bytes[offset..offset + 4].try_into().expect("4 bytes"))
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_be_bytes(bytes[offset..offset + 8].try_into().expect("8 bytes"))
}

pub fn encode_start(
    transfer_id: u64,
    file_size: u64,
    chunk_size: u32,
    name: &[u8],
    out: &mut [u8],
) -> Result<usize, CodecError> {
    if name.len() > u8::MAX as usize {
        return Err(CodecError::NameTooLong);
    }
    let total = START_HEAD + name.len();
    if out.len() < total {
        return Err(CodecError::Truncated);
    }
    out[0] = TransferKind::Start as u8;
    put_u64(out, 1, transfer_id);
    put_u64(out, 9, file_size);
    put_u32(out, 17, chunk_size);
    out[21] = DIGEST_SHA256;
    out[22] = name.len() as u8;
    out[START_HEAD..total].copy_from_slice(name);
    Ok(total)
}

pub fn encode_data(
    transfer_id: u64,
    chunk_index: u64,
    bytes: &[u8],
    out: &mut [u8],
) -> Result<usize, CodecError> {
    let total = DATA_HEAD + bytes.len();
    if out.len() < total {
        return Err(CodecError::Truncated);
    }
    out[0] = TransferKind::Data as u8;
    put_u64(out, 1, transfer_id);
    put_u64(out, 9, chunk_index);
    out[DATA_HEAD..total].copy_from_slice(bytes);
    Ok(total)
}

pub fn encode_end(
    transfer_id: u64,
    chunk_count: u64,
    digest: &[u8; 32],
    out: &mut [u8],
) -> Result<usize, CodecError> {
    if out.len() < END_WIRE {
        return Err(CodecError::Truncated);
    }
    out[0] = TransferKind::End as u8;
    put_u64(out, 1, transfer_id);
    put_u64(out, 9, chunk_count);
    out[17..49].copy_from_slice(digest);
    Ok(END_WIRE)
}

pub fn encode_ok(transfer_id: u64, out: &mut [u8]) -> Result<usize, CodecError> {
    if out.len() < OK_WIRE {
        return Err(CodecError::Truncated);
    }
    out[0] = TransferKind::Ok as u8;
    put_u64(out, 1, transfer_id);
    Ok(OK_WIRE)
}

pub fn encode_fail(
    transfer_id: u64,
    reason: FailReason,
    out: &mut [u8],
) -> Result<usize, CodecError> {
    if out.len() < FAIL_WIRE {
        return Err(CodecError::Truncated);
    }
    out[0] = TransferKind::Fail as u8;
    put_u64(out, 1, transfer_id);
    out[9] = reason as u8;
    Ok(FAIL_WIRE)
}

/// Decode a Carrot DATA payload. `Ok(None)` means the payload is not
/// `carrot-sync` traffic (foreign kind byte) and must be ignored silently;
/// a known kind with insufficient bytes is a `CodecError`.
pub fn decode(payload: &[u8]) -> Result<Option<Message<'_>>, CodecError> {
    let Some(&kind_byte) = payload.first() else {
        return Ok(None);
    };
    let Some(kind) = TransferKind::from_byte(kind_byte) else {
        return Ok(None);
    };
    match kind {
        TransferKind::Start => {
            if payload.len() < START_HEAD {
                return Err(CodecError::Truncated);
            }
            let name_len = payload[22] as usize;
            if payload.len() != START_HEAD + name_len {
                return Err(CodecError::Truncated);
            }
            Ok(Some(Message::Start(Start {
                transfer_id: read_u64(payload, 1),
                file_size: read_u64(payload, 9),
                chunk_size: read_u32(payload, 17),
                digest_alg: payload[21],
                name: &payload[START_HEAD..],
            })))
        }
        TransferKind::Data => {
            if payload.len() < DATA_HEAD {
                return Err(CodecError::Truncated);
            }
            Ok(Some(Message::Data {
                transfer_id: read_u64(payload, 1),
                chunk_index: read_u64(payload, 9),
                bytes: &payload[DATA_HEAD..],
            }))
        }
        TransferKind::End => {
            if payload.len() != END_WIRE {
                return Err(CodecError::Truncated);
            }
            let mut digest = [0u8; 32];
            digest.copy_from_slice(&payload[17..49]);
            Ok(Some(Message::End(End {
                transfer_id: read_u64(payload, 1),
                chunk_count: read_u64(payload, 9),
                digest,
            })))
        }
        TransferKind::Ok => {
            if payload.len() != OK_WIRE {
                return Err(CodecError::Truncated);
            }
            Ok(Some(Message::Ok {
                transfer_id: read_u64(payload, 1),
            }))
        }
        TransferKind::Fail => {
            if payload.len() != FAIL_WIRE {
                return Err(CodecError::Truncated);
            }
            let reason = match payload[9] {
                1 => FailReason::Exists,
                2 => FailReason::TooBig,
                3 => FailReason::UnsupportedDigest,
                4 => FailReason::Verify,
                5 => FailReason::Io,
                _ => return Err(CodecError::Reason),
            };
            Ok(Some(Message::Fail {
                transfer_id: read_u64(payload, 1),
                reason,
            }))
        }
    }
}

/// Convenience used by both roles: is this delivered payload a message of
/// the given transfer, and which kind?
pub fn kind_of(payload: &[u8]) -> Option<(u64, TransferKind)> {
    match decode(payload).ok()? {
        Some(Message::Start(start)) => Some((start.transfer_id, TransferKind::Start)),
        Some(Message::Data { transfer_id, .. }) => Some((transfer_id, TransferKind::Data)),
        Some(Message::End(end)) => Some((end.transfer_id, TransferKind::End)),
        Some(Message::Ok { transfer_id }) => Some((transfer_id, TransferKind::Ok)),
        Some(Message::Fail { transfer_id, .. }) => Some((transfer_id, TransferKind::Fail)),
        None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_round_trip() {
        let mut buffer = [0u8; 64];
        let written =
            encode_start(0xdead_beef_0000_0001, 12345, 1400, b"name.txt", &mut buffer).unwrap();
        match decode(&buffer[..written]).unwrap() {
            Some(Message::Start(start)) => {
                assert_eq!(start.transfer_id, 0xdead_beef_0000_0001);
                assert_eq!(start.file_size, 12345);
                assert_eq!(start.chunk_size, 1400);
                assert_eq!(start.digest_alg, DIGEST_SHA256);
                assert_eq!(start.name, b"name.txt");
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn data_round_trip_with_empty_and_full_chunks() {
        let mut buffer = [0u8; 256];
        let written = encode_data(7, 0, b"", &mut buffer).unwrap();
        assert_eq!(written, DATA_HEAD);
        match decode(&buffer[..written]).unwrap() {
            Some(Message::Data {
                transfer_id,
                chunk_index,
                bytes,
            }) => {
                assert_eq!(transfer_id, 7);
                assert_eq!(chunk_index, 0);
                assert!(bytes.is_empty());
            }
            other => panic!("unexpected {other:?}"),
        }
        let payload = [0xa5u8; 100];
        let written = encode_data(7, u64::MAX, &payload, &mut buffer).unwrap();
        match decode(&buffer[..written]).unwrap() {
            Some(Message::Data {
                chunk_index, bytes, ..
            }) => {
                assert_eq!(chunk_index, u64::MAX);
                assert_eq!(bytes, &payload);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn end_ok_fail_round_trips() {
        let mut buffer = [0u8; 64];
        let digest = [0x42u8; 32];
        let written = encode_end(9, 1234, &digest, &mut buffer).unwrap();
        match decode(&buffer[..written]).unwrap() {
            Some(Message::End(end)) => {
                assert_eq!(end.chunk_count, 1234);
                assert_eq!(end.digest, digest);
            }
            other => panic!("unexpected {other:?}"),
        }
        let written = encode_ok(9, &mut buffer).unwrap();
        assert!(matches!(
            decode(&buffer[..written]).unwrap(),
            Some(Message::Ok { transfer_id: 9 })
        ));
        let written = encode_fail(9, FailReason::TooBig, &mut buffer).unwrap();
        match decode(&buffer[..written]).unwrap() {
            Some(Message::Fail {
                transfer_id,
                reason,
            }) => {
                assert_eq!(transfer_id, 9);
                assert_eq!(reason, FailReason::TooBig);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn foreign_payloads_are_ignored_not_malformed() {
        // Kind byte outside the carrot-sync range: not our traffic.
        assert_eq!(decode(&[9, 1, 2, 3]).unwrap(), None);
        assert_eq!(decode(&[]).unwrap(), None);
        // Known kind, wrong length: malformed.
        assert_eq!(
            decode(&[0, 0, 0]).unwrap_err(),
            CodecError::Truncated,
            "kind 0 with three bytes"
        );
        assert_eq!(decode(&[2, 0]).unwrap_err(), CodecError::Truncated);
        assert_eq!(decode(&[3]).unwrap_err(), CodecError::Truncated);
        // Unknown fail reason.
        let mut buffer = [0u8; FAIL_WIRE];
        encode_fail(1, FailReason::Verify, &mut buffer).unwrap();
        buffer[9] = 99;
        assert_eq!(decode(&buffer).unwrap_err(), CodecError::Reason);
    }

    #[test]
    fn start_name_length_is_enforced() {
        let name = vec![b'n'; 300];
        let mut buffer = [0u8; 512];
        assert_eq!(
            encode_start(1, 1, 1, &name, &mut buffer),
            Err(CodecError::NameTooLong)
        );
    }

    #[test]
    fn truncated_output_buffers_are_rejected() {
        let mut tiny = [0u8; 4];
        assert_eq!(
            encode_start(1, 1, 1, b"a", &mut tiny),
            Err(CodecError::Truncated)
        );
        assert_eq!(encode_ok(1, &mut tiny), Err(CodecError::Truncated));
        assert_eq!(
            encode_end(1, 1, &[0u8; 32], &mut tiny),
            Err(CodecError::Truncated)
        );
        assert_eq!(
            encode_fail(1, FailReason::Io, &mut tiny),
            Err(CodecError::Truncated)
        );
    }

    #[test]
    fn kind_of_identifies_active_transfer() {
        let mut buffer = [0u8; 64];
        let written = encode_data(42, 3, b"x", &mut buffer).unwrap();
        assert_eq!(kind_of(&buffer[..written]), Some((42, TransferKind::Data)));
        assert_eq!(kind_of(b"not carrot-sync \xff\xff"), None);
    }
}
