//! Pure transfer decisions shared by both roles, kept I/O-free so they are
//! unit-testable without sockets or files.

use crate::codec::FailReason;

/// Where the sender or receiver loop is in the transfer (spec §3/§4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SenderPhase {
    /// `FT_START` enqueued; waiting for the first receiver acknowledgement.
    Announce,
    /// Streaming chunks into the reliable window.
    Streaming,
    /// All chunks enqueued; waiting for the window to drain
    /// (`tx_unconfirmed == 0`).
    Drain,
    /// `FT_END` enqueued; waiting for `FT_OK`.
    WaitingOk,
    /// Terminal state.
    Done(Outcome),
}

/// Terminal transfer outcome, printed verbatim in the summary line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    /// Start/ack/end/wait/idle budget expired (never claims success).
    Timeout,
    /// R1 liveness: a tracked receiver went silent mid-transfer.
    ReceiverLost,
    /// `FT_END` sent but no `FT_OK` within the end budget; the file may be
    /// intact remotely but success MUST NOT be claimed.
    Unconfirmed,
    /// Receiver refused the transfer before accepting it (exists, too big,
    /// unsupported digest).
    Refused(FailReason),
    /// Final verification failed (size, chunk count, or digest).
    VerifyFailed,
    /// The receiver reported `FT_FAIL` for another accepted-but-failed cause.
    ReceiverFailed(FailReason),
    /// Local I/O or configuration failure.
    Io(String),
}

impl Outcome {
    pub fn label(&self) -> String {
        match self {
            Outcome::Ok => "ok".to_string(),
            Outcome::Timeout => "timeout".to_string(),
            Outcome::ReceiverLost => "receiver_lost".to_string(),
            Outcome::Unconfirmed => "unconfirmed".to_string(),
            Outcome::Refused(reason) => format!("refused({reason:?})"),
            Outcome::VerifyFailed => "digest_mismatch".to_string(),
            Outcome::ReceiverFailed(reason) => format!("receiver_failed({reason:?})"),
            Outcome::Io(error) => format!("io({error})"),
        }
    }

    pub fn exit_code(&self) -> i32 {
        match self {
            Outcome::Ok => 0,
            Outcome::Timeout | Outcome::ReceiverLost | Outcome::Unconfirmed => 3,
            Outcome::Refused(_) | Outcome::VerifyFailed | Outcome::ReceiverFailed(_) => 4,
            Outcome::Io(_) => 5,
        }
    }

    pub fn is_ok(&self) -> bool {
        matches!(self, Outcome::Ok)
    }
}

/// Chunk count for a declared size: zero-length files transfer no
/// `FT_DATA`, only `FT_START` + `FT_END`.
pub fn expected_chunk_count(file_size: u64, chunk_size: u64) -> u64 {
    if file_size == 0 {
        0
    } else {
        file_size.div_ceil(chunk_size)
    }
}

/// Sanitize a wire filename to a safe basename: the transfer must never
/// write outside the receiver's `--out` directory. Path separators, leading
/// dots, and non-portable characters are collapsed to `_`.
pub fn sanitize_name(raw: &[u8]) -> String {
    let base = raw
        .iter()
        .rposition(|&byte| byte == b'/' || byte == b'\\')
        .map_or(raw, |position| &raw[position + 1..]);
    let mut out = String::with_capacity(base.len());
    for &byte in base {
        let character = byte as char;
        if character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-') {
            out.push(character);
        } else {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('.').to_string();
    if trimmed.is_empty() {
        "file".to_string()
    } else {
        trimmed
    }
}

/// Receiver admission policy for a new `FT_START` (spec §4.1).
pub fn admit(
    digest_alg: u8,
    declared_size: u64,
    part_exists: bool,
    final_exists: bool,
    overwrite: bool,
    max_size: Option<u64>,
) -> Result<(), FailReason> {
    if digest_alg != crate::codec::DIGEST_SHA256 {
        return Err(FailReason::UnsupportedDigest);
    }
    if let Some(max_size) = max_size {
        if declared_size > max_size {
            return Err(FailReason::TooBig);
        }
    }
    if (part_exists || final_exists) && !overwrite {
        return Err(FailReason::Exists);
    }
    Ok(())
}

/// `FT_END` structural checks (digest verification is separate: it needs a
/// final pass over the completed file).
pub fn verify_end_structure(
    declared_chunk_count: u64,
    expected_count: u64,
    declared_size: u64,
    received_size: u64,
) -> bool {
    declared_chunk_count == expected_count && declared_size == received_size
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_counts() {
        assert_eq!(expected_chunk_count(0, 1400), 0);
        assert_eq!(expected_chunk_count(1, 1400), 1);
        assert_eq!(expected_chunk_count(1400, 1400), 1);
        assert_eq!(expected_chunk_count(1401, 1400), 2);
        assert_eq!(expected_chunk_count(u64::MAX, 1400), u64::MAX / 1400 + 1);
    }

    #[test]
    fn sanitize_blocks_traversal_and_junk() {
        assert_eq!(sanitize_name(b"../../etc/passwd"), "passwd");
        assert_eq!(sanitize_name(b"..\\..\\windows\\system32"), "system32");
        assert_eq!(sanitize_name(b"plain.txt"), "plain.txt");
        assert_eq!(sanitize_name(b"weird name (1).bin"), "weird_name__1_.bin");
        assert_eq!(sanitize_name(b".hidden"), "hidden");
        assert_eq!(sanitize_name(b"..."), "file");
        assert_eq!(sanitize_name(b""), "file");
        assert_eq!(sanitize_name(b"a/b/c.tar.gz"), "c.tar.gz");
        assert!(!sanitize_name(b"x/../y").contains('/'));
    }

    #[test]
    fn admission_matrix() {
        // digest first: an unsupported algorithm is refused regardless.
        assert_eq!(
            admit(9, 10, false, false, true, None),
            Err(FailReason::UnsupportedDigest)
        );
        assert_eq!(
            admit(1, 100, false, false, false, Some(50)),
            Err(FailReason::TooBig)
        );
        assert_eq!(admit(1, 100, false, false, true, Some(100)), Ok(()));
        assert_eq!(
            admit(1, 100, true, false, false, None),
            Err(FailReason::Exists)
        );
        assert_eq!(
            admit(1, 100, false, true, false, None),
            Err(FailReason::Exists)
        );
        assert_eq!(admit(1, 100, true, true, true, None), Ok(()));
        assert_eq!(admit(1, 100, false, false, false, None), Ok(()));
    }

    #[test]
    fn end_structure_checks() {
        assert!(verify_end_structure(5, 5, 7000, 7000));
        assert!(!verify_end_structure(4, 5, 7000, 7000), "missing chunk");
        assert!(!verify_end_structure(5, 5, 7000, 6999), "short write");
        // zero-length file: both sides agree on zero chunks.
        assert!(verify_end_structure(0, 0, 0, 0));
        assert!(!verify_end_structure(1, 0, 0, 0));
    }

    #[test]
    fn outcome_labels_and_exit_codes() {
        assert_eq!(Outcome::Ok.label(), "ok");
        assert_eq!(Outcome::Unconfirmed.label(), "unconfirmed");
        assert_eq!(Outcome::VerifyFailed.label(), "digest_mismatch");
        assert_eq!(Outcome::Timeout.exit_code(), 3);
        assert_eq!(Outcome::Refused(FailReason::TooBig).exit_code(), 4);
        assert_eq!(Outcome::Io("disk full".into()).exit_code(), 5);
    }
}
