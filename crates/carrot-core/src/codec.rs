use crate::frame::{AckFrame, DataFrame, DiscoveryFrame, Frame, FrameKind};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodecError {
    BufferTooSmall { required: usize, actual: usize },
    InvalidParticipantId,
    InvalidFrameType,
    InvalidLength,
    InvalidFlags,
    ChecksumMismatch,
    InvalidBatch,
    TooManyFrames,
    MtuExceeded,
}

#[derive(Clone, Copy, Debug)]
pub struct EncodedFrame<'a> {
    header: [u8; 24],
    header_len: usize,
    payload: &'a [u8],
}

impl<'a> EncodedFrame<'a> {
    pub fn len(&self) -> usize {
        self.header_len + self.payload.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn as_parts(&self) -> (&[u8], &[u8]) {
        (&self.header[..self.header_len], self.payload)
    }

    pub fn write_to(&self, out: &mut [u8]) -> Result<usize, CodecError> {
        let required = self.len();
        if out.len() < required {
            return Err(CodecError::BufferTooSmall {
                required,
                actual: out.len(),
            });
        }
        out[..self.header_len].copy_from_slice(&self.header[..self.header_len]);
        out[self.header_len..required].copy_from_slice(self.payload);
        Ok(required)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct DecodedDatagram<'frames, 'payload> {
    pub frames: &'frames [Frame<'payload>],
    pub batched: bool,
    pub mtu: usize,
    /// R8.2: entries discarded as semantic core-frame failures while the
    /// envelope stayed valid. The transport reports one core error event each.
    pub semantic_errors: usize,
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

fn first_word(kind: FrameKind, participant: u16) -> Result<u16, CodecError> {
    if participant >= 16384 {
        return Err(CodecError::InvalidParticipantId);
    }
    Ok(((kind as u16) << 14) | participant)
}

pub fn encode_frame<'a>(frame: &Frame<'a>) -> Result<EncodedFrame<'a>, CodecError> {
    let mut encoded = EncodedFrame {
        header: [0u8; 24],
        header_len: 0,
        payload: &[],
    };

    match frame {
        Frame::Data(frame) => {
            encoded.header_len = 24;
            encoded.payload = frame.payload;
            put_u16(
                &mut encoded.header,
                0,
                first_word(FrameKind::Data, frame.sender)?,
            );
            put_u16(&mut encoded.header, 2, frame.sequence);
            let mut flags = 0u8;
            if frame.retry {
                flags |= 1 << 0;
            }
            if frame.time_misalign {
                flags |= 1 << 1;
            }
            if frame.rollover {
                flags |= 1 << 2;
            }
            if frame.more {
                flags |= 1 << 3;
            }
            if frame.request_ack {
                flags |= 1 << 4;
            }
            encoded.header[4] = flags;
            encoded.header[5] = frame.retry_ordinal;
            put_u16(&mut encoded.header, 6, frame.crc);
            put_u64(&mut encoded.header, 8, frame.origin_ns);
            put_u32(&mut encoded.header, 16, frame.payload.len() as u32);
            put_u32(&mut encoded.header, 20, frame.chunk);
        }
        Frame::Ack(frame) => {
            let mut header_len = 8usize;
            if frame.has_timestamp {
                header_len += 8;
            }
            if frame.flow_control {
                header_len += 4;
            }
            encoded.header_len = header_len;
            put_u16(
                &mut encoded.header,
                0,
                first_word(FrameKind::Ack, frame.receiver)?,
            );
            if frame.origin >= 16384 {
                return Err(CodecError::InvalidParticipantId);
            }
            put_u16(&mut encoded.header, 2, frame.origin);
            put_u16(&mut encoded.header, 4, frame.sequence);
            let mut flags = 0u8;
            if frame.ok {
                flags |= 1 << 0;
            }
            if frame.late {
                flags |= 1 << 1;
            }
            if frame.skipped {
                flags |= 1 << 2;
            }
            if frame.time_misalign {
                flags |= 1 << 3;
            }
            if frame.has_timestamp {
                flags |= 1 << 4;
            }
            if frame.cumulative {
                flags |= 1 << 5;
            }
            if frame.flow_control {
                flags |= 1 << 6;
            }
            encoded.header[6] = flags;
            encoded.header[7] = frame.missed;
            let mut offset = 8usize;
            if frame.has_timestamp {
                put_u64(&mut encoded.header, offset, frame.rx_ns);
                offset += 8;
            }
            if frame.flow_control {
                // Fixed option order: flow-control block follows the timestamp.
                put_u16(&mut encoded.header, offset, frame.free_slots);
                put_u16(&mut encoded.header, offset + 2, frame.free_bytes);
            }
        }
        Frame::Discovery(frame) => {
            encoded.header_len = 12;
            encoded.payload = &[];
            put_u16(
                &mut encoded.header,
                0,
                first_word(FrameKind::Discovery, frame.sender)?,
            );
            let mut flags = 0u8;
            if frame.established {
                flags |= 1 << 0;
            }
            if frame.conflict {
                flags |= 1 << 1;
            }
            if frame.announce_request {
                flags |= 1 << 2;
            }
            if frame.id_request {
                flags |= 1 << 3;
            }
            encoded.header[2] = flags;
            encoded.header[3] = frame.retry_ordinal;
            put_u64(&mut encoded.header, 4, frame.origin_ns);
        }
    }
    Ok(encoded)
}

pub fn encode_datagram_into(
    frames: &[Frame],
    batched: bool,
    mtu: usize,
    out: &mut [u8],
) -> Result<usize, CodecError> {
    if !batched {
        if frames.len() != 1 {
            return Err(CodecError::InvalidBatch);
        }
        let frame = &frames[0];
        if frame.wire_len() > mtu {
            return Err(CodecError::MtuExceeded);
        }
        return encode_frame(frame)?.write_to(out);
    }

    if frames.is_empty() {
        return Err(CodecError::InvalidBatch);
    }
    let mut total = 8usize;
    for frame in frames {
        if frame.wire_len() > u16::MAX as usize {
            return Err(CodecError::InvalidLength);
        }
        total = total
            .checked_add(2 + frame.wire_len())
            .ok_or(CodecError::InvalidLength)?;
    }
    if total > mtu {
        return Err(CodecError::MtuExceeded);
    }
    if out.len() < total {
        return Err(CodecError::BufferTooSmall {
            required: total,
            actual: out.len(),
        });
    }

    put_u16(out, 0, 0x4352);
    out[2] = 1;
    out[3] = 0;
    put_u32(out, 4, frames.len() as u32);
    let mut offset = 8usize;
    for frame in frames {
        let encoded = encode_frame(frame)?;
        put_u16(out, offset, encoded.len() as u16);
        let written = encoded.write_to(&mut out[offset + 2..])?;
        offset += 2 + written;
    }
    debug_assert_eq!(offset, total);
    Ok(offset)
}

pub fn decode_frame(bytes: &[u8]) -> Result<(Frame<'_>, usize), CodecError> {
    if bytes.len() < 2 {
        return Err(CodecError::InvalidLength);
    }
    let first = read_u16(bytes, 0);
    let kind_value = first >> 14;
    let participant = first & 0x3FFF;
    let frame = match kind_value {
        0 => Frame::Data(DataFrame {
            sender: participant,
            ..DataFrame::default()
        }),
        1 => Frame::Ack(AckFrame {
            receiver: participant,
            ..AckFrame::default()
        }),
        2 => Frame::Discovery(DiscoveryFrame {
            sender: participant,
            ..DiscoveryFrame::default()
        }),
        _ => return Err(CodecError::InvalidFrameType),
    };

    match frame {
        Frame::Data(mut data) => {
            if bytes.len() < 24 {
                return Err(CodecError::InvalidLength);
            }
            let flags = bytes[4];
            if flags & 0xE0 != 0 {
                return Err(CodecError::InvalidFlags);
            }
            let chunk_size = read_u32(bytes, 16) as usize;
            let expected = 24usize
                .checked_add(chunk_size)
                .ok_or(CodecError::InvalidLength)?;
            if bytes.len() != expected {
                return Err(CodecError::InvalidLength);
            }
            data.sequence = read_u16(bytes, 2);
            data.retry = flags & (1 << 0) != 0;
            data.time_misalign = flags & (1 << 1) != 0;
            data.rollover = flags & (1 << 2) != 0;
            data.more = flags & (1 << 3) != 0;
            data.request_ack = flags & (1 << 4) != 0;
            data.retry_ordinal = bytes[5];
            data.crc = read_u16(bytes, 6);
            data.origin_ns = read_u64(bytes, 8);
            data.chunk = read_u32(bytes, 20);
            data.payload = &bytes[24..];
            // Payload CRC is verified by the core (core 3.3/7.4): a mismatch is
            // a per-frame semantic failure, never a wire parse failure, so one
            // corrupt frame cannot hide the others in a batch envelope.
            Ok((Frame::Data(data), bytes.len()))
        }
        Frame::Ack(mut ack) => {
            if bytes.len() < 8 || bytes.len() > 20 {
                return Err(CodecError::InvalidLength);
            }
            let origin = read_u16(bytes, 2);
            let flags = bytes[6];
            if origin >= 16384 || flags & 0x80 != 0 {
                return Err(CodecError::InvalidFlags);
            }
            ack.origin = origin;
            ack.sequence = read_u16(bytes, 4);
            ack.ok = flags & (1 << 0) != 0;
            ack.late = flags & (1 << 1) != 0;
            ack.skipped = flags & (1 << 2) != 0;
            ack.time_misalign = flags & (1 << 3) != 0;
            ack.has_timestamp = flags & (1 << 4) != 0;
            ack.cumulative = flags & (1 << 5) != 0;
            ack.flow_control = flags & (1 << 6) != 0;
            ack.missed = bytes[7];
            // Length MUST equal 8 + 8*RX_TIMESTAMP_PRESENT + 4*FLOW_CONTROL_PRESENT.
            let mut expected = 8usize;
            if ack.has_timestamp {
                expected += 8;
            }
            if ack.flow_control {
                expected += 4;
            }
            if bytes.len() != expected {
                return Err(CodecError::InvalidLength);
            }
            let mut offset = 8usize;
            if ack.has_timestamp {
                ack.rx_ns = read_u64(bytes, offset);
                offset += 8;
            }
            if ack.flow_control {
                ack.free_slots = read_u16(bytes, offset);
                ack.free_bytes = read_u16(bytes, offset + 2);
            }
            if ack.skipped && (ack.cumulative || ack.ok) {
                return Err(CodecError::InvalidFlags);
            }
            Ok((Frame::Ack(ack), bytes.len()))
        }
        Frame::Discovery(mut discovery) => {
            if bytes.len() != 12 {
                return Err(CodecError::InvalidLength);
            }
            let flags = bytes[2];
            if flags & 0xF0 != 0 {
                return Err(CodecError::InvalidFlags);
            }
            discovery.established = flags & (1 << 0) != 0;
            discovery.conflict = flags & (1 << 1) != 0;
            discovery.announce_request = flags & (1 << 2) != 0;
            discovery.id_request = flags & (1 << 3) != 0;
            // R7: TIME_ANNOUNCE removed; bit 4 is reserved (see 0xF0 rejection above).
            discovery.retry_ordinal = bytes[3];
            discovery.origin_ns = read_u64(bytes, 4);
            Ok((Frame::Discovery(discovery), bytes.len()))
        }
    }
}

pub fn decode_datagram_into<'bytes, 'out>(
    bytes: &'bytes [u8],
    batched: bool,
    mtu: usize,
    frames_out: &'out mut [Frame<'bytes>],
) -> Result<DecodedDatagram<'out, 'bytes>, CodecError> {
    if !batched {
        let (frame, consumed) = decode_frame(bytes)?;
        if consumed != bytes.len() || frame.wire_len() > mtu {
            return Err(CodecError::MtuExceeded);
        }
        if frames_out.is_empty() {
            return Err(CodecError::TooManyFrames);
        }
        frames_out[0] = frame;
        return Ok(DecodedDatagram {
            frames: &frames_out[..1],
            batched: false,
            mtu,
            semantic_errors: 0,
        });
    }

    if bytes.len() < 8 {
        return Err(CodecError::InvalidBatch);
    }
    if read_u16(bytes, 0) != 0x4352 || bytes[2] != 1 || bytes[3] != 0 {
        return Err(CodecError::InvalidBatch);
    }
    let count = read_u32(bytes, 4) as usize;
    if count == 0 {
        return Err(CodecError::InvalidBatch);
    }
    if count > frames_out.len() {
        return Err(CodecError::TooManyFrames);
    }

    let mut offset = 8usize;
    let mut index = 0usize;
    let mut entry = 0usize;
    let mut semantic_errors = 0usize;
    while entry < count {
        entry += 1;
        if offset + 2 > bytes.len() {
            return Err(CodecError::InvalidBatch);
        }
        let frame_len = read_u16(bytes, offset) as usize;
        offset += 2;
        if frame_len == 0 || offset + frame_len > bytes.len() {
            return Err(CodecError::InvalidBatch);
        }
        // R8.2 per-entry isolation: a structural envelope failure rejects the
        // datagram, while a semantic entry failure discards only that entry.
        // `frame_length` stays authoritative for skipping to the next entry.
        match decode_frame(&bytes[offset..offset + frame_len]) {
            Ok((frame, consumed)) => {
                if consumed != frame_len {
                    return Err(CodecError::InvalidBatch);
                }
                frames_out[index] = frame;
                index += 1;
            }
            Err(CodecError::ChecksumMismatch) => unreachable!("checked by core"),
            Err(_) => semantic_errors += 1,
        }
        offset += frame_len;
    }
    if offset != bytes.len() {
        return Err(CodecError::InvalidBatch);
    }

    let frames = &frames_out[..index];
    let _ = count;
    if index == 0 {
        return Err(CodecError::InvalidBatch);
    }
    if bytes.len() > mtu {
        return Err(CodecError::MtuExceeded);
    }
    Ok(DecodedDatagram {
        frames,
        batched: true,
        mtu,
        semantic_errors,
    })
}

#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use crate::crc::crc16_ccitt_false;
    use crate::frame::{AckFrame, DataFrame, DiscoveryFrame};

    fn data<'a>(sequence: u16, payload: &'a [u8]) -> Frame<'a> {
        Frame::Data(DataFrame {
            sender: 1,
            sequence,
            chunk: 0,
            more: false,
            retry: false,
            retry_ordinal: 0,
            rollover: false,
            time_misalign: false,
            request_ack: false,
            payload,
            crc: crc16_ccitt_false(payload),
            origin_ns: 1234,
        })
    }

    fn ack() -> Frame<'static> {
        Frame::Ack(AckFrame {
            receiver: 2,
            origin: 1,
            sequence: 7,
            ok: true,
            late: false,
            skipped: false,
            cumulative: false,
            time_misalign: false,
            has_timestamp: true,
            missed: 0,
            rx_ns: 5678,
            flow_control: false,
            free_slots: 0,
            free_bytes: 0,
        })
    }

    fn discovery() -> Frame<'static> {
        Frame::Discovery(DiscoveryFrame {
            sender: 1,
            established: true,
            conflict: false,
            announce_request: false,
            id_request: false,
            retry_ordinal: 3,
            origin_ns: 1234,
        })
    }

    #[test]
    fn data_round_trip_and_unaligned_input() {
        let frame = data(7, b"123456789");
        let encoded = encode_frame(&frame).unwrap();
        assert_eq!(encoded.len(), 33);
        let mut bytes = [0u8; 64];
        let written = encoded.write_to(&mut bytes).unwrap();
        assert_eq!(written, 33);
        let mut unaligned = [0u8; 64];
        unaligned[1..written + 1].copy_from_slice(&bytes[..written]);
        let (decoded, consumed) = decode_frame(&unaligned[1..written + 1]).unwrap();
        assert_eq!(consumed, 33);
        match decoded {
            Frame::Data(decoded) => {
                assert_eq!(decoded.sender, 1);
                assert_eq!(decoded.sequence, 7);
                assert_eq!(decoded.payload, b"123456789");
                assert_eq!(decoded.origin_ns, 1234);
            }
            _ => panic!("wrong frame kind"),
        }
    }

    #[test]
    fn corrupted_payload_passes_with_bad_crc_to_the_core() {
        let frame = data(0, b"abc");
        let encoded = encode_frame(&frame).unwrap();
        let mut bytes = [0u8; 32];
        let written = encoded.write_to(&mut bytes).unwrap();
        bytes[24] += 1;
        let (decoded, _) = decode_frame(&bytes[..written]).unwrap();
        match decoded {
            Frame::Data(data) => assert_ne!(data.crc, crc16_ccitt_false(data.payload)),
            _ => panic!("wrong frame kind"),
        }
    }

    #[test]
    fn batch_isolates_semantic_failures() {
        let frames = [data(7, b"123456789"), data(8, b"abcdefg")];
        let mut bytes = [0u8; 256];
        let written = encode_datagram_into(&frames, true, 256, &mut bytes).unwrap();
        // Set reserved flag bits on the second entry only (semantic frame-rule
        // failure; CRC failures pass through to the core instead).
        // Layout: header 8 + len1 2 + frame1 (24 + 9) + len2 2 + frame2;
        // the data flags byte sits at frame offset 4.
        let second_entry_flags = 8 + 2 + (24 + 9) + 2 + 4;
        bytes[second_entry_flags] = 0x20;
        let mut decoded_frames = [Frame::default(), Frame::default()];
        let decoded = decode_datagram_into(&bytes[..written], true, 256, &mut decoded_frames)
            .expect("batch decode");
        assert_eq!(decoded.semantic_errors, 1);
        assert_eq!(decoded.frames.len(), 1);
        assert_eq!(decoded.frames[0], frames[0]);
    }

    #[test]
    fn ack_and_discovery_round_trip() {
        for frame in [ack(), discovery()] {
            let encoded = encode_frame(&frame).unwrap();
            let mut bytes = [0u8; 32];
            let written = encoded.write_to(&mut bytes).unwrap();
            let (decoded, _) = decode_frame(&bytes[..written]).unwrap();
            assert_eq!(decoded, frame);
        }
        let mut no_timestamp = ack();
        if let Frame::Ack(ref mut value) = no_timestamp {
            value.has_timestamp = false;
            value.rx_ns = 0;
        }
        let encoded = encode_frame(&no_timestamp).unwrap();
        assert_eq!(encoded.len(), 8);
        let mut bytes = [0u8; 16];
        let written = encoded.write_to(&mut bytes).unwrap();
        let (decoded, _) = decode_frame(&bytes[..written]).unwrap();
        assert_eq!(decoded, no_timestamp);
    }

    #[test]
    fn batch_round_trip_and_malformed_inputs() {
        let frames = [data(7, b"123456789"), ack()];
        let mut bytes = [0u8; 256];
        let written = encode_datagram_into(&frames, true, 256, &mut bytes).unwrap();
        let mut decoded_frames = [Frame::default(), Frame::default()];
        {
            let decoded =
                decode_datagram_into(&bytes[..written], true, 256, &mut decoded_frames).unwrap();
            assert_eq!(decoded.frames.len(), 2);
            assert_eq!(decoded.frames[0], frames[0]);
            assert_eq!(decoded.frames[1], frames[1]);
        }

        let mut trailing = [0u8; 256];
        trailing[..written].copy_from_slice(&bytes[..written]);
        trailing[written] = 0;
        assert!(
            decode_datagram_into(&trailing[..=written], true, 256, &mut decoded_frames).is_err()
        );

        let mut bad_magic = [0u8; 256];
        bad_magic[..written].copy_from_slice(&bytes[..written]);
        bad_magic[0] ^= 1;
        assert!(
            decode_datagram_into(&bad_magic[..written], true, 256, &mut decoded_frames).is_err()
        );
        assert!(decode_datagram_into(&bytes[..written], true, 1, &mut decoded_frames).is_err());
    }

    #[test]
    fn reserved_flags_and_invalid_lengths_are_rejected() {
        let frame = data(0, b"abc");
        let encoded = encode_frame(&frame).unwrap();
        let mut bytes = [0u8; 32];
        let written = encoded.write_to(&mut bytes).unwrap();
        bytes[4] = 32;
        assert_eq!(
            decode_frame(&bytes[..written]),
            Err(CodecError::InvalidFlags)
        );
        assert!(decode_frame(&bytes[..10]).is_err());
    }
}
