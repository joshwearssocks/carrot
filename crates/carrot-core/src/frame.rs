#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameKind {
    Data,
    Ack,
    Discovery,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct DataFrame<'a> {
    pub sender: u16,
    pub sequence: u16,
    pub chunk: u32,
    pub more: bool,
    pub retry: bool,
    pub retry_ordinal: u8,
    pub rollover: bool,
    pub time_misalign: bool,
    /// Request an immediate acknowledgement for this frame even in hybrid
    /// observability, where ACKs are otherwise periodic. Intended for
    /// small control-bearing data (session start, terminal messages) whose
    /// release must not wait for the ACK interval.
    pub request_ack: bool,
    pub payload: &'a [u8],
    pub crc: u16,
    pub origin_ns: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct AckFrame {
    pub receiver: u16,
    pub origin: u16,
    pub sequence: u16,
    pub ok: bool,
    pub late: bool,
    pub skipped: bool,
    pub cumulative: bool,
    pub time_misalign: bool,
    pub has_timestamp: bool,
    pub missed: u8,
    pub rx_ns: u64,
    /// FLOW_CONTROL_PRESENT (spec 6.1/6.4): optional headroom block appended
    /// after the receive timestamp; free bytes in 256-byte units, saturating.
    pub flow_control: bool,
    pub free_slots: u16,
    pub free_bytes: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct DiscoveryFrame {
    pub sender: u16,
    pub established: bool,
    pub conflict: bool,
    pub announce_request: bool,
    pub id_request: bool,
    pub retry_ordinal: u8,
    pub origin_ns: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Frame<'a> {
    Data(DataFrame<'a>),
    Ack(AckFrame),
    Discovery(DiscoveryFrame),
}

impl Default for Frame<'_> {
    fn default() -> Self {
        Frame::Ack(AckFrame::default())
    }
}

impl<'a> Frame<'a> {
    pub fn kind(&self) -> FrameKind {
        match self {
            Frame::Data(_) => FrameKind::Data,
            Frame::Ack(_) => FrameKind::Ack,
            Frame::Discovery(_) => FrameKind::Discovery,
        }
    }

    pub fn wire_len(&self) -> usize {
        match self {
            Frame::Data(frame) => 24 + frame.payload.len(),
            Frame::Ack(frame) => {
                let mut len = 8usize;
                if frame.has_timestamp {
                    len += 8;
                }
                if frame.flow_control {
                    len += 4;
                }
                len
            }
            Frame::Discovery(_) => 12,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Message<'a> {
    pub sender: u16,
    pub receiver: u16,
    pub first_sequence: u16,
    pub last_sequence: u16,
    pub payload: &'a [u8],
    pub origin_ns: u64,
    pub rx_ns: u64,
    pub complete: bool,
}
