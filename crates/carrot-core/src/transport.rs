use core::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceIdentity {
    pub participant_id: Option<u16>,
    pub loopback: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct ReceivedDatagram<'a> {
    pub bytes: &'a [u8],
    pub rx_ns: u64,
    pub source: SourceIdentity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportError {
    Io,
    Codec,
    Unsupported,
    NoInterface,
}

/// Transport-independent datagram interface used by the benchmark application.
pub trait Transport {
    fn max_payload(&self) -> usize;
    fn send_datagram(&mut self, bytes: &[u8]) -> Result<(), TransportError>;
    fn receive_datagram<'a>(
        &mut self,
        wire: &'a mut [u8],
    ) -> Result<Option<ReceivedDatagram<'a>>, TransportError>;
    fn set_read_timeout(&mut self, timeout: Option<Duration>) -> Result<(), TransportError>;
}
