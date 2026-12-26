//! Linux UDP multicast transport for Carrot.
//!
//! Batch planning copies only frame metadata. Payload slices remain borrowed
//! from the caller; encoded datagrams use caller-provided byte buffers.

use carrot_core::codec::{decode_datagram_into, encode_datagram_into, encode_frame, CodecError};
use carrot_core::frame::Frame;
use carrot_core::transport::{ReceivedDatagram, SourceIdentity, Transport, TransportError};
use socket2::{Domain, Protocol, Socket, Type};
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug)]
pub enum UdpError {
    Io(io::Error),
    Codec(CodecError),
    InvalidMtu,
    EmptyBatch,
    NoMulticastInterface,
    WouldBlock,
}

impl std::fmt::Display for UdpError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl From<io::Error> for UdpError {
    fn from(value: io::Error) -> Self {
        UdpError::Io(value)
    }
}

impl From<CodecError> for UdpError {
    fn from(value: CodecError) -> Self {
        UdpError::Codec(value)
    }
}

pub fn max_udp_payload_for_mtu(mtu: usize, ipv6: bool) -> Result<usize, UdpError> {
    let ip_header = if ipv6 { 40 } else { 20 };
    let payload = mtu.checked_sub(ip_header + 8).ok_or(UdpError::InvalidMtu)?;
    if payload <= 24 + 8 {
        return Err(UdpError::InvalidMtu);
    }
    Ok(payload)
}

/// Greedily pack frames in order into MTU-sized datagrams.
/// Only frame metadata is allocated; payload slices are copied by value.
pub fn plan_batches<'a>(
    frames: &[Frame<'a>],
    max_payload: usize,
    batch_enabled: bool,
) -> Result<Vec<Vec<Frame<'a>>>, UdpError> {
    if frames.is_empty() {
        return Ok(Vec::new());
    }
    if max_payload <= 8 {
        return Err(UdpError::InvalidMtu);
    }
    let mut batches = Vec::new();
    if !batch_enabled {
        for frame in frames {
            if frame.wire_len() > max_payload {
                return Err(UdpError::Codec(CodecError::MtuExceeded));
            }
            batches.push(vec![*frame]);
        }
        return Ok(batches);
    }

    let mut current = Vec::new();
    let mut current_bytes = 8usize;
    for frame in frames {
        let entry_bytes = 2 + frame.wire_len();
        if entry_bytes + 8 > max_payload {
            return Err(UdpError::Codec(CodecError::MtuExceeded));
        }
        if current_bytes + entry_bytes <= max_payload {
            current.push(*frame);
            current_bytes += entry_bytes;
        } else {
            if !current.is_empty() {
                batches.push(current);
            }
            current = vec![*frame];
            current_bytes = 8 + entry_bytes;
        }
    }
    if !current.is_empty() {
        batches.push(current);
    }
    Ok(batches)
}

pub struct Received<'frames, 'payload> {
    pub frames: &'frames [Frame<'payload>],
    pub source: SocketAddr,
    pub wire_len: usize,
    pub rx_ns: u64,
}

fn unix_time_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

fn default_multicast_interface(group: Ipv4Addr, port: u16) -> Result<Ipv4Addr, UdpError> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?;
    socket.connect((group, port))?;
    match socket.local_addr()?.ip() {
        std::net::IpAddr::V4(interface) if interface != Ipv4Addr::UNSPECIFIED => Ok(interface),
        _ => Err(UdpError::NoMulticastInterface),
    }
}

pub struct UdpTransport {
    socket: UdpSocket,
    group: Ipv4Addr,
    port: u16,
    max_payload: usize,
    batch_enabled: bool,
    interface: Ipv4Addr,
}

impl UdpTransport {
    pub fn bind(
        group: Ipv4Addr,
        port: u16,
        max_payload: usize,
        batch_enabled: bool,
    ) -> Result<Self, UdpError> {
        Self::bind_with_interface(group, port, max_payload, batch_enabled, None)
    }

    pub fn bind_with_interface(
        group: Ipv4Addr,
        port: u16,
        max_payload: usize,
        batch_enabled: bool,
        interface: Option<Ipv4Addr>,
    ) -> Result<Self, UdpError> {
        if max_payload <= 8 {
            return Err(UdpError::InvalidMtu);
        }
        let interface = match interface {
            Some(interface) => interface,
            None => default_multicast_interface(group, port)?,
        };
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_reuse_address(true)?;
        // Multicast benchmarks can be bursty. Request a large kernel buffer;
        // the OS may cap this to its configured rmem_max/wmem_max.
        socket.set_recv_buffer_size(4 * 1024 * 1024)?;
        socket.set_send_buffer_size(4 * 1024 * 1024)?;
        socket.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port).into())?;
        socket.set_multicast_if_v4(&interface)?;
        let socket: UdpSocket = socket.into();
        let port = if port == 0 {
            socket.local_addr()?.port()
        } else {
            port
        };
        socket.join_multicast_v4(&group, &interface)?;
        socket.set_multicast_loop_v4(false)?;
        socket.set_multicast_ttl_v4(1)?;
        socket.set_read_timeout(Some(Duration::from_millis(100)))?;
        Ok(Self {
            socket,
            group,
            port,
            max_payload,
            batch_enabled,
            interface,
        })
    }

    pub fn interface(&self) -> Ipv4Addr {
        self.interface
    }

    pub fn set_multicast_loop(&self, enabled: bool) -> Result<(), UdpError> {
        self.socket
            .set_multicast_loop_v4(enabled)
            .map_err(UdpError::Io)
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<(), UdpError> {
        self.socket.set_read_timeout(timeout).map_err(UdpError::Io)
    }

    pub fn set_nonblocking(&self, nonblocking: bool) -> Result<(), UdpError> {
        self.socket
            .set_nonblocking(nonblocking)
            .map_err(UdpError::Io)
    }

    pub fn send_datagram(&self, bytes: &[u8]) -> Result<(), UdpError> {
        self.socket.send_to(bytes, (self.group, self.port))?;
        Ok(())
    }

    pub fn receive_datagram<'a>(
        &self,
        wire: &'a mut [u8],
    ) -> Result<Option<ReceivedDatagram<'a>>, UdpError> {
        let (length, _source) = match self.socket.recv_from(wire) {
            Ok(received) => received,
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::TimedOut =>
            {
                return Ok(None);
            }
            Err(error) => return Err(UdpError::Io(error)),
        };
        Ok(Some(ReceivedDatagram {
            bytes: &wire[..length],
            rx_ns: unix_time_ns(),
            source: SourceIdentity {
                participant_id: None,
                loopback: false,
            },
        }))
    }

    pub fn group(&self) -> Ipv4Addr {
        self.group
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn max_payload(&self) -> usize {
        self.max_payload
    }

    pub fn batch_enabled(&self) -> bool {
        self.batch_enabled
    }

    pub fn send_frames<'a>(&self, frames: &[Frame<'a>], out: &mut [u8]) -> Result<usize, UdpError> {
        let batches = plan_batches(frames, self.max_payload, self.batch_enabled)?;
        let mut packets = 0;
        for batch in batches {
            let written = encode_datagram_into(&batch, self.batch_enabled, self.max_payload, out)?;
            match self
                .socket
                .send_to(&out[..written], (self.group, self.port))
            {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    return Err(UdpError::WouldBlock);
                }
                Err(error) => return Err(UdpError::Io(error)),
            }
            packets += 1;
        }
        Ok(packets)
    }

    pub fn send_frame_to(
        &self,
        frame: &Frame,
        destination: SocketAddr,
        out: &mut [u8],
    ) -> Result<usize, UdpError> {
        let written = encode_frame(frame)?.write_to(out)?;
        Ok(self.socket.send_to(&out[..written], destination)?)
    }

    pub fn recv_frames<'bytes, 'out>(
        &self,
        frames_out: &'out mut [Frame<'bytes>],
        wire_out: &'bytes mut [u8],
    ) -> Result<Option<Received<'out, 'bytes>>, UdpError> {
        let (length, source) = match self.socket.recv_from(wire_out) {
            Ok(received) => received,
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::TimedOut =>
            {
                return Ok(None);
            }
            Err(error) => return Err(UdpError::Io(error)),
        };
        let rx_ns = unix_time_ns();
        let decoded = decode_datagram_into(
            &wire_out[..length],
            self.batch_enabled,
            self.max_payload,
            frames_out,
        )?;
        Ok(Some(Received {
            frames: decoded.frames,
            source,
            wire_len: length,
            rx_ns,
        }))
    }
}

impl Transport for UdpTransport {
    fn max_payload(&self) -> usize {
        self.max_payload
    }

    fn send_datagram(&mut self, bytes: &[u8]) -> Result<(), TransportError> {
        UdpTransport::send_datagram(self, bytes).map_err(|_| TransportError::Io)
    }

    fn receive_datagram<'a>(
        &mut self,
        wire: &'a mut [u8],
    ) -> Result<Option<ReceivedDatagram<'a>>, TransportError> {
        UdpTransport::receive_datagram(self, wire).map_err(|_| TransportError::Io)
    }

    fn set_read_timeout(&mut self, timeout: Option<Duration>) -> Result<(), TransportError> {
        UdpTransport::set_read_timeout(self, timeout).map_err(|_| TransportError::Io)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use carrot_core::crc::crc16_ccitt_false;
    use carrot_core::frame::DataFrame;

    fn frame(sequence: u16, payload: &[u8]) -> Frame<'_> {
        Frame::Data(DataFrame {
            sender: 1,
            sequence,
            chunk: 0,
            more: false,
            retry: false,
            retry_ordinal: 0,
            rollover: false,
            time_misalign: false,
            payload,
            crc: crc16_ccitt_false(payload),
            origin_ns: 0,
        })
    }

    #[test]
    fn mtu_headers_are_derived() {
        assert_eq!(max_udp_payload_for_mtu(1500, false).unwrap(), 1472);
        assert_eq!(max_udp_payload_for_mtu(1500, true).unwrap(), 1452);
        assert!(max_udp_payload_for_mtu(20, false).is_err());
    }

    #[test]
    fn batches_are_greedy_ordered_and_mtu_bounded() {
        let frames = [frame(0, b"a"), frame(1, b"b"), frame(2, b"c")];
        let batches = plan_batches(&frames, 60, true).unwrap();
        assert_eq!(batches.len(), 3);
        for (index, batch) in batches.iter().enumerate() {
            assert_eq!(batch.len(), 1);
            let sequence = match batch[0] {
                Frame::Data(data) => data.sequence,
                _ => 0,
            };
            assert_eq!(sequence, index as u16);
            let size = 8 + batch
                .iter()
                .map(|frame| 2 + frame.wire_len())
                .sum::<usize>();
            assert!(size <= 60);
        }

        let batches = plan_batches(&frames, 80, true).unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].len(), 2);
        assert_eq!(batches[1].len(), 1);
        assert_eq!(plan_batches(&frames, 128, true).unwrap().len(), 1);
        assert!(plan_batches(&frames, 20, true).is_err());
        assert_eq!(plan_batches(&frames, 60, false).unwrap().len(), 3);
    }
}
