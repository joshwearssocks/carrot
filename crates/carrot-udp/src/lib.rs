//! Linux UDP multicast transport for Carrot.
//!
//! Batch planning copies only frame metadata. Payload slices remain borrowed
//! from the caller; encoded datagrams use caller-provided byte buffers.

use carrot_core::codec::{decode_datagram_into, encode_datagram_into, encode_frame, CodecError};
use carrot_core::frame::Frame;
use carrot_core::transport::{ReceivedDatagram, SourceIdentity, Transport, TransportError};
use socket2::{Domain, Protocol, Socket, Type};
use std::collections::BTreeMap;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug)]
pub enum UdpError {
    Io(io::Error),
    Codec(CodecError),
    InvalidMtu,
    EmptyBatch,
    NoMulticastInterface,
    WouldBlock,
    /// A datagram failed decoding and its leading bytes show the batch
    /// envelope magic where the configured `BATCH_MODE` expected a plain
    /// Carrot frame (or vice versa). Spec-permitted named diagnostic only;
    /// interpretation is never changed by this inspection.
    BatchModeMismatch,
}

impl std::fmt::Display for UdpError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{self:?}")
    }
}

/// Classify a datagram decode failure: if the leading bytes carry the batch
/// magic (`CR`) while the receiver is configured unbatched, or a valid
/// Carrot frame kind appears while it is configured batched, name the
/// `BATCH_MODE` mismatch. The batch magic does not provide auto-detection.
pub fn classify_decode_error(error: &CodecError, bytes: &[u8], batched: bool) -> UdpError {
    let starts_with_batch_magic =
        bytes.len() >= 2 && bytes[0] == b'C' && bytes[1] == b'R';
    let looks_like_carrot_frame =
        bytes.first().is_some_and(|byte| (0..=2).contains(&(byte & 0x03)));
    if batched && !starts_with_batch_magic && looks_like_carrot_frame {
        return UdpError::BatchModeMismatch;
    }
    if !batched && starts_with_batch_magic {
        return UdpError::BatchModeMismatch;
    }
    UdpError::Codec(*error)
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
    /// R8.2: batch entries discarded as semantic core-frame failures while the
    /// envelope stayed valid. The application reports one core error event
    /// each; the remaining entries of the datagram are intact.
    pub semantic_errors: usize,
    /// The datagram arrived from this host's own interface address.
    pub loopback: bool,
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

#[derive(Clone, Copy, Debug)]
pub struct SocketBufferStatus {
    /// Buffer size requested after bind.
    pub requested: usize,
    /// Buffer size the kernel actually applied (SO_RCVBUF/SO_SNDBUF value).
    pub effective: usize,
}

pub struct UdpTransport {
    socket: UdpSocket,
    recv_buffer: SocketBufferStatus,
    send_buffer: SocketBufferStatus,
    group: Ipv4Addr,
    port: u16,
    max_payload: usize,
    batch_enabled: bool,
    interface: Ipv4Addr,
    feedback_unicast: AtomicBool,
    participant_hint: AtomicU16,
    /// Passive unicast feedback address map: the address a data frame was
    /// observed arriving from is the feedback destination for that sender.
    feedback_map: Mutex<BTreeMap<u16, SocketAddr>>,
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
        Self::bind_with_buffer(
            group,
            port,
            max_payload,
            batch_enabled,
            interface,
            4 * 1024 * 1024,
        )
    }

    /// `socket_buffer` is requested after `bind()`; the kernel cap
    /// (`rmem_max`/`wmem_max`) may lower it, which `effective_*_buffer_size`
    /// reports. Undersized receive buffers are a primary packet-rate loss
    /// source, so callers should surface requested-versus-effective sizes.
    pub fn bind_with_buffer(
        group: Ipv4Addr,
        port: u16,
        max_payload: usize,
        batch_enabled: bool,
        interface: Option<Ipv4Addr>,
        socket_buffer: usize,
    ) -> Result<Self, UdpError> {
        if max_payload <= 8 {
            return Err(UdpError::InvalidMtu);
        }
        if socket_buffer < 8 {
            return Err(UdpError::InvalidMtu);
        }
        let interface = match interface {
            Some(interface) => interface,
            None => default_multicast_interface(group, port)?,
        };
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_reuse_address(true)?;
        socket.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port).into())?;
        // Multicast benchmarks can be bursty. Request the kernel buffer after
        // bind so the request is applied to the attached socket; the OS may
        // cap it to its configured rmem_max/wmem_max.
        socket.set_recv_buffer_size(socket_buffer)?;
        socket.set_send_buffer_size(socket_buffer)?;
        socket.set_multicast_if_v4(&interface)?;
        let recv_buffer = SocketBufferStatus {
            requested: socket_buffer,
            effective: socket.recv_buffer_size()?,
        };
        let send_buffer = SocketBufferStatus {
            requested: socket_buffer,
            effective: socket.send_buffer_size()?,
        };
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
            recv_buffer,
            send_buffer,
            group,
            port,
            max_payload,
            batch_enabled,
            interface,
            feedback_unicast: AtomicBool::new(false),
            participant_hint: AtomicU16::new(u16::MAX),
            feedback_map: Mutex::new(BTreeMap::new()),
        })
    }

    pub fn interface(&self) -> Ipv4Addr {
        self.interface
    }

    /// Requested-versus-applied socket buffers for startup diagnostics.
    pub fn socket_buffers(&self) -> (SocketBufferStatus, SocketBufferStatus) {
        (self.recv_buffer, self.send_buffer)
    }

    /// Announce this node's participant ID so its own looped-back frames do
    /// not pollute the passive feedback address map.
    pub fn set_local_participant(&self, participant: u16) {
        self.participant_hint.store(participant, Ordering::Relaxed);
    }

    fn is_loopback(&self, address: std::net::IpAddr) -> bool {
        match address {
            std::net::IpAddr::V4(v4) => v4 == self.interface || v4.is_loopback(),
            std::net::IpAddr::V6(_) => false,
        }
    }

    /// Unicast feedback mode (transport `FEEDBACK_MODE`): ACK frames are sent
    /// directly to the address their origin was observed sending from, while
    /// data and discovery frames stay on the multicast group.
    pub fn set_feedback_unicast(&self, enabled: bool) {
        self.feedback_unicast.store(enabled, Ordering::Relaxed);
    }

    pub fn feedback_unicast(&self) -> bool {
        self.feedback_unicast.load(Ordering::Relaxed)
    }

    /// Address observed for a participant's data frames, if any.
    pub fn feedback_address(&self, participant: u16) -> Option<SocketAddr> {
        self.feedback_map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&participant)
            .copied()
    }

    /// Send a batch of frames directly to one address (unicast control
    /// teardown, e.g. STATS to the client).
    pub fn send_frames_to<'a>(
        &self,
        frames: &[Frame<'a>],
        destination: SocketAddr,
        out: &mut [u8],
    ) -> Result<usize, UdpError> {
        let written = encode_datagram_into(frames, self.batch_enabled, self.max_payload, out)
            .map_err(UdpError::Codec)?;
        self.socket.send_to(&out[..written], destination)?;
        Ok(1)
    }

    /// Send frames with feedback routing: when unicast feedback is enabled,
    /// ACK frames whose origin is in the passive address map go directly to
    /// that address; everything else (and any unmapped origin) uses the
    /// multicast group. Returns the number of datagrams sent.
    pub fn send_frames_routed<'a>(
        &self,
        frames: &[Frame<'a>],
        out: &mut [u8],
    ) -> Result<usize, UdpError> {
        if !self.feedback_unicast() {
            return self.send_frames(frames, out);
        }
        let mut group_batch: Vec<Frame<'a>> = Vec::with_capacity(frames.len());
        let mut packets = 0usize;
        let mut feedback: Vec<(SocketAddr, Vec<Frame<'a>>)> = Vec::new();
        for frame in frames {
            let destination = match frame {
                Frame::Ack(ack) => self
                    .feedback_map
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&ack.origin)
                    .copied(),
                _ => None,
            };
            match destination {
                Some(destination) => {
                    match feedback.iter_mut().find(|(addr, _)| *addr == destination) {
                        Some((_, batch)) => batch.push(*frame),
                        None => feedback.push((destination, vec![*frame])),
                    }
                }
                None => group_batch.push(*frame),
            }
        }
        if !group_batch.is_empty() {
            packets += self.send_frames(&group_batch, out)?;
        }
        for (destination, batch) in feedback {
            let written = encode_datagram_into(&batch, self.batch_enabled, self.max_payload, out)
                .map_err(UdpError::Codec)?;
            self.socket.send_to(&out[..written], destination)?;
            packets += 1;
        }
        Ok(packets)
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
        let (length, source) = match self.socket.recv_from(wire) {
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
                loopback: self.is_loopback(source.ip()),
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
        let decoded = decode_datagram_into(&wire_out[..length], self.batch_enabled, self.max_payload, frames_out)
            .map_err(|error| classify_decode_error(&error, &wire_out[..length], self.batch_enabled))?;
        let loopback = self.is_loopback(source.ip());
        if !loopback {
            // Passive address map (unicast feedback): remember where each
            // participant's data frames arrive from.
            let mut map = self.feedback_map.lock().unwrap_or_else(|e| e.into_inner());
            for frame in decoded.frames {
                if let Frame::Data(data) = frame {
                    if data.sender != self.participant_hint.load(Ordering::Relaxed) {
                        map.insert(data.sender, source);
                    }
                }
            }
        }
        Ok(Some(Received {
            frames: decoded.frames,
            source,
            wire_len: length,
            rx_ns,
            semantic_errors: decoded.semantic_errors,
            loopback,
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
