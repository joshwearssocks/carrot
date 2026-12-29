//! Linux UDP multicast transport for Carrot.
//!
//! Batch planning copies only frame metadata. Payload slices remain borrowed
//! from the caller; encoded datagrams use caller-provided byte buffers.

use carrot_core::codec::{decode_datagram_into, encode_datagram_into, encode_frame, CodecError};
use carrot_core::frame::Frame;
use carrot_core::transport::{ReceivedDatagram, SourceIdentity, Transport, TransportError};
use socket2::{Domain, Protocol, Socket, Type};
use std::os::fd::AsRawFd;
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
    let starts_with_batch_magic = bytes.len() >= 2 && bytes[0] == b'C' && bytes[1] == b'R';
    let looks_like_carrot_frame = bytes
        .first()
        .is_some_and(|byte| (0..=2).contains(&(byte & 0x03)));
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

/// Receive errors that are transient and must not surface as failures:
/// non-blocking/timeout, and the ICMP-derived errors a connected UDP socket
/// reports asynchronously through `recv` (Linux): a peer that was down when
/// a frame left (for example a startup announcement before the peer has
/// bound) must not abort the receive loop.
fn transient_receive_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
    )
}

/// True for the ICMP-derived errors a connected UDP socket reports on
/// `send` when the peer was unreachable when the datagram left. Like the
/// receive-side counterparts these are transient for a connectionless
/// channel: the core retransmits, and a permanently-absent peer surfaces
/// as an application-level timeout, never as a send error.
fn transient_send_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
    )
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

/// Channel initialization. The two profiles are modes of one transport
/// implementation: the wire format, batching, buffer reporting, and send and
/// receive operations are identical; only addressing differs.
#[derive(Clone, Copy, Debug)]
pub enum Channel {
    /// Join a multicast group. Data and discovery frames go to the group;
    /// acknowledgement and loss frames follow `FEEDBACK_MODE`
    /// (`set_feedback_unicast`): directly to passively learned origin
    /// addresses, falling back to the group when unmapped.
    Multicast {
        group: Ipv4Addr,
        interface: Option<Ipv4Addr>,
    },
    /// Point-to-point. No group join. Every frame — data, discovery,
    /// acknowledgement — is sent directly to `peer`, and the socket is
    /// `connect()`ed so the kernel discards datagrams from other sources.
    /// `FEEDBACK_MODE` is moot: all traffic is already unicast.
    Unicast { peer: SocketAddr },
}

enum Mode {
    Multicast {
        group: Ipv4Addr,
        interface: Ipv4Addr,
    },
    Unicast {
        peer: SocketAddr,
        local_ip: Ipv4Addr,
    },
}

pub struct UdpTransport {
    socket: UdpSocket,
    recv_buffer: SocketBufferStatus,
    send_buffer: SocketBufferStatus,
    mode: Mode,
    port: u16,
    max_payload: usize,
    batch_enabled: bool,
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
        Self::open(
            Channel::Multicast { group, interface },
            port,
            max_payload,
            batch_enabled,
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
        Self::open(
            Channel::Multicast { group, interface },
            port,
            max_payload,
            batch_enabled,
            socket_buffer,
        )
    }

    /// Open a point-to-point channel (unicast profile): no group join, all
    /// frames to `peer`, foreign sources discarded by the kernel `connect()`.
    pub fn bind_unicast(
        peer: SocketAddr,
        port: u16,
        max_payload: usize,
        batch_enabled: bool,
    ) -> Result<Self, UdpError> {
        Self::open(
            Channel::Unicast { peer },
            port,
            max_payload,
            batch_enabled,
            4 * 1024 * 1024,
        )
    }

    /// Open a channel of either profile. Everything else — wire format,
    /// batching, buffer sizes, send and receive operations — is shared.
    pub fn open(
        channel: Channel,
        port: u16,
        max_payload: usize,
        batch_enabled: bool,
        socket_buffer: usize,
    ) -> Result<Self, UdpError> {
        if max_payload <= 8 {
            return Err(UdpError::InvalidMtu);
        }
        if socket_buffer < 8 {
            return Err(UdpError::InvalidMtu);
        }
        let multicast = match channel {
            Channel::Multicast { group, interface } => Some((
                group,
                match interface {
                    Some(interface) => interface,
                    None => default_multicast_interface(group, port)?,
                },
            )),
            Channel::Unicast { .. } => None,
        };
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_reuse_address(true)?;
        socket.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port).into())?;
        // Multicast benchmarks can be bursty. Request the kernel buffer after
        // bind so the request is applied to the attached socket; the OS may
        // cap it to its configured rmem_max/wmem_max.
        socket.set_recv_buffer_size(socket_buffer)?;
        socket.set_send_buffer_size(socket_buffer)?;
        let recv_buffer = SocketBufferStatus {
            requested: socket_buffer,
            effective: socket.recv_buffer_size()?,
        };
        let send_buffer = SocketBufferStatus {
            requested: socket_buffer,
            effective: socket.send_buffer_size()?,
        };
        let mode = match (&multicast, channel) {
            (Some((group, interface)), _) => {
                socket.set_multicast_if_v4(interface)?;
                Mode::Multicast {
                    group: *group,
                    interface: *interface,
                }
            }
            (None, Channel::Unicast { peer }) => {
                // Kernel-level source filtering for the unicast profile.
                socket.connect(&peer.into())?;
                let local_ip = match socket.local_addr()?.as_socket() {
                    Some(SocketAddr::V4(local)) => *local.ip(),
                    _ => Ipv4Addr::UNSPECIFIED,
                };
                Mode::Unicast { peer, local_ip }
            }
            (None, _) => unreachable!("multicast handled above"),
        };
        let socket: UdpSocket = socket.into();
        let port = if port == 0 {
            socket.local_addr()?.port()
        } else {
            port
        };
        if let Mode::Multicast { group, interface } = &mode {
            socket.join_multicast_v4(group, interface)?;
            socket.set_multicast_loop_v4(false)?;
            socket.set_multicast_ttl_v4(1)?;
        }
        socket.set_read_timeout(Some(Duration::from_millis(100)))?;
        Ok(Self {
            socket,
            recv_buffer,
            send_buffer,
            mode,
            port,
            max_payload,
            batch_enabled,
            feedback_unicast: AtomicBool::new(false),
            participant_hint: AtomicU16::new(u16::MAX),
            feedback_map: Mutex::new(BTreeMap::new()),
        })
    }

    pub fn is_unicast(&self) -> bool {
        matches!(self.mode, Mode::Unicast { .. })
    }

    /// Configured peer for a unicast channel.
    pub fn peer(&self) -> Option<SocketAddr> {
        match self.mode {
            Mode::Unicast { peer, .. } => Some(peer),
            Mode::Multicast { .. } => None,
        }
    }

    /// Local address of the interface (multicast) or the local endpoint of
    /// the connected unicast socket.
    pub fn interface(&self) -> Ipv4Addr {
        match self.mode {
            Mode::Multicast { interface, .. } => interface,
            Mode::Unicast { local_ip, .. } => local_ip,
        }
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
        let local = match self.mode {
            Mode::Multicast { interface, .. } => Some(interface),
            Mode::Unicast { local_ip, .. } => Some(local_ip),
        };
        match (address, local) {
            (std::net::IpAddr::V4(v4), Some(local)) => v4 == local || v4.is_loopback(),
            _ => false,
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
        match self.socket.send_to(&out[..written], destination) {
            Ok(_) => Ok(1),
            Err(error) if transient_send_error(&error) => Ok(0),
            Err(error) => Err(UdpError::Io(error)),
        }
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
        if self.is_unicast() || !self.feedback_unicast() {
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
            match self.socket.send_to(&out[..written], destination) {
                Ok(_) => packets += 1,
                Err(error) if transient_send_error(&error) => {}
                Err(error) => return Err(UdpError::Io(error)),
            }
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

    /// SO_BUSY_POLL: drain the NIC queue directly inside recv/send calls,
    /// bypassing interrupt coalescing latency (no root required).
    pub fn set_busy_poll(&self, duration: Duration) -> Result<(), UdpError> {
        const SO_BUSY_POLL: libc::c_int = 75;
        let usecs = libc::c_int::try_from(duration.as_micros().min(u32::MAX as u128 as u128) as u32)
            .unwrap_or(i32::MAX);
        let rc = unsafe {
            libc::setsockopt(
                self.socket.as_raw_fd(),
                libc::SOL_SOCKET,
                SO_BUSY_POLL,
                &usecs as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            return Err(UdpError::Io(io::Error::last_os_error()));
        }
        Ok(())
    }

    pub fn set_nonblocking(&self, nonblocking: bool) -> Result<(), UdpError> {
        self.socket
            .set_nonblocking(nonblocking)
            .map_err(UdpError::Io)
    }

    fn destination(&self) -> SocketAddr {
        match &self.mode {
            Mode::Multicast { group, .. } => SocketAddr::from((*group, self.port)),
            Mode::Unicast { peer, .. } => *peer,
        }
    }

    pub fn send_datagram(&self, bytes: &[u8]) -> Result<(), UdpError> {
        self.socket.send_to(bytes, self.destination())?;
        Ok(())
    }

    pub fn receive_datagram<'a>(
        &self,
        wire: &'a mut [u8],
    ) -> Result<Option<ReceivedDatagram<'a>>, UdpError> {
        let (length, source) = match self.socket.recv_from(wire) {
            Ok(received) => received,
            Err(error) if transient_receive_error(&error) => return Ok(None),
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

    /// Group address for a multicast channel; unspecified for unicast.
    pub fn group(&self) -> Ipv4Addr {
        match self.mode {
            Mode::Multicast { group, .. } => group,
            Mode::Unicast { .. } => Ipv4Addr::UNSPECIFIED,
        }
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
            match self.socket.send_to(&out[..written], self.destination()) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    return Err(UdpError::WouldBlock);
                }
                Err(error) if transient_send_error(&error) => {}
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
            Err(error) if transient_receive_error(&error) => return Ok(None),
            Err(error) => return Err(UdpError::Io(error)),
        };
        let rx_ns = unix_time_ns();
        let decoded = decode_datagram_into(
            &wire_out[..length],
            self.batch_enabled,
            self.max_payload,
            frames_out,
        )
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
            request_ack: false,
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

    #[test]
    fn unicast_channel_round_trip_filters_foreign_sources() {
        let port_a = 45_711;
        let port_b = 45_712;
        let a = UdpTransport::bind_unicast(
            SocketAddr::from((Ipv4Addr::LOCALHOST, port_b)),
            port_a,
            1400,
            true,
        )
        .unwrap();
        let b = UdpTransport::bind_unicast(
            SocketAddr::from((Ipv4Addr::LOCALHOST, port_a)),
            port_b,
            1400,
            true,
        )
        .unwrap();
        assert!(a.is_unicast());
        assert_eq!(a.peer().map(|peer| peer.port()), Some(port_b));
        assert_eq!(a.group(), Ipv4Addr::UNSPECIFIED);

        let frames = [frame(7, b"unicast")];
        let mut out = [0u8; 2048];
        a.send_frames_routed(&frames, &mut out).unwrap();

        b.set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        let mut wire = [0u8; 2048];
        let mut decoded = [Frame::default(); 4];
        let received = b
            .recv_frames(&mut decoded, &mut wire)
            .unwrap()
            .expect("unicast datagram");
        assert_eq!(received.frames.len(), 1);
        // Both endpoints on 127.0.0.1 is the spec's self-test case.
        assert!(received.loopback);

        // A foreign source is discarded by the connected socket and never
        // reaches the core (spec: not counted as a Carrot error either).
        let outsider = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        outsider
            .send_to(b"foreign", SocketAddr::from((Ipv4Addr::LOCALHOST, port_a)))
            .unwrap();
        a.set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        let mut wire = [0u8; 2048];
        let mut decoded = [Frame::default(); 4];
        assert!(a.recv_frames(&mut decoded, &mut wire).unwrap().is_none());
    }

    #[test]
    fn unicast_send_before_peer_arrives_and_buffer_reporting() {
        let transport = UdpTransport::bind_unicast(
            SocketAddr::from((Ipv4Addr::LOCALHOST, 45_799)),
            45_798,
            1400,
            false,
        )
        .unwrap();
        assert!(transport.socket_buffers().0.requested >= 8);
        let frames = [frame(1, b"x")];
        let mut out = [0u8; 2048];
        // Connectionless UDP: sending to a currently silent peer succeeds.
        transport.send_frames(&frames, &mut out).unwrap();
    }
}
