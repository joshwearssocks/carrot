//! Transport abstraction used by the benchmark application.
//!
//! The benchmark operates on encoded Carrot frames, while the UDP adapter
//! handles multicast, batching, and datagram timestamps. Other transports can
//! implement this trait without changing the benchmark state machines.

use carrot_core::frame::Frame;
use carrot_core::transport::ReceivedDatagram;
use carrot_udp::UdpTransport;
use std::net::SocketAddr;
use std::time::Duration;

pub struct ReceivedFrames<'frames, 'payload> {
    pub frames: &'frames [Frame<'payload>],
    pub rx_ns: u64,
    /// Batch entries discarded as semantic core-frame failures (R8.2). The
    /// application reports one core error event per discarded entry.
    pub semantic_errors: usize,
}

pub trait BenchTransport {
    fn max_payload(&self) -> usize;

    fn receive_datagram<'a>(
        &self,
        wire: &'a mut [u8],
    ) -> Result<Option<ReceivedDatagram<'a>>, String>;

    fn decode_datagram<'frames, 'payload>(
        &self,
        bytes: &'payload [u8],
        frames_out: &'frames mut [Frame<'payload>],
    ) -> Result<ReceivedFrames<'frames, 'payload>, String>;

    fn send_frames<'a>(&self, frames: &[Frame<'a>], out: &mut [u8]) -> Result<usize, String>;

    /// Send frames with feedback routing (ACK frames unicast when the
    /// transport's unicast feedback mode is enabled). Default: group send.
    fn send_frames_routed<'a>(
        &self,
        frames: &[Frame<'a>],
        out: &mut [u8],
    ) -> Result<usize, String> {
        self.send_frames(frames, out)
    }

    fn recv_frames<'frames, 'payload>(
        &self,
        frames_out: &'frames mut [Frame<'payload>],
        wire_out: &'payload mut [u8],
    ) -> Result<Option<ReceivedFrames<'frames, 'payload>>, String>;

    fn set_feedback_unicast(&self, _enabled: bool) -> Result<(), String> {
        Ok(())
    }

    fn feedback_unicast(&self) -> bool {
        false
    }

    /// Address observed for a participant's data frames (unicast control
    /// teardown). Default transports have no address map.
    fn feedback_address(&self, _participant: u16) -> Option<SocketAddr> {
        None
    }

    /// Send a batch directly to one address; default falls back to the
    /// group send.
    fn send_frames_to<'a>(
        &self,
        frames: &[Frame<'a>],
        _destination: SocketAddr,
        out: &mut [u8],
    ) -> Result<usize, String> {
        self.send_frames(frames, out)
    }

    fn set_local_participant(&self, _participant: u16) -> Result<(), String> {
        Ok(())
    }

    fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<(), String>;

    fn set_nonblocking(&self, nonblocking: bool) -> Result<(), String>;
}

impl BenchTransport for UdpTransport {
    fn max_payload(&self) -> usize {
        UdpTransport::max_payload(self)
    }

    fn receive_datagram<'a>(
        &self,
        wire: &'a mut [u8],
    ) -> Result<Option<ReceivedDatagram<'a>>, String> {
        UdpTransport::receive_datagram(self, wire).map_err(|error| error.to_string())
    }

    fn decode_datagram<'frames, 'payload>(
        &self,
        bytes: &'payload [u8],
        frames_out: &'frames mut [Frame<'payload>],
    ) -> Result<ReceivedFrames<'frames, 'payload>, String> {
        let decoded = carrot_core::codec::decode_datagram_into(
            bytes,
            self.batch_enabled(),
            self.max_payload(),
            frames_out,
        )
        .map_err(|error| {
            carrot_udp::classify_decode_error(&error, bytes, self.batch_enabled()).to_string()
        })?;
        Ok(ReceivedFrames {
            frames: decoded.frames,
            rx_ns: 0,
            semantic_errors: decoded.semantic_errors,
        })
    }

    fn send_frames<'a>(&self, frames: &[Frame<'a>], out: &mut [u8]) -> Result<usize, String> {
        UdpTransport::send_frames(self, frames, out).map_err(|error| error.to_string())
    }

    fn recv_frames<'frames, 'payload>(
        &self,
        frames_out: &'frames mut [Frame<'payload>],
        wire_out: &'payload mut [u8],
    ) -> Result<Option<ReceivedFrames<'frames, 'payload>>, String> {
        UdpTransport::recv_frames(self, frames_out, wire_out)
            .map(|received| {
                received.map(|received| ReceivedFrames {
                    frames: received.frames,
                    rx_ns: received.rx_ns,
                    semantic_errors: received.semantic_errors,
                })
            })
            .map_err(|error| error.to_string())
    }

    fn send_frames_routed<'a>(
        &self,
        frames: &[Frame<'a>],
        out: &mut [u8],
    ) -> Result<usize, String> {
        UdpTransport::send_frames_routed(self, frames, out).map_err(|error| error.to_string())
    }

    fn set_feedback_unicast(&self, enabled: bool) -> Result<(), String> {
        UdpTransport::set_feedback_unicast(self, enabled);
        Ok(())
    }

    fn feedback_unicast(&self) -> bool {
        UdpTransport::feedback_unicast(self)
    }

    fn feedback_address(&self, participant: u16) -> Option<SocketAddr> {
        UdpTransport::feedback_address(self, participant)
    }

    fn send_frames_to<'a>(
        &self,
        frames: &[Frame<'a>],
        destination: SocketAddr,
        out: &mut [u8],
    ) -> Result<usize, String> {
        UdpTransport::send_frames_to(self, frames, destination, out).map_err(|e| e.to_string())
    }

    fn set_local_participant(&self, participant: u16) -> Result<(), String> {
        UdpTransport::set_local_participant(self, participant);
        Ok(())
    }

    fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<(), String> {
        UdpTransport::set_read_timeout(self, timeout).map_err(|error| error.to_string())
    }

    fn set_nonblocking(&self, nonblocking: bool) -> Result<(), String> {
        UdpTransport::set_nonblocking(self, nonblocking).map_err(|error| error.to_string())
    }
}
