use carrot_core::crc::crc16_ccitt_false;
use carrot_core::frame::{DataFrame, Frame};
use carrot_udp::UdpTransport;
use std::net::Ipv4Addr;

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
fn multicast_fanout_reaches_each_receiver() {
    let group = Ipv4Addr::new(239, 255, 0, 43);
    let sender = UdpTransport::bind(group, 0, 256, true).unwrap();
    sender.set_multicast_loop(true).unwrap();
    let port = sender.port();
    let mut receivers = Vec::new();
    for _ in 0..3 {
        let receiver = UdpTransport::bind(group, port, 256, true).unwrap();
        receiver.set_multicast_loop(true).unwrap();
        receivers.push(receiver);
    }

    let frames = [frame(0, b"fanout")];
    let mut output = [0u8; 256];
    assert_eq!(sender.send_frames(&frames, &mut output).unwrap(), 1);

    for receiver in &receivers {
        let mut decoded = [Frame::default()];
        let mut wire = [0u8; 256];
        let received = receiver
            .recv_frames(&mut decoded, &mut wire)
            .unwrap()
            .expect("fanout datagram");
        assert_eq!(received.frames.len(), 1);
        assert_eq!(received.frames[0], frames[0]);
    }
}
