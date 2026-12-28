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
fn automatic_and_explicit_interface_selection() {
    let group = Ipv4Addr::new(239, 255, 0, 45);
    let automatic = UdpTransport::bind(group, 0, 256, true).unwrap();
    let interface = automatic.interface();
    assert_ne!(interface, Ipv4Addr::UNSPECIFIED);
    automatic.set_multicast_loop(true).unwrap();
    automatic.set_multicast_loop(false).unwrap();
    let explicit = UdpTransport::bind_with_interface(group, 0, 256, true, Some(interface)).unwrap();
    assert_eq!(explicit.interface(), interface);
}

#[test]
fn multicast_loopback_round_trip() {
    let group = Ipv4Addr::new(239, 255, 0, 42);
    let transport = UdpTransport::bind(group, 0, 256, true).unwrap();
    transport.set_multicast_loop(true).unwrap();
    let frames = [frame(0, b"a"), frame(1, b"b")];
    let mut output = [0u8; 256];
    let packets = transport.send_frames(&frames, &mut output).unwrap();
    assert_eq!(packets, 1);

    let mut decoded = [Frame::default(), Frame::default()];
    let mut wire = [0u8; 256];
    let received = transport
        .recv_frames(&mut decoded, &mut wire)
        .unwrap()
        .expect("multicast loopback datagram");
    assert_eq!(received.frames.len(), 2);
    assert_eq!(received.frames[0], frames[0]);
    assert_eq!(received.frames[1], frames[1]);
    let expected_wire_len = 8 + frames
        .iter()
        .map(|frame| 2 + frame.wire_len())
        .sum::<usize>();
    assert_eq!(received.wire_len, expected_wire_len);
}
