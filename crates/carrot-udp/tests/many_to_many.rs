use carrot_core::crc::crc16_ccitt_false;
use carrot_core::frame::{DataFrame, Frame};
use carrot_udp::UdpTransport;
use std::net::Ipv4Addr;

fn frame<'a>(sender: u16, payload: &'a [u8]) -> Frame<'a> {
    Frame::Data(DataFrame {
        sender,
        sequence: 0,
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
fn every_sender_reaches_every_other_participant() {
    let group = Ipv4Addr::new(239, 255, 0, 44);
    let first = UdpTransport::bind(group, 0, 256, true).unwrap();
    first.set_multicast_loop(true).unwrap();
    let port = first.port();
    let mut nodes = vec![first];
    for _ in 1..3 {
        let node = UdpTransport::bind(group, port, 256, true).unwrap();
        node.set_multicast_loop(true).unwrap();
        nodes.push(node);
    }

    for (index, node) in nodes.iter().enumerate() {
        let frames = [frame((index + 1) as u16, b"message")];
        let mut output = [0u8; 256];
        assert_eq!(node.send_frames(&frames, &mut output).unwrap(), 1);
    }

    for (index, node) in nodes.iter().enumerate() {
        let id = (index + 1) as u16;
        let mut senders = Vec::new();
        for _ in 0..4 {
            let mut decoded = [Frame::default()];
            let mut wire = [0u8; 256];
            if let Some(received) = node.recv_frames(&mut decoded, &mut wire).unwrap() {
                if let Frame::Data(data) = received.frames[0] {
                    if data.sender != id {
                        senders.push(data.sender);
                    }
                }
            }
            if senders.len() == 2 {
                break;
            }
        }
        senders.sort_unstable();
        let expected: Vec<u16> = (1..=3).filter(|sender| *sender != id).collect();
        assert_eq!(senders, expected, "participant {id} missed a sender");
    }
}
