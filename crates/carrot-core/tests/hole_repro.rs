// Documentation of the receiver's declared-loss cliff (R2) and the in-window
// refill guarantee. The large-geometry failure modes are certified by the
// P geometry suite (tcGeom*); these keep the semantics pinned in Rust.
use carrot_core::config::{Config, ObservabilityStrategy};
use carrot_core::core::{Core, CoreEvent};
use carrot_core::crc::crc16_ccitt_false;
use carrot_core::frame::{DataFrame, Frame};

type SmallCore<'a> = Core<'a, 16, 4, 32, 64, 512>;

fn data<'a>(sequence: u16, retry: bool, payload: &'a [u8]) -> Frame<'a> {
    Frame::Data(DataFrame {
        sender: 1,
        sequence,
        chunk: 0,
        more: false,
        retry,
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
fn small_head_hole_retry() {
    let mut config = Config::new(2);
    config.strategy = ObservabilityStrategy::Hybrid;
    config.hybrid_ack_interval = 10;
    config.reorder_window = 8;
    let mut core = SmallCore::new(config).unwrap();
    for sequence in 0..10u16 {
        core.receive_frame(data(sequence, false, b"x"), 0).unwrap();
    }
    for sequence in 11..30u16 {
        core.receive_frame(data(sequence, false, b"x"), 0).unwrap();
    }
    core.receive_frame(data(10, true, b"x"), 0).unwrap();
    let mut delivered = 0;
    core.poll(0).ok();
    while let Some(event) = core.poll_event() {
        if matches!(event, CoreEvent::Delivered(_) | CoreEvent::DeliveredOwned(_)) {
            delivered += 1;
        }
    }
    // R2 declare-and-advance: arrivals 11..29 jumped past expected+window,
    // so the receiver declared [10..) lost, advanced past it, and the late
    // retry can only be delivered where it fell inside the declared span's
    // held frames. Delivery beyond the window is NOT recoverable at the
    // receiver; senders must keep their window inside the reorder window.
    assert!(delivered > 10 && delivered < 30, "delivered={delivered}");
}

#[test]
fn within_window_hole_retry_cascades() {
    let mut config = Config::new(2);
    config.strategy = ObservabilityStrategy::Hybrid;
    config.hybrid_ack_interval = 10;
    config.reorder_window = 8;
    let mut core = SmallCore::new(config).unwrap();
    for sequence in 0..10u16 {
        core.receive_frame(data(sequence, false, b"x"), 0).unwrap();
    }
    // Arrivals strictly within the reorder window of expected.
    for sequence in 11..18u16 {
        core.receive_frame(data(sequence, false, b"x"), 0).unwrap();
    }
    core.receive_frame(data(10, true, b"x"), 0).unwrap();
    let mut delivered = 0;
    core.poll(0).ok();
    while let Some(event) = core.poll_event() {
        if matches!(event, CoreEvent::Delivered(_) | CoreEvent::DeliveredOwned(_)) {
            delivered += 1;
        }
    }
    assert_eq!(delivered, 18);
}
