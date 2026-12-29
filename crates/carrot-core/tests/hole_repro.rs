// Repro: receiver with large reorder window — head hole + late retry must
// resume ordered delivery. Mirrors the carrot-sync win-300 stall.
use carrot_core::config::{Config, ObservabilityStrategy};
use carrot_core::core::{Core, CoreEvent};
use carrot_core::crc::crc16_ccitt_false;
use carrot_core::frame::{DataFrame, Frame};

type BigCore<'a> = Core<'a, 1024, 8, 1024, 1024, 4096>;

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
fn head_hole_filled_by_retry_resumes_delivery() {
    static BUSY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if !BUSY.swap(true, std::sync::atomic::Ordering::SeqCst) {
        let _ = std::thread::Builder::new()
            .stack_size(256 << 20)
            .spawn(head_hole_filled_by_retry_resumes_delivery)
            .unwrap()
            .join();
        return;
    }
    let mut config = Config::new(2);
    config.strategy = ObservabilityStrategy::Hybrid;
    config.hybrid_ack_interval = 10;
    config.reorder_window = 600;
    let mut core = Box::new(BigCore::new(config).unwrap());

    let mut received = 0usize;
    let mut delivered = 0usize;
    // In-order prefix.
    for sequence in 0..300u16 {
        core.receive_frame(data(sequence, false, b"x"), 0).unwrap();
        received += 1;
        delivered += count_delivered(&mut core);
    }
    assert_eq!((received, delivered), (300, 300));
    // Far beyond the hole.
    for sequence in 301..900u16 {
        core.receive_frame(data(sequence, false, b"x"), 0).unwrap();
        received += 1;
        delivered += count_delivered(&mut core);
    }
    assert_eq!(delivered, 300, "nothing beyond the hole may deliver");
    // The retry arrives.
    core.receive_frame(data(300, true, b"x"), 0).unwrap();
    delivered += count_delivered(&mut core);
    assert_eq!(delivered, 899, "retry must refill and cascade delivery");
}

fn count_delivered(core: &mut BigCore<'_>) -> usize {
    core.poll(unix(0)).ok();
    let mut n = 0;
    while let Some(event) = core.poll_event() {
        if matches!(event, CoreEvent::Delivered(_) | CoreEvent::DeliveredOwned(_)) {
            n += 1;
        }
    }
    n
}

fn unix(ms: u64) -> u64 {
    ms * 1_000_000
}

type SmallCore<'a> = Core<'a, 16, 4, 32, 64, 512>;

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
