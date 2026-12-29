use carrot_core::config::{Config, ObservabilityStrategy, StaleDataPolicy};
use carrot_core::core::{Core, CoreEvent};
use carrot_core::crc::crc16_ccitt_false;
use carrot_core::frame::{AckFrame, DataFrame, DiscoveryFrame, Frame};

type TestCore<'a> = Core<'a, 8, 4, 16, 64, 512>;

fn data<'a>(sender: u16, sequence: u16, chunk: u32, more: bool, payload: &'a [u8]) -> Frame<'a> {
    Frame::Data(DataFrame {
        sender,
        sequence,
        chunk,
        more,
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

fn drain<'a>(core: &mut TestCore<'a>) -> Vec<CoreEvent<'a, 64>> {
    let mut events = Vec::new();
    while let Some(event) = core.poll_event() {
        events.push(event);
    }
    events
}

fn delivered_messages(events: &[CoreEvent<'_, 64>]) -> Vec<(u16, u16, Vec<u8>)> {
    let mut result = Vec::new();
    for event in events {
        match event {
            CoreEvent::Delivered(message) => {
                result.push((message.sender, message.receiver, message.payload.to_vec()));
            }
            CoreEvent::DeliveredOwned(message) => {
                result.push((message.sender, message.receiver, message.payload().to_vec()));
            }
            _ => {}
        }
    }
    result
}

#[test]
fn queue_flush_and_partial_flush() {
    let mut config = Config::new(1);
    config.max_frame_size = 30;
    config.queue_capacity = 4;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"abcdefghijklmn", 0).unwrap();
    assert_eq!(core.queued_len(), 3);

    let mut output = [Frame::default(); 2];
    let status = core.flush(&mut output).unwrap();
    assert_eq!(status.sent, 2);
    assert_eq!(status.remaining, 1);
    let status = core.flush(&mut output).unwrap();
    assert_eq!(status.sent, 1);
    assert_eq!(status.remaining, 0);

    for _ in 0..4 {
        core.queue_message(b"x", 0).unwrap();
    }
    assert!(core.queue_message(b"y", 0).is_err());
    assert_eq!(core.queued_len(), 4);
}

#[test]
fn retry_preserves_frame_and_exhaustion_notifies() {
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    config.retry_enabled = true;
    config.total_retries = 1;
    config.retry_period_us = 1;
    config.retry_window = 2;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"abc", 42).unwrap();
    let mut output = [Frame::default(); 1];
    core.flush(&mut output).unwrap();

    core.retry_due(2000).unwrap();
    let events = drain(&mut core);
    assert!(events.iter().any(|event| {
        matches!(event, CoreEvent::Send(Frame::Data(frame)) if frame.retry && frame.sequence == 0 && frame.retry_ordinal == 1 && frame.payload == b"abc" && frame.origin_ns == 42)
    }));

    core.retry_due(4000).unwrap();
    let events = drain(&mut core);
    assert!(events.iter().any(|event| {
        matches!(
            event,
            CoreEvent::RetryExhausted {
                sender: 1,
                sequence: 0
            }
        )
    }));
    assert_eq!(core.retry_len(), 0);
}

#[test]
fn retry_ordinal_wraps() {
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    config.retry_enabled = true;
    config.total_retries = 300;
    config.retry_period_us = 0;
    config.retry_window = 1;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"x", 0).unwrap();
    let mut output = [Frame::default(); 1];
    core.flush(&mut output).unwrap();
    for index in 0..256 {
        core.retry_due(index * 1000).unwrap();
    }
    let events = drain(&mut core);
    let retries: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            CoreEvent::Send(Frame::Data(frame)) => Some(frame.retry_ordinal),
            _ => None,
        })
        .collect();
    assert_eq!(retries.len(), 256);
    assert_eq!(retries[254], 255);
    assert_eq!(retries[255], 0);
}

#[test]
fn tx_tracks_unacknowledged_frames_without_retransmission() {
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"a", 0).unwrap();
    let mut output = [Frame::default(); 1];
    core.flush(&mut output).unwrap();
    assert_eq!(core.observability_stats().unacknowledged, 1);

    core.retry_due(1_000_000).unwrap();
    assert_eq!(core.observability_stats().retries_sent, 0);
    assert_eq!(core.observability_stats().unacknowledged, 1);

    core.receive_frame(
        Frame::Ack(AckFrame {
            receiver: 1,
            origin: 1,
            sequence: 0,
            ok: true,
            late: false,
            skipped: false,
            cumulative: false,
            time_misalign: true,
            has_timestamp: false,
            missed: 0,
            rx_ns: 0,
            flow_control: false,
            free_slots: 0,
            free_bytes: 0,
        }),
        0,
    )
    .unwrap();
    let stats = core.observability_stats();
    assert_eq!(stats.ack_received, 1);
    assert_eq!(stats.unacknowledged, 0);
}

#[test]
fn rx_retry_is_nack_driven_and_evicts_old_cache_entries() {
    let mut config = Config::new(1);
    config.retry_enabled = true;
    config.retry_window = 1;
    config.retry_period_us = 1;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"a", 0).unwrap();
    core.queue_message(b"b", 0).unwrap();
    let mut output = [Frame::default(); 2];
    core.flush(&mut output).unwrap();
    assert_eq!(core.observability_stats().retry_evicted, 1);

    core.retry_due(1_000_000).unwrap();
    assert!(drain(&mut core).is_empty(), "RX timers must not retry");

    let nack = |sequence| {
        Frame::Ack(AckFrame {
            receiver: 2,
            origin: 1,
            sequence,
            ok: false,
            late: false,
            skipped: true,
            cumulative: false,
            time_misalign: true,
            has_timestamp: false,
            missed: 1,
            rx_ns: 0,
            flow_control: false,
            free_slots: 0,
            free_bytes: 0,
        })
    };
    core.receive_frame(nack(0), 0).unwrap();
    core.retry_due(1_000_000).unwrap();
    assert!(
        !drain(&mut core)
            .iter()
            .any(|event| matches!(event, CoreEvent::Send(_))),
        "an evicted frame cannot be retried"
    );

    core.receive_frame(nack(1), 0).unwrap();
    core.retry_due(1_000_000).unwrap();
    let events = drain(&mut core);
    assert!(events.iter().any(|event| matches!(
        event,
        CoreEvent::Send(Frame::Data(frame)) if frame.retry && frame.sequence == 1
    )));
    core.retry_due(2_000_000).unwrap();
    assert!(
        !drain(&mut core)
            .iter()
            .any(|event| matches!(event, CoreEvent::Send(_))),
        "a completed NACK request must not become a timer retry"
    );
}

#[test]
fn reliable_tx_retries_until_ack_without_exhaustion() {
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    config.retry_enabled = true;
    config.reliable = true;
    config.total_retries = 0;
    config.retry_period_us = 1;
    config.retry_window = 1;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"a", 0).unwrap();
    let mut output = [Frame::default(); 1];
    core.flush(&mut output).unwrap();
    core.retry_due(2_000).unwrap();
    core.retry_due(4_000).unwrap();
    let events = drain(&mut core);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, CoreEvent::Send(Frame::Data(data)) if data.retry))
            .count(),
        2
    );
    assert_eq!(core.observability_stats().retry_exhausted, 0);
    assert!(core.observability_stats().reliable);

    core.receive_frame(
        Frame::Ack(AckFrame {
            receiver: 2,
            origin: 1,
            sequence: 0,
            ok: true,
            late: false,
            skipped: false,
            cumulative: false,
            time_misalign: true,
            has_timestamp: false,
            missed: 0,
            rx_ns: 0,
            flow_control: false,
            free_slots: 0,
            free_bytes: 0,
        }),
        0,
    )
    .unwrap();
    assert_eq!(core.retry_len(), 0);
}

#[test]
fn reliable_window_full_is_backpressure_without_eviction() {
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    config.retry_enabled = true;
    config.reliable = true;
    config.retry_window = 1;
    config.queue_capacity = 4;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"a", 0).unwrap();
    let mut output = [Frame::default(); 1];
    core.flush(&mut output).unwrap();
    assert_eq!(
        core.queue_message(b"b", 0),
        Err(carrot_core::core::CoreError::RetryWindowFull)
    );
    assert_eq!(core.retry_len(), 1);
    assert_eq!(core.observability_stats().retry_evicted, 0);
}

#[test]
fn unsuccessful_ack_does_not_release_reliable_frame() {
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    config.retry_enabled = true;
    config.reliable = true;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"a", 0).unwrap();
    let mut output = [Frame::default(); 1];
    core.flush(&mut output).unwrap();
    core.receive_frame(
        Frame::Ack(AckFrame {
            receiver: 2,
            origin: 1,
            sequence: 0,
            ok: false,
            late: false,
            skipped: false,
            cumulative: false,
            time_misalign: true,
            has_timestamp: false,
            missed: 0,
            rx_ns: 0,
            flow_control: false,
            free_slots: 0,
            free_bytes: 0,
        }),
        0,
    )
    .unwrap();
    assert_eq!(core.retry_len(), 1);
    assert_eq!(core.observability_stats().ack_received, 0);
}

#[test]
fn observability_counters_track_retries_and_loss_reports() {
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    config.retry_enabled = true;
    config.total_retries = 1;
    config.retry_period_us = 1;
    config.retry_window = 2;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"a", 0).unwrap();
    let mut output = [Frame::default(); 1];
    core.flush(&mut output).unwrap();
    core.retry_due(2_000).unwrap();
    assert_eq!(core.observability_stats().retries_sent, 1);
    core.retry_due(4_000).unwrap();
    assert_eq!(core.observability_stats().retry_exhausted, 1);
    assert_eq!(core.observability_stats().unacknowledged, 1);

    core.queue_message(b"b", 0).unwrap();
    core.flush(&mut output).unwrap();
    core.receive_frame(
        Frame::Ack(AckFrame {
            receiver: 1,
            origin: 1,
            sequence: 1,
            ok: false,
            late: false,
            skipped: true,
            cumulative: false,
            time_misalign: true,
            has_timestamp: false,
            missed: 1,
            rx_ns: 0,
            flow_control: false,
            free_slots: 0,
            free_bytes: 0,
        }),
        0,
    )
    .unwrap();
    assert_eq!(core.observability_stats().loss_reports_received, 1);
    assert_eq!(core.observability_stats().unacknowledged, 2);

    core.receive_frame(
        Frame::Ack(AckFrame {
            receiver: 1,
            origin: 1,
            sequence: 1,
            ok: true,
            late: false,
            skipped: false,
            cumulative: false,
            time_misalign: true,
            has_timestamp: false,
            missed: 0,
            rx_ns: 0,
            flow_control: false,
            free_slots: 0,
            free_bytes: 0,
        }),
        0,
    )
    .unwrap();
    let stats = core.observability_stats();
    assert_eq!(stats.ack_received, 1);
    assert_eq!(stats.unacknowledged, 1);
}

#[test]
fn observability_counters_handle_overflow_and_cumulative_acks() {
    fn ack(sequence: u16, cumulative: bool) -> Frame<'static> {
        Frame::Ack(AckFrame {
            receiver: 1,
            origin: 1,
            sequence,
            ok: true,
            late: false,
            skipped: false,
            cumulative,
            time_misalign: true,
            has_timestamp: false,
            missed: 0,
            rx_ns: 0,
            flow_control: false,
            free_slots: 0,
            free_bytes: 0,
        })
    }

    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    let mut core = TestCore::new(config).unwrap();
    for sequence in 0..10 {
        core.queue_message(b"x", sequence as u64).unwrap();
        let mut output = [Frame::default(); 1];
        core.flush(&mut output).unwrap();
    }
    assert_eq!(core.observability_stats().unacknowledged, 10);
    for sequence in 0..10 {
        core.receive_frame(ack(sequence, false), 0).unwrap();
    }
    assert_eq!(core.observability_stats().unacknowledged, 0);
    core.receive_frame(ack(9, true), 0).unwrap();
    assert_eq!(core.observability_stats().unacknowledged, 0);

    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    let mut core = TestCore::new(config).unwrap();
    for sequence in 0..10 {
        core.queue_message(b"x", sequence as u64).unwrap();
        let mut output = [Frame::default(); 1];
        core.flush(&mut output).unwrap();
    }
    core.receive_frame(ack(9, true), 0).unwrap();
    assert_eq!(core.observability_stats().unacknowledged, 0);
}

#[test]
fn duplicate_reorder_and_multiple_origins() {
    let mut config = Config::new(2);
    config.retry_enabled = true;
    let mut core = TestCore::new(config).unwrap();
    core.receive_frame(data(1, 0, 0, false, b"a"), 0).unwrap();
    core.receive_frame(data(1, 0, 0, false, b"a"), 0).unwrap();
    core.receive_frame(data(1, 2, 0, false, b"c"), 0).unwrap();
    core.receive_frame(data(1, 1, 0, false, b"b"), 0).unwrap();
    core.receive_frame(data(3, 0, 0, false, b"z"), 0).unwrap();
    let events = drain(&mut core);
    let messages = delivered_messages(&events);
    assert_eq!(messages.len(), 4);
    assert!(messages.contains(&(1, 2, b"a".to_vec())));
    assert!(messages.contains(&(1, 2, b"b".to_vec())));
    assert!(messages.contains(&(1, 2, b"c".to_vec())));
    assert!(messages.contains(&(3, 2, b"z".to_vec())));
    // R2: in-window reordering resolved by reordering is silent.
    assert!(!events
        .iter()
        .any(|event| matches!(event, CoreEvent::Gap { .. })));
}

#[test]
fn silent_hole_is_declared_after_reorder_timeout() {
    let mut core = TestCore::new(Config::new(2)).unwrap();
    core.receive_frame(data(1, 0, 0, false, b"a"), 0).unwrap();
    core.receive_frame(data(1, 2, 0, false, b"c"), 0).unwrap();
    let events = drain(&mut core);
    assert!(!events
        .iter()
        .any(|event| matches!(event, CoreEvent::Gap { .. })));
    // The REORDER_TIMEOUT hole clock declares and reports the gap.
    core.poll(2_000_000_000).unwrap();
    let events = drain(&mut core);
    assert!(events.iter().any(|event| matches!(
        event,
        CoreEvent::Gap {
            origin: 1,
            first_missing: 1,
            count: 1
        }
    )));
    assert!(events.iter().any(|event| matches!(
        event,
        CoreEvent::Send(Frame::Ack(ack)) if ack.skipped && ack.sequence == 1
    )));
}

#[test]
fn fragmentation_reassembly_and_buffer_limits() {
    let mut config = Config::new(2);
    config.max_frame_size = 30;
    config.reassembly_buffer_size = 32;
    let mut core = TestCore::new(config).unwrap();
    core.receive_frame(data(1, 0, 1, true, b"abcdef"), 0)
        .unwrap();
    core.receive_frame(data(1, 1, 2, true, b"ghijkl"), 0)
        .unwrap();
    core.receive_frame(data(1, 2, 3, false, b"mn"), 0).unwrap();
    let events = drain(&mut core);
    let messages = delivered_messages(&events);
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].2.as_slice(), b"abcdefghijklmn");

    core.receive_frame(data(1, 3, 1, true, b"ab"), 0).unwrap();
    core.message_timeout(1).unwrap();
    core.receive_frame(data(1, 4, 2, false, b"cd"), 0).unwrap();
    let events = drain(&mut core);
    assert!(delivered_messages(&events).is_empty());
    assert!(events
        .iter()
        .any(|event| matches!(event, CoreEvent::Error { reason: 6, .. })));

    let mut small = Config::new(2);
    small.reassembly_buffer_size = 2;
    let mut core = TestCore::new(small).unwrap();
    core.receive_frame(data(1, 0, 1, true, b"ab"), 0).unwrap();
    core.receive_frame(data(1, 1, 2, false, b"c"), 0).unwrap();
    let events = drain(&mut core);
    assert!(delivered_messages(&events).is_empty());
    assert!(events
        .iter()
        .any(|event| matches!(event, CoreEvent::Error { reason: 11, .. })));
}

#[test]
fn qos_drop_all_and_unsynchronized_time() {
    let mut config = Config::new(2);
    config.clock_sync = true;
    config.latency_deadline_us = 10;
    config.stale_policy = StaleDataPolicy::Drop;
    let mut core = TestCore::new(config).unwrap();
    core.receive_frame(data(1, 0, 0, false, b"late"), 20_000)
        .unwrap();
    let events = drain(&mut core);
    assert!(delivered_messages(&events).is_empty());
    assert!(events
        .iter()
        .any(|event| matches!(event, CoreEvent::Error { reason: 20, .. })));

    let mut all = Config::new(2);
    all.clock_sync = true;
    all.latency_deadline_us = 10;
    all.stale_policy = StaleDataPolicy::All;
    let mut core = TestCore::new(all).unwrap();
    core.receive_frame(data(1, 0, 0, false, b"late"), 20_000)
        .unwrap();
    assert_eq!(delivered_messages(&drain(&mut core)).len(), 1);

    let mut unsynchronized = Config::new(2);
    unsynchronized.clock_sync = false;
    let mut core = TestCore::new(unsynchronized).unwrap();
    let mut frame = data(1, 0, 0, false, b"time");
    if let Frame::Data(ref mut data) = frame {
        data.origin_ns = u64::MAX;
    }
    core.receive_frame(frame, 0).unwrap();
    assert_eq!(delivered_messages(&drain(&mut core)).len(), 1);
}

#[test]
fn tx_and_hybrid_acknowledgements() {
    let mut tx = Config::new(2);
    tx.strategy = ObservabilityStrategy::Tx;
    let mut core = TestCore::new(tx).unwrap();
    core.receive_frame(data(1, 0, 0, false, b"a"), 0).unwrap();
    let events = drain(&mut core);
    assert!(events.iter().any(|event| match event {
        CoreEvent::Send(Frame::Ack(ack)) =>
            ack.receiver == 2 && ack.origin == 1 && ack.sequence == 0 && ack.ok,
        _ => false,
    }));

    let mut hybrid = Config::new(2);
    hybrid.strategy = ObservabilityStrategy::Hybrid;
    hybrid.hybrid_ack_interval = 2;
    let mut core = TestCore::new(hybrid).unwrap();
    core.receive_frame(data(1, 0, 1, true, b"ab"), 0).unwrap();
    core.receive_frame(data(1, 1, 2, false, b"cd"), 0).unwrap();
    let events = drain(&mut core);
    assert!(events.iter().any(|event| match event {
        CoreEvent::Send(Frame::Ack(ack)) => ack.cumulative && ack.sequence == 1,
        _ => false,
    }));
}

#[test]
fn hybrid_duplicate_ack_releases_reliable_sender() {
    let mut sender_config = Config::new(1);
    sender_config.strategy = ObservabilityStrategy::Hybrid;
    sender_config.retry_enabled = true;
    sender_config.reliable = true;
    sender_config.total_retries = 0;
    sender_config.retry_period_us = 1;
    sender_config.retry_window = 1;
    let mut receiver_config = Config::new(2);
    receiver_config.strategy = ObservabilityStrategy::Hybrid;
    let mut sender = TestCore::new(sender_config).unwrap();
    let mut receiver = TestCore::new(receiver_config).unwrap();
    sender.queue_message(b"a", 0).unwrap();
    let mut output = [Frame::default(); 1];
    sender.flush(&mut output).unwrap();
    receiver.receive_frame(output[0], 0).unwrap();
    drain(&mut receiver);

    sender.retry_due(2_000).unwrap();
    let retry = drain(&mut sender)
        .into_iter()
        .find_map(|event| match event {
            CoreEvent::Send(frame @ Frame::Data(_)) => Some(frame),
            _ => None,
        })
        .unwrap();
    receiver.receive_frame(retry, 0).unwrap();
    let duplicate_ack = drain(&mut receiver)
        .into_iter()
        .find_map(|event| match event {
            CoreEvent::Send(frame @ Frame::Ack(_)) => Some(frame),
            _ => None,
        })
        .unwrap();
    sender.receive_frame(duplicate_ack, 0).unwrap();
    assert_eq!(sender.retry_len(), 0);
}

#[test]
fn rx_nack_recovers_a_missing_frame_without_positive_acks() {
    // R2: reorder-window overflow declares the gap (RX loss report) without a
    // positive-ACK path; R3: the report triggers one fast retransmit; the
    // covering retransmission cancels re-declaration and, under the ALL stale
    // policy, the late frame is delivered exactly once.
    let mut sender_config = Config::new(1);
    sender_config.retry_enabled = true;
    sender_config.retry_window = 4;
    let mut receiver_config = Config::new(2);
    receiver_config.retry_enabled = true;
    receiver_config.reorder_window = 1;
    receiver_config.stale_policy = StaleDataPolicy::All;
    let mut sender = TestCore::new(sender_config).unwrap();
    let mut receiver = TestCore::new(receiver_config).unwrap();
    for payload in [
        b"a".as_slice(),
        b"b".as_slice(),
        b"c".as_slice(),
        b"d".as_slice(),
    ] {
        sender.queue_message(payload, 0).unwrap();
    }
    let mut output = [Frame::default(); 4];
    sender.flush(&mut output).unwrap();
    receiver.receive_frame(output[0], 0).unwrap();
    // Sequence 3 is beyond the reorder window of one: overflow declares the
    // range 1..2 and reports it.
    receiver.receive_frame(output[3], 0).unwrap();
    let first = drain(&mut receiver);
    let nack = first
        .iter()
        .find_map(|event| match event {
            CoreEvent::Send(frame) => {
                if matches!(frame, Frame::Ack(ack) if ack.skipped) {
                    Some(*frame)
                } else {
                    None
                }
            }
            _ => None,
        })
        .unwrap();
    match nack {
        Frame::Ack(ack) => assert!(ack.skipped && ack.sequence == 1),
        _ => panic!("expected loss report"),
    }
    sender.receive_frame(nack, 0).unwrap();
    sender.retry_due(1_000).unwrap();
    let retries: Vec<Frame> = drain(&mut sender)
        .into_iter()
        .filter_map(|event| match event {
            CoreEvent::Send(frame @ Frame::Data(data)) if data.sequence < 3 => Some(frame),
            _ => None,
        })
        .collect();
    assert_eq!(retries.len(), 2);
    for retry in retries {
        receiver.receive_frame(retry, 0).unwrap();
    }
    let mut messages = delivered_messages(&first);
    messages.extend(delivered_messages(&drain(&mut receiver)));
    assert!(messages.contains(&(1, 2, b"b".to_vec())));
    assert!(messages.contains(&(1, 2, b"c".to_vec())));
    assert!(messages.contains(&(1, 2, b"d".to_vec())));
    // The covering retransmission cancelled the open gap: no re-declaration.
    receiver.poll(2_000_000_000).unwrap();
    let events = drain(&mut receiver);
    assert!(!events
        .iter()
        .any(|event| matches!(event, CoreEvent::Gap { .. })));
}

#[test]
fn hybrid_interval_and_teardown_flush_cover_unfragmented_frames() {
    let mut config = Config::new(2);
    config.strategy = ObservabilityStrategy::Hybrid;
    config.hybrid_ack_interval = 2;
    let mut core = TestCore::new(config).unwrap();
    for sequence in 0..5 {
        core.receive_frame(data(1, sequence, 0, false, b"x"), 0)
            .unwrap();
    }
    let mut sequences = Vec::new();
    for event in drain(&mut core) {
        if let CoreEvent::Send(Frame::Ack(ack)) = event {
            if ack.cumulative {
                sequences.push(ack.sequence);
            }
        }
    }
    assert_eq!(sequences, vec![1, 3]);

    core.flush_hybrid_acks().unwrap();
    let mut final_sequences = Vec::new();
    for event in drain(&mut core) {
        if let CoreEvent::Send(Frame::Ack(ack)) = event {
            if ack.cumulative {
                final_sequences.push(ack.sequence);
            }
        }
    }
    assert_eq!(final_sequences, vec![4]);
}

#[test]
fn sequence_rollover_preserves_order_and_flag() {
    let mut sender_config = Config::new(99);
    sender_config.initial_sequence = 65535;
    let mut receiver_config = Config::new(100);
    receiver_config.initial_sequence = 65535;
    let mut sender = TestCore::new(sender_config).unwrap();
    let mut receiver = TestCore::new(receiver_config).unwrap();
    sender.queue_message(b"a", 0).unwrap();
    sender.queue_message(b"b", 0).unwrap();
    let mut output = [Frame::default(); 2];
    sender.flush(&mut output).unwrap();
    assert!(matches!(
        output[0],
        Frame::Data(DataFrame {
            sequence: 65535,
            ..
        })
    ));
    assert!(matches!(
        output[1],
        Frame::Data(DataFrame {
            sequence: 0,
            rollover: true,
            ..
        })
    ));
    receiver.receive_frame(output[0], 0).unwrap();
    receiver.receive_frame(output[1], 0).unwrap();
    assert_eq!(delivered_messages(&drain(&mut receiver)).len(), 2);
}

#[test]
fn core_time_fallback_and_application_override() {
    let mut config = Config::new(1);
    config.clock_sync = true;
    let mut core = TestCore::new(config).unwrap();
    core.clock_tick(5000);
    core.queue_message_now(b"x").unwrap();
    let mut output = [Frame::default(); 1];
    core.flush(&mut output).unwrap();
    assert!(matches!(
        output[0],
        Frame::Data(DataFrame {
            origin_ns: 5000,
            ..
        })
    ));

    core.queue_message(b"y", 123).unwrap();
    core.flush(&mut output).unwrap();
    assert!(matches!(
        output[0],
        Frame::Data(DataFrame { origin_ns: 123, .. })
    ));
}

#[test]
fn discovery_period_zero_disables_only_periodic_announcements() {
    let mut config = Config::new(1);
    config.discovery_announce_period_us = 0;
    let mut core = TestCore::new(config).unwrap();
    core.request_discovery_established().unwrap();
    assert_eq!(drain(&mut core).len(), 1);

    core.clock_tick(2_000_000);
    core.discovery_window_elapsed().unwrap();
    assert!(drain(&mut core).is_empty());

    core.request_discovery_established().unwrap();
    assert_eq!(drain(&mut core).len(), 1);
}

#[test]
fn reset_for_next_test_clears_protocol_state() {
    let mut config = Config::new(2);
    config.retry_enabled = true;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"a", 0).unwrap();
    core.receive_frame(data(1, 0, 0, false, b"a"), 0).unwrap();
    core.receive_frame(data(1, 2, 0, false, b"c"), 0).unwrap();
    core.reset_for_next_test();
    assert_eq!(core.queued_len(), 0);
    assert_eq!(core.retry_len(), 0);
    core.receive_frame(data(1, 0, 0, false, b"a"), 0).unwrap();
    assert_eq!(delivered_messages(&drain(&mut core)).len(), 1);
}

#[test]
fn out_of_window_gap_is_reported() {
    let mut core = TestCore::new(Config::new(1)).unwrap();
    core.receive_frame(data(2, 20, 0, false, b"x"), 0).unwrap();
    let events = drain(&mut core);
    assert!(events.iter().any(|event| matches!(
        event,
        CoreEvent::Gap {
            origin: 2,
            first_missing: 0,
            count: 20
        }
    )));
    assert_eq!(delivered_messages(&events).len(), 1);

    core.receive_frame(data(2, 21, 0, false, b"y"), 0).unwrap();
    assert_eq!(delivered_messages(&drain(&mut core)).len(), 1);
}

#[test]
fn gap_nacks_are_observability_and_do_not_enable_retry() {
    for strategy in [
        ObservabilityStrategy::Rx,
        ObservabilityStrategy::Tx,
        ObservabilityStrategy::Hybrid,
    ] {
        let mut config = Config::new(2);
        config.strategy = strategy;
        config.retry_enabled = false;
        config.reorder_window = 2;
        let mut receiver = TestCore::new(config).unwrap();
        receiver
            .receive_frame(data(1, 0, 0, false, b"a"), 0)
            .unwrap();
        receiver
            .receive_frame(data(1, 2, 0, false, b"c"), 0)
            .unwrap();
        receiver.poll(2_000_000_000).unwrap();
        assert!(drain(&mut receiver).iter().any(|event| matches!(
            event,
            CoreEvent::Send(Frame::Ack(ack)) if ack.skipped
        )));
    }

    let mut sender = TestCore::new(Config::new(1)).unwrap();
    for payload in [b"a".as_slice(), b"b".as_slice(), b"c".as_slice()] {
        sender.queue_message(payload, 0).unwrap();
    }
    let mut output = [Frame::default(); 3];
    sender.flush(&mut output).unwrap();
    sender
        .receive_frame(
            Frame::Ack(AckFrame {
                receiver: 2,
                origin: 1,
                sequence: 1,
                ok: false,
                late: false,
                skipped: true,
                cumulative: false,
                time_misalign: true,
                has_timestamp: false,
                missed: 1,
                rx_ns: 0,
                flow_control: false,
                free_slots: 0,
                free_bytes: 0,
            }),
            0,
        )
        .unwrap();
    sender.retry_due(1_000_000).unwrap();
    assert!(!drain(&mut sender)
        .iter()
        .any(|event| matches!(event, CoreEvent::Send(Frame::Data(_)))));
    assert_eq!(sender.observability_stats().loss_reports_received, 1);
    assert_eq!(sender.observability_stats().retries_sent, 0);
}

#[test]
fn repeated_permanent_gaps_do_not_fill_pending_storage() {
    let mut core = TestCore::new(Config::new(1)).unwrap();
    let mut delivered = 0;
    for base in (0..10).map(|index| index * 10) {
        for sequence in base + 1..=base + 8 {
            core.receive_frame(data(2, sequence, 0, false, b"x"), 0)
                .unwrap();
        }
        core.receive_frame(data(2, base + 9, 0, false, b"y"), 0)
            .unwrap();
        delivered += delivered_messages(&drain(&mut core)).len();
    }
    assert_eq!(delivered, 10);
}

#[test]
fn discovery_requests_and_conflict_notification() {
    let mut core = TestCore::new(Config::new(1)).unwrap();
    core.request_discovery_id().unwrap();
    core.request_discovery_established().unwrap();
    let events = drain(&mut core);
    assert!(events.iter().any(|event| match event {
        CoreEvent::Send(Frame::Discovery(discovery)) => discovery.id_request,
        _ => false,
    }));
    assert!(events.iter().any(|event| match event {
        CoreEvent::Send(Frame::Discovery(discovery)) => discovery.established,
        _ => false,
    }));

    let discovery = Frame::Discovery(DiscoveryFrame {
        sender: 1,
        established: true,
        conflict: false,
        announce_request: false,
        id_request: false,
        retry_ordinal: 0,
        origin_ns: 0,
    });
    core.receive_frame(discovery, 0).unwrap();
    assert!(drain(&mut core)
        .iter()
        .any(|event| matches!(event, CoreEvent::Error { reason: 8, .. })));
}

#[test]
fn discovery_id_request_from_peer_gets_established_response() {
    // A non-holder never answers a probe for another ID (R6.1 matrix).
    let mut core = TestCore::new(Config::new(1)).unwrap();
    core.receive_frame(
        Frame::Discovery(DiscoveryFrame {
            sender: 2,
            established: false,
            conflict: false,
            announce_request: false,
            id_request: true,
            retry_ordinal: 0,
            origin_ns: 0,
        }),
        0,
    )
    .unwrap();
    let events = drain(&mut core);
    assert!(!events.iter().any(|event| match event {
        CoreEvent::Send(Frame::Discovery(discovery)) => discovery.established,
        _ => false,
    }));
    // The holder answers a probe for its own ID.
    core.receive_frame(
        Frame::Discovery(DiscoveryFrame {
            sender: 1,
            established: false,
            conflict: false,
            announce_request: false,
            id_request: true,
            retry_ordinal: 0,
            origin_ns: 0,
        }),
        0,
    )
    .unwrap();
    let events = drain(&mut core);
    assert!(events.iter().any(|event| match event {
        CoreEvent::Send(Frame::Discovery(discovery)) => {
            discovery.sender == 1 && discovery.established && !discovery.id_request
        }
        _ => false,
    }));
    assert!(!events
        .iter()
        .any(|event| matches!(event, CoreEvent::Error { .. })));
}

// ---------------------------------------------------------------------
// Spec 2026-07: reporting on detection, REQUEST_ACK, reliable watermark,
// flow control (models/PSpec/FlowSafety.p are the normative executor).
// ---------------------------------------------------------------------

fn data_flagged<'a>(sender: u16, sequence: u16, payload: &'a [u8]) -> Frame<'a> {
    Frame::Data(DataFrame {
        sender,
        sequence,
        chunk: 0,
        more: false,
        retry: false,
        retry_ordinal: 0,
        rollover: false,
        time_misalign: false,
        request_ack: true,
        payload,
        crc: crc16_ccitt_false(payload),
        origin_ns: 0,
    })
}

fn encode_bytes(frame: &Frame<'_>) -> Vec<u8> {
    use carrot_core::codec::encode_frame;
    let encoded = encode_frame(frame).unwrap();
    let mut bytes = vec![0u8; encoded.len()];
    encoded.write_to(&mut bytes).unwrap();
    bytes
}

fn skipped_count(events: &[CoreEvent<'_, 64>]) -> usize {
    events.iter().filter(|event| matches!(event, CoreEvent::Send(Frame::Ack(ack)) if ack.skipped)).count()
}

fn cumulative_seqs(events: &[CoreEvent<'_, 64>]) -> Vec<u16> {
    events.iter().filter_map(|event| match event {
        CoreEvent::Send(Frame::Ack(ack)) if ack.cumulative => Some(ack.sequence),
        _ => None,
    }).collect()
}

fn feed<'a>(core: &mut TestCore<'a>, sequence: u16, flagged: bool) -> Vec<CoreEvent<'a, 64>> {
    static PAYLOAD: [u8; 1] = [7];
    let frame = if flagged { data_flagged(1, sequence, &PAYLOAD) } else { data(1, sequence, 0, false, &PAYLOAD) };
    core.receive_frame(frame, 0).unwrap();
    drain(core)
}

#[test]
fn detection_reports_immediately_in_every_strategy() {
    for strategy in [ObservabilityStrategy::Rx, ObservabilityStrategy::Tx, ObservabilityStrategy::Hybrid] {
        let mut config = Config::new(2);
        config.strategy = strategy;
        config.hybrid_ack_interval = 100;
        let mut core = TestCore::new(config).unwrap();
        feed(&mut core, 0, false);
        // Frame 2 arrives over expected=1: the range [1,2) must be reported
        // right away, before any poll and with no gap metric event.
        let events = feed(&mut core, 2, false);
        assert_eq!(skipped_count(&events), 1, "strategy {strategy:?}: report on detection");
        assert!(!events.iter().any(|event| matches!(event, CoreEvent::Gap { .. })),
            "detection must not count as a declaration");
        // The missing frame arrives: resolution is silent, no further report.
        let events = feed(&mut core, 1, false);
        assert_eq!(skipped_count(&events), 0);
        assert_eq!(delivered_messages(&events).len(), 2); // the hole fills and releases the buffered frame
    }
}

#[test]
fn reordering_before_timeout_never_declares() {
    let mut config = Config::new(2);
    config.hybrid_ack_interval = 100;
    let mut core = TestCore::new(config).unwrap();
    feed(&mut core, 0, false);
    let events = feed(&mut core, 2, false); // hole at 1 detected and reported once
    assert_eq!(skipped_count(&events), 1);
    core.poll(10_000_000).unwrap(); // inside REORDER_TIMEOUT
    let events = drain(&mut core);
    assert_eq!(skipped_count(&events), 0);
    feed(&mut core, 1, false); // resolved before the timeout
    core.poll(config.reorder_timeout_us as u64 * 2000).unwrap();
    let events = drain(&mut core);
    assert_eq!(skipped_count(&events), 0, "resolved hole must not declare or re-report");
    assert!(!events.iter().any(|event| matches!(event, CoreEvent::Gap { .. })));
}

#[test]
fn detection_then_timeout_declares_once_with_re_report_bound() {
    let mut config = Config::new(2);
    config.hybrid_ack_interval = 100;
    let mut core = TestCore::new(config).unwrap();
    feed(&mut core, 0, false);
    let events = feed(&mut core, 2, false);
    assert_eq!(skipped_count(&events), 1, "detection report");
    let timeout_ns = config.reorder_timeout_us as u64 * 1_000;
    core.poll(timeout_ns).unwrap();
    let events = drain(&mut core);
    assert!(events.iter().any(|event| matches!(event, CoreEvent::Gap { first_missing: 1, count: 1, .. })),
        "timeout declares the unresolved range");
    assert_eq!(skipped_count(&events), 1, "one re-report at declaration");
    // A third poll inside the next window stays silent.
    core.poll(timeout_ns + timeout_ns / 2).unwrap();
    let events = drain(&mut core);
    assert_eq!(skipped_count(&events), 0);
}

#[test]
fn request_ack_forces_hybrid_watermark_and_rx_frame_ack() {
    let mut config = Config::new(2);
    config.strategy = ObservabilityStrategy::Hybrid;
    config.hybrid_ack_interval = 100;
    let mut core = TestCore::new(config).unwrap();
    assert_eq!(cumulative_seqs(&feed(&mut core, 0, false)), Vec::<u16>::new());
    let acks = cumulative_seqs(&feed(&mut core, 1, true));
    assert_eq!(acks, vec![1], "flagged frame forces the cumulative watermark at once");

    let config = Config::new(2);
    let mut core = TestCore::new(config).unwrap(); // RX strategy
    let events = feed(&mut core, 0, false);
    assert!(!events.iter().any(|event| matches!(event, CoreEvent::Send(Frame::Ack(_)))));
    let events = feed(&mut core, 1, true);
    let acks: Vec<_> = events.iter().filter_map(|event| match event {
        CoreEvent::Send(Frame::Ack(ack)) if !ack.skipped => Some((ack.sequence, ack.cumulative, ack.ok)),
        _ => None,
    }).collect();
    assert_eq!(acks, vec![(1, false, true)], "RX answers a flagged frame once");
}

#[test]
fn reliable_timeout_does_not_release_through_the_watermark() {
    let mut config = Config::new(2);
    config.strategy = ObservabilityStrategy::Hybrid;
    config.retry_enabled = true;
    config.reliable = true;
    config.hybrid_ack_interval = 1;
    let mut core = TestCore::new(config).unwrap();
    assert_eq!(cumulative_seqs(&feed(&mut core, 0, false)), vec![0]);
    assert_eq!(cumulative_seqs(&feed(&mut core, 1, false)), vec![1]);
    let events = feed(&mut core, 3, false);
    assert_eq!(skipped_count(&events), 1, "hole at 2 reported on detection");
    let timeout_ns = config.reorder_timeout_us as u64 * 1_000;
    for at in [timeout_ns, timeout_ns * 2] {
        core.poll(at).unwrap();
        let events = drain(&mut core);
        for seq in cumulative_seqs(&events) {
            assert!(seq < 2, "reliable watermark reached the unresolved hole");
        }
    }
    let events = feed(&mut core, 2, true);
    assert!(cumulative_seqs(&events).iter().all(|seq| *seq >= 2));
    assert!(cumulative_seqs(&events).contains(&3), "recovery releases the watermark");
}

fn ack_frame(receiver: u16, sequence: u16, cumulative: bool) -> Frame<'static> {
    Frame::Ack(AckFrame {
        receiver,
        origin: 1,
        sequence,
        ok: true,
        late: false,
        skipped: false,
        cumulative,
        time_misalign: true,
        has_timestamp: false,
        missed: 0,
        rx_ns: 0,
        flow_control: false,
        free_slots: 0,
        free_bytes: 0,
    })
}

fn ack_with_slots(receiver: u16, sequence: u16, cumulative: bool, slots: u16) -> Frame<'static> {
    Frame::Ack(AckFrame {
        flow_control: true,
        free_slots: slots,
        free_bytes: 1000,
        ..match ack_frame(receiver, sequence, cumulative) {
            Frame::Ack(ack) => ack,
            _ => unreachable!(),
        }
    })
}

#[test]
fn flow_control_advertises_and_clamps_reliable_queueing() {
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Hybrid;
    config.retry_enabled = true;
    config.reliable = true;
    config.retry_window = 64;
    config.queue_capacity = 64;
    config.hybrid_ack_interval = 8;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"a", 0).unwrap();
    core.queue_message(b"b", 0).unwrap();
    let mut out = [Frame::default(); 4];
    core.flush(&mut out).unwrap();
    // Receiver advertises 2 free slots and has received through sequence 0.
    core.receive_frame(ack_with_slots(2, 0, true, 2), 0).unwrap();
    drain(&mut core);
    // One more frame fits (outstanding 1 of 2); the next must be refused.
    core.queue_message(b"c", 0).unwrap();
    assert!(core.queue_message(b"d", 0).is_err());
    // Receiver drains through sequence 2 (outstanding 0) without new headroom.
    core.receive_frame(ack_with_slots(2, 2, true, 2), 0).unwrap();
    drain(&mut core);
    core.queue_message(b"d", 0).unwrap();
    let _ = core.flush(&mut out);
    let _ = core.observability_stats();
}

#[test]
fn flow_control_ignored_without_advertisement_or_reliability() {
    // Reliable sender, receiver never advertises: no clamp within the window.
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Hybrid;
    config.retry_enabled = true;
    config.reliable = true;
    config.retry_window = 64;
    config.queue_capacity = 64;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"a", 0).unwrap();
    let mut out = [Frame::default(); 2];
    core.flush(&mut out).unwrap();
    core.receive_frame(ack_frame(2, 0, true), 0).unwrap();
    drain(&mut core);
    for payload in [b"b", b"c", b"d"] {
        core.queue_message(payload, 0).unwrap();
    }

    // Non-reliable sender ignores advertisements entirely.
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    config.retry_enabled = true;
    config.retry_window = 64;
    config.queue_capacity = 64;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(b"a", 0).unwrap();
    core.flush(&mut out).unwrap();
    core.receive_frame(ack_with_slots(2, 0, false, 0), 0).unwrap();
    drain(&mut core);
    for payload in [b"b", b"c", b"d"] {
        core.queue_message(payload, 0).unwrap();
    }
}

#[test]
fn flow_control_block_codec_roundtrip_and_length_rules() {
    use carrot_core::codec::decode_frame;
    let base = match ack_frame(2, 7, false) { Frame::Ack(ack) => ack, _ => unreachable!() };

    let encoded = encode_bytes(&Frame::Ack(base));
    assert_eq!(encoded.len(), 8);
    assert!(decode_frame(&encoded).is_ok());

    let mut ts_only = base;
    ts_only.has_timestamp = true;
    let encoded = encode_bytes(&Frame::Ack(ts_only));
    assert_eq!(encoded.len(), 16);
    assert!(decode_frame(&encoded).is_ok());

    let mut fc_only = base;
    fc_only.flow_control = true;
    fc_only.free_slots = 3;
    fc_only.free_bytes = 65535;
    let encoded = encode_bytes(&Frame::Ack(fc_only));
    assert_eq!(encoded.len(), 12);
    let (decoded, _) = decode_frame(&encoded).unwrap();
    let Frame::Ack(ack) = decoded else { unreachable!() };
    assert_eq!((ack.free_slots, ack.free_bytes), (3, 65535));

    let mut full = fc_only;
    full.has_timestamp = true;
    let encoded = encode_bytes(&Frame::Ack(full));
    assert_eq!(encoded.len(), 20);
    let (decoded, _) = decode_frame(&encoded).unwrap();
    let Frame::Ack(ack) = decoded else { unreachable!() };
    assert!(ack.has_timestamp && ack.flow_control);

    // Flag/length disagreement must be rejected.
    let truncated = &encoded[..16];
    assert!(decode_frame(truncated).is_err());
    let mut no_fc_block = encode_bytes(&Frame::Ack(fc_only));
    no_fc_block.truncate(11); // flag set, block incomplete
    assert!(decode_frame(&no_fc_block).is_err());
}

fn reliable_hybrid_config(window: usize) -> Config {
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Hybrid;
    config.retry_enabled = true;
    config.reliable = true;
    config.retry_window = window;
    config.retry_period_us = 10_000;
    config
}

fn ack_to(receiver: u16, sequence: u16) -> Frame<'static> {
    Frame::Ack(AckFrame {
        receiver,
        origin: 1,
        sequence,
        ok: true,
        late: false,
        skipped: false,
        cumulative: true,
        time_misalign: true,
        has_timestamp: false,
        missed: 0,
        rx_ns: 0,
        flow_control: false,
        free_slots: 0,
        free_bytes: 0,
    })
}

fn flush_all(core: &mut GeoCore<'_>) -> Vec<u16> {
    let mut output = [Frame::default(); 24];
    let status = core.flush(&mut output).unwrap();
    output[..status.sent]
        .iter()
        .filter_map(|frame| match frame {
            Frame::Data(data) => Some(data.sequence),
            _ => None,
        })
        .collect()
}

fn drain_geo<'c>(core: &mut GeoCore<'c>) -> Vec<CoreEvent<'c, 128>> {
    let mut events = Vec::new();
    while let Some(event) = core.poll_event() {
        events.push(event);
    }
    events
}

type GeoCore<'a> = Core<'a, 24, 2, 24, 128, 512>;

#[test]
fn slow_start_starts_at_floor_and_doubles_on_clean_periods() {
    let mut core = GeoCore::new(reliable_hybrid_config(8)).unwrap();
    // Effective window starts at the floor (window/4 = 2): queue admission is
    // unrestricted, but only the floor's worth of frames egress.
    assert_eq!(core.observability_stats().effective_window, 2);
    for _ in 0..4 {
        core.queue_message(b"aa", 0).unwrap();
    }
    assert_eq!(flush_all(&mut core), vec![0, 1]);
    assert_eq!(flush_all(&mut core), Vec::<u16>::new()); // window exhausted
    // Clean periods (acknowledgement progress, no retransmissions) double.
    core.receive_frame(ack_to(2, 1), 10_000_001).unwrap();
    core.poll(10_000_001).unwrap();
    assert_eq!(core.observability_stats().effective_window, 4);
    assert_eq!(flush_all(&mut core), vec![2, 3]);
    core.receive_frame(ack_to(2, 3), 20_000_002).unwrap();
    core.poll(20_000_002).unwrap();
    assert_eq!(core.observability_stats().effective_window, 8);
    core.receive_frame(ack_to(2, 3), 30_000_003).unwrap();
    core.poll(30_000_003).unwrap();
    assert_eq!(core.observability_stats().effective_window, 8); // saturated
}

#[test]
fn slow_start_halves_after_a_repair_period() {
    let mut core = GeoCore::new(reliable_hybrid_config(16)).unwrap();
    assert_eq!(core.observability_stats().effective_window, 4);
    for _ in 0..4 {
        core.queue_message(b"aa", 0).unwrap();
    }
    flush_all(&mut core);
    core.receive_frame(ack_to(2, 1), 10_000_001).unwrap();
    core.poll(10_000_001).unwrap();
    assert_eq!(core.observability_stats().effective_window, 8);
    // No acknowledgement: the age-driven retransmission marks the period
    // unclean; the next boundary halves back toward the floor.
    core.poll(20_000_002).unwrap();
    assert!(core.observability_stats().retries_sent > 0);
    core.poll(30_000_003).unwrap();
    assert_eq!(core.observability_stats().effective_window, 4);
}

#[test]
fn repair_budget_limits_timeout_retries_per_period_oldest_first() {
    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    config.retry_enabled = true;
    config.retry_window = 16;
    config.retry_period_us = 10_000;
    config.total_retries = 100;
    let mut core = GeoCore::new(config).unwrap();
    for _ in 0..16 {
        core.queue_message(b"aa", 0).unwrap();
    }
    flush_all(&mut core);
    // Period boundary: only budget = window/4 = 4 oldest timeout-repair.
    core.poll(20_000_000).unwrap();
    let sent: Vec<u16> = drain_geo(&mut core)
        .into_iter()
        .filter_map(|event| match event {
            CoreEvent::Send(Frame::Data(frame)) if frame.retry => Some(frame.sequence),
            _ => None,
        })
        .collect();
    assert_eq!(sent, vec![0, 1, 2, 3]);
    // Further polls inside the same period emit no more timeout repairs.
    core.poll(20_000_001).unwrap();
    assert!(!drain_geo(&mut core)
        .into_iter()
        .any(|event| matches!(event, CoreEvent::Send(Frame::Data(frame)) if frame.retry)));
}
