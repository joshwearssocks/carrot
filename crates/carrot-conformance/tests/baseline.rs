use carrot_conformance::{datagram_to_core, frame_to_core, load_trace, TraceFrame};
use carrot_core::codec::{decode_datagram_into, encode_datagram_into};
use carrot_core::config::{Config, ObservabilityStrategy};
use carrot_core::core::{Core, CoreEvent};
use carrot_core::frame::Frame;

const CODEC: &str = include_str!("../../../models/traces/codec.json");
const RETRY: &str = include_str!("../../../models/traces/retry.json");
const MALFORMED: &str = include_str!("../../../models/traces/malformed.json");
const FANOUT: &str = include_str!("../../../models/traces/fanout3.json");

type TestCore<'a> = Core<'a, 8, 4, 16, 64, 32>;

fn drain<'a>(core: &mut TestCore<'a>) -> Vec<CoreEvent<'a, 64>> {
    let mut events = Vec::new();
    while let Some(event) = core.poll_event() {
        events.push(event);
    }
    events
}

fn data_frame(frame: &TraceFrame) -> carrot_core::frame::DataFrame<'_> {
    match frame_to_core(frame).unwrap() {
        Frame::Data(data) => data,
        _ => panic!("expected data frame"),
    }
}

#[test]
fn all_baselines_deserialize() {
    for (json, scenario) in [
        (CODEC, "tcCodecSelf"),
        (RETRY, "tcRetry"),
        (MALFORMED, "tcMalformedWire"),
        (FANOUT, "tcFanout3"),
    ] {
        let trace = load_trace(json).unwrap();
        assert_eq!(trace.schema_version, "0.1.0");
        assert_eq!(trace.scenario_id, scenario);
        assert!(!trace.events.is_empty());
    }
}

#[test]
fn codec_baseline_matches_rust_codec_byte_for_byte() {
    let trace = load_trace(CODEC).unwrap();
    let datagrams: Vec<_> = trace
        .events
        .iter()
        .filter(|event| event.event == "DATAGRAM")
        .collect();
    assert_eq!(datagrams.len(), 4);

    for event in datagrams {
        let datagram = event.datagram.as_ref().unwrap();
        let wire = datagram.wire_bytes.as_ref().unwrap();
        let expected = datagram_to_core(datagram).unwrap();
        let mut decoded_frames = [Frame::default(), Frame::default()];
        {
            let decoded =
                decode_datagram_into(wire, datagram.batched, datagram.mtu, &mut decoded_frames)
                    .unwrap();
            assert_eq!(decoded.frames.len(), expected.len());
            for (actual, expected) in decoded.frames.iter().zip(expected.iter()) {
                assert_eq!(actual, expected);
            }
        }
        let mut encoded = [0u8; 256];
        let written =
            encode_datagram_into(&expected, datagram.batched, datagram.mtu, &mut encoded).unwrap();
        assert_eq!(&encoded[..written], wire.as_slice());
    }
}

#[test]
fn retry_baseline_matches_core_retry_and_exhaustion() {
    let trace = load_trace(RETRY).unwrap();
    let original_event = trace
        .events
        .iter()
        .find(|event| {
            event.event == "DATAGRAM"
                && event.datagram.as_ref().is_some_and(|datagram| {
                    datagram
                        .frames
                        .iter()
                        .any(|frame| frame.kind == "DATA" && frame.retry == Some(false))
                })
        })
        .unwrap();
    let original = original_event
        .datagram
        .as_ref()
        .unwrap()
        .frames
        .iter()
        .find(|frame| frame.kind == "DATA" && frame.retry == Some(false))
        .unwrap();
    let original = data_frame(original);

    let retry_event = trace
        .events
        .iter()
        .find(|event| event.event == "RETRY" && event.datagram.is_some())
        .unwrap();
    let baseline_retry = retry_event
        .datagram
        .as_ref()
        .unwrap()
        .frames
        .iter()
        .find(|frame| frame.kind == "DATA" && frame.retry == Some(true))
        .unwrap();
    let expected_retry = data_frame(baseline_retry);

    let mut config = Config::new(1);
    config.strategy = ObservabilityStrategy::Tx;
    config.retry_enabled = true;
    config.total_retries = 1;
    config.retry_period_us = 1;
    config.retry_window = 2;
    let mut core = TestCore::new(config).unwrap();
    core.queue_message(original.payload, original.origin_ns)
        .unwrap();
    let mut output = [Frame::default(); 1];
    core.flush(&mut output).unwrap();
    core.retry_due(2000).unwrap();
    let events = drain(&mut core);
    let generated = events
        .iter()
        .find_map(|event| match event {
            CoreEvent::Send(Frame::Data(data)) if data.retry => Some(data),
            _ => None,
        })
        .unwrap();
    assert_eq!(generated.sequence, expected_retry.sequence);
    assert_eq!(generated.payload, expected_retry.payload);
    assert_eq!(generated.crc, expected_retry.crc);
    assert_eq!(generated.origin_ns, expected_retry.origin_ns);
    assert_eq!(generated.retry_ordinal, expected_retry.retry_ordinal);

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
    let baseline_error = trace
        .events
        .iter()
        .find(|event| event.event == "ERROR" && event.sender == Some(1))
        .unwrap();
    assert_eq!(baseline_error.details.as_ref().unwrap()["sequence"], 0);
}

#[test]
fn malformed_baseline_is_rejected_by_rust_decoder() {
    let trace = load_trace(MALFORMED).unwrap();
    let mut rejected = 0;
    for event in trace
        .events
        .iter()
        .filter(|event| event.event == "DATAGRAM")
    {
        let has_target = event
            .details
            .as_ref()
            .and_then(|details| details.get("target"))
            .is_some();
        if !has_target {
            continue;
        }
        let datagram = event.datagram.as_ref().unwrap();
        let wire = datagram.wire_bytes.as_ref().unwrap();
        let mut frames = [Frame::default(), Frame::default()];
        match decode_datagram_into(wire, datagram.batched, datagram.mtu, &mut frames) {
            Err(_) => rejected += 1,
            Ok(decoded) => {
                // R8.2: payload CRC corruption is a per-frame semantic
                // failure handled by the core, not a wire rejection. Any
                // frame accepted here must be data with a mismatched CRC
                // (the baseline reports it as core error reason 1).
                assert!(!decoded.frames.is_empty());
                for frame in decoded.frames {
                    match frame {
                        Frame::Data(data) => {
                            assert_ne!(data.crc, carrot_core::crc16_ccitt_false(data.payload))
                        }
                        _ => panic!("only CRC-corrupt data frames may pass the decoder"),
                    }
                }
            }
        }
    }
    assert!(rejected >= 5);
    let errors = trace
        .events
        .iter()
        .filter(|event| {
            event.event == "ERROR"
                && event
                    .details
                    .as_ref()
                    .is_some_and(|details| details["reason"].as_i64() == Some(12))
        })
        .count();
    assert_eq!(errors, 5);
    // R8.2: the CRC-corrupted baseline frame is reported by the core as
    // reason 1 instead of a parse rejection.
    let crc_errors = trace
        .events
        .iter()
        .filter(|event| {
            event.event == "ERROR"
                && event
                    .details
                    .as_ref()
                    .is_some_and(|details| details["reason"].as_i64() == Some(1))
        })
        .count();
    assert_eq!(crc_errors, 1);
}

#[test]
fn fanout_baseline_has_three_distinct_receivers() {
    let trace = load_trace(FANOUT).unwrap();
    let deliveries: Vec<_> = trace
        .events
        .iter()
        .filter(|event| event.event == "DELIVER")
        .collect();
    assert_eq!(deliveries.len(), 3);
    let mut receivers: Vec<u16> = deliveries
        .iter()
        .map(|event| event.receiver.unwrap())
        .collect();
    receivers.sort_unstable();
    assert_eq!(receivers, [2, 3, 4]);
    for event in deliveries {
        assert_eq!(event.sender, Some(1));
        assert_eq!(event.details.as_ref().unwrap()["firstSequence"], 0);
        assert_eq!(event.details.as_ref().unwrap()["complete"], true);
    }
}
