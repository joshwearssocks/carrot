// Language-neutral safety monitors for the abstract Carrot model.
spec CarrotSafety observes eDelivered, eDatagramSent, eGapDetected, eFrameError, eAckSent, eDiscoverySent, eLatencySample, eSlotReset {
  var delivered: map[int, map[int, set[int]]];
  var originals: map[int, tCarrotFrame];
  var latest: map[int, tCarrotFrame];

  start state Init {
    // R5: a slot reset starts a new instance for one origin; its sequence numbers
    // legitimately restart, so the no-redelivery key is cleared for that pair only.
    on eSlotReset do (reset: (origin: int, receiver: int, expected: int, epochBit: bool)) {
      if (reset.origin in delivered && reset.receiver in delivered[reset.origin]) {
        delivered[reset.origin] -= (reset.receiver);
      }
    }

    on eDelivered do (message: tCarrotMessage) {
      if (!(message.sender in delivered)) {
        delivered[message.sender] = default(map[int, set[int]]);
      }
      if (!(message.receiver in delivered[message.sender])) {
        delivered[message.sender][message.receiver] = default(set[int]);
      }
      assert !(message.firstSequence in delivered[message.sender][message.receiver]),
        "A message was delivered more than once to the same receiver";
      delivered[message.sender][message.receiver] += (message.firstSequence);
      assert message.complete, "An incomplete message was delivered as complete";
    }

    on eDatagramSent do (datagram: tCarrotDatagram) {
      var i: int;
      var frame: tCarrotFrame;
      var key: int;
      var original: tCarrotFrame;
      var previous: tCarrotFrame;
      assert sizeof(datagram.frames) > 0, "Empty UDP datagram";
      assert CarrotDatagramWireSize(datagram) >= 0, "Invalid unbatched datagram";
      assert CarrotDatagramWireSize(datagram) <= datagram.mtu, "UDP MTU exceeded";

      i = 0;
      while (i < sizeof(datagram.frames)) {
        frame = datagram.frames[i];
        if (frame.kind == DATA_FRAME) {
          key = frame.sender * 65536 + frame.sequence;
          if (!frame.retry) {
            originals[key] = frame;
            latest[key] = frame;
          } else {
            assert key in originals, "Retry has no original frame";
            assert key in latest, "Retry has no predecessor";
            original = originals[key];
            previous = latest[key];
            assert frame.sender == original.sender, "Retry changed sender";
            assert frame.sequence == original.sequence, "Retry changed sequence";
            assert frame.chunk == original.chunk, "Retry changed chunk";
            assert frame.more == original.more, "Retry changed MORE flag";
            assert frame.originNs == original.originNs, "Retry changed origin timestamp";
            assert frame.crc == original.crc, "Retry changed payload CRC";
            assert CarrotPayloadEqual(frame.payload, original.payload), "Retry changed payload";
            if (previous.retryOrdinal == 255) {
              assert frame.retryOrdinal == 0, "Retry ordinal did not wrap";
            } else {
              assert frame.retryOrdinal == previous.retryOrdinal + 1, "Retry ordinal did not advance";
            }
            latest[key] = frame;
          }
        }
        i = i + 1;
      }
    }

    on eGapDetected do (gap: tGap) {
      assert gap.count > 0, "A gap report must contain at least one missing frame";
    }

    on eFrameError do (error: tFrameError) {
      assert error.reason >= 0, "Invalid frame-error reason";
    }

    on eAckSent do (frame: tCarrotFrame) {
      assert frame.kind == ACK_FRAME, "Non-ACK frame announced as an ACK";
      if (frame.skipped) {
        assert frame.missed > 0, "Empty loss report";
        assert !frame.ok, "Loss report marked RX_OK";
        assert !frame.cumulative, "Loss report marked cumulative";
      }
      if (frame.cumulative) {
        assert !frame.skipped, "Cumulative ACK marked as a loss report";
        // R4: a duplicate/late-triggered watermark ACK is honest without a
        // per-frame OK bit; only frame ACKs must assert RX_OK.
      } else if (frame.ok || frame.late || frame.skipped) {
      } else {
        assert false, "Frame ACK without RX_OK, late, or loss markers";
      }
    }

    on eDiscoverySent do (frame: tCarrotFrame) {
      assert frame.kind == DISCOVERY_FRAME, "Non-discovery frame announced as discovery";
    }

    on eLatencySample do (sample: tLatencySample) {
      if (!sample.clockSync) {
        assert !sample.valid, "Latency sample is valid without clock synchronization";
      }
      if (sample.valid) {
        assert sample.value >= 0, "Negative latency sample";
      } else {
        assert sample.value == -1, "Invalid latency sample must use sentinel -1";
      }
    }
  }
}
