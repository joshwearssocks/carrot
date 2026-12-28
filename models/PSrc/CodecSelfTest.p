event eRunCodecSelf;

machine CodecSelfTest {
  start state Init {
    entry {
      send this, eRunCodecSelf;
    }
    on eRunCodecSelf do {
      var payload: seq[int];
      var frame: tCarrotFrame;
      var ack: tCarrotFrame;
      var discovery: tCarrotFrame;
      var bytes: seq[int];
      var decoded: tDecodeResult;
      var datagram: tCarrotDatagram;
      var decodedDatagram: tDatagramDecodeResult;
      var info: tAckInfo;
      var discoveryInfo: tDiscoveryInfo;
      var frames: seq[tCarrotFrame];
      var i: int;

      payload = default(seq[int]);
      i = 0;
      while (i < 9) {
        payload += (sizeof(payload), 49 + i);
        i = i + 1;
      }
      frame = CarrotDataFrame(1, 7, 0, false, false, 0, false, false, payload, 1234);
      bytes = CarrotEncodeFrame(frame);
      announce eCodecTrace, (frames = CarrotSingleton(frame), bytes = bytes, batched = false, mtu = 256);
      assert sizeof(bytes) == 24 + sizeof(payload), "Data frame encoded size mismatch";
      decoded = CarrotDecodeFrame(bytes);
      assert decoded.valid, "Data frame did not decode";
      assert decoded.frame.sequence == 7, "Data sequence changed";
      assert CarrotPayloadEqual(decoded.frame.payload, payload), "Data payload changed";

      bytes[24] = bytes[24] + 1;
      decoded = CarrotDecodeFrame(bytes);
      // R8.2: payload CRC is a semantic check. The entry still decodes
      // structurally so batch parsing can continue; the core counts the
      // failure and never ACKs the frame.
      assert decoded.valid && !decoded.crcOk, "Corrupted payload CRC not flagged";

      info = (receiver = 2, origin = 1, sequence = 7, ok = true, late = false,
        skipped = false, cumulative = false, missed = 0, rxNs = 5678,
        hasTimestamp = true, timeMisalign = false, flowControl = false, freeSlots = 0, freeBytes = 0);
      ack = CarrotAckFrame(info);
      bytes = CarrotEncodeFrame(ack);
      announce eCodecTrace, (frames = CarrotSingleton(ack), bytes = bytes, batched = false, mtu = 256);
      assert sizeof(bytes) == 16, "ACK timestamped size mismatch";
      decoded = CarrotDecodeFrame(bytes);
      assert decoded.valid && decoded.frame.hasTimestamp, "ACK did not decode";
      assert decoded.frame.rxNs == 5678, "ACK timestamp changed";

      discoveryInfo = (sender = 1, established = true, conflict = false,
        announceRequest = false, idRequest = false,
        retryOrdinal = 3, originNs = 1234);
      discovery = CarrotDiscoveryFrame(discoveryInfo);
      bytes = CarrotEncodeFrame(discovery);
      announce eCodecTrace, (frames = CarrotSingleton(discovery), bytes = bytes, batched = false, mtu = 256);
      assert sizeof(bytes) == 12, "Discovery size mismatch";
      decoded = CarrotDecodeFrame(bytes);
      assert decoded.valid && decoded.frame.established, "Discovery did not decode";
      assert decoded.frame.retryOrdinal == 3, "Discovery retry ordinal changed";

      frames = default(seq[tCarrotFrame]);
      frames += (0, frame);
      frames += (1, ack);
      datagram = (frames = frames, batched = true, mtu = 256);
      bytes = CarrotEncodeDatagram(datagram);
      announce eCodecTrace, (frames = frames, bytes = bytes, batched = true, mtu = 256);
      decodedDatagram = CarrotDecodeDatagram(bytes, true, 256);
      assert decodedDatagram.valid, "Batch did not decode";
      assert sizeof(decodedDatagram.datagram.frames) == 2, "Batch frame count changed";

      bytes += (sizeof(bytes), 0);
      decodedDatagram = CarrotDecodeDatagram(bytes, true, 256);
      assert !decodedDatagram.valid, "Trailing batch bytes were accepted";

      bytes = CarrotEncodeFrame(ack);
      bytes[6] = 128;
      decoded = CarrotDecodeFrame(bytes);
      assert !decoded.valid, "Reserved ACK flags were accepted";
      // FLOW_CONTROL_PRESENT without the 4-byte block is a length mismatch.
      bytes = CarrotEncodeFrame(ack);
      bytes[6] = bytes[6] + 64;
      decoded = CarrotDecodeFrame(bytes);
      assert !decoded.valid, "Flow control flag without headroom block accepted";

      info.hasTimestamp = false;
      ack = CarrotAckFrame(info);
      bytes = CarrotEncodeFrame(ack);
      assert sizeof(bytes) == 8, "ACK without timestamp size mismatch";
      decoded = CarrotDecodeFrame(bytes);
      assert decoded.valid && !decoded.frame.hasTimestamp, "ACK without timestamp did not decode";

      bytes = CarrotEncodeFrame(discovery);
      bytes[2] = 32;
      decoded = CarrotDecodeFrame(bytes);
      assert !decoded.valid, "Reserved discovery flags were accepted";
      bytes = CarrotEncodeFrame(frame);
      bytes[4] = 32;
      decoded = CarrotDecodeFrame(bytes);
      assert !decoded.valid, "Reserved data flags were accepted";
      // REQUEST_ACK is data flag bit 4 (defined); bits 5..7 reserved.
      bytes = CarrotEncodeFrame(frame);
      bytes[4] = 16;
      decoded = CarrotDecodeFrame(bytes);
      assert decoded.valid && decoded.frame.requestAck, "REQUEST_ACK did not decode";

      // D4 flow-control option lengths: 12 (FC only) and 20 (timestamp + FC).
      info.flowControl = true;
      info.freeSlots = 3;
      info.freeBytes = 65535;
      info.hasTimestamp = false;
      ack = CarrotAckFrame(info);
      bytes = CarrotEncodeFrame(ack);
      assert sizeof(bytes) == 12, "ACK flow-control-only size mismatch";
      decoded = CarrotDecodeFrame(bytes);
      assert decoded.valid && decoded.frame.flowControl, "Flow control ACK did not decode";
      assert decoded.frame.freeSlots == 3 && decoded.frame.freeBytes == 65535, "Headroom values changed";
      info.hasTimestamp = true;
      ack = CarrotAckFrame(info);
      bytes = CarrotEncodeFrame(ack);
      assert sizeof(bytes) == 20, "ACK timestamp+flow-control size mismatch";
      decoded = CarrotDecodeFrame(bytes);
      assert decoded.valid && decoded.frame.hasTimestamp && decoded.frame.flowControl, "Full ACK did not decode";
      assert decoded.frame.rxNs == 5678 && decoded.frame.freeSlots == 3, "Full ACK fields changed";
      // Truncated 20-byte ACK to 16: has the timestamp length but the FC flag is
      // set, so flags and length disagree and decode must fail.
      bytes = CarrotSlicePayload(bytes, 0, 16);
      decoded = CarrotDecodeFrame(bytes);
      assert !decoded.valid, "Length/flag mismatch on optional ACK fields accepted";

      datagram = (frames = frames, batched = true, mtu = 256);
      bytes = CarrotEncodeDatagram(datagram);
      bytes[2] = 2;
      decodedDatagram = CarrotDecodeDatagram(bytes, true, 256);
      assert !decodedDatagram.valid, "Wrong batch version was accepted";
      bytes = CarrotEncodeDatagram(datagram);
      bytes[4] = 0;
      bytes[5] = 0;
      bytes[6] = 0;
      bytes[7] = 0;
      decodedDatagram = CarrotDecodeDatagram(bytes, true, 256);
      assert !decodedDatagram.valid, "Zero batch count was accepted";
      bytes = CarrotEncodeDatagram(datagram);
      bytes[8] = 0;
      bytes[9] = 0;
      decodedDatagram = CarrotDecodeDatagram(bytes, true, 256);
      assert !decodedDatagram.valid, "Zero frame length was accepted";
      bytes = CarrotEncodeDatagram(datagram);
      decodedDatagram = CarrotDecodeDatagram(bytes, true, 1);
      assert !decodedDatagram.valid, "Oversize batch was accepted";
      goto Done;
    }
  }
  state Done {
  }
}

test tcCodecSelf [main = CodecSelfTest]:
  { CodecSelfTest };
