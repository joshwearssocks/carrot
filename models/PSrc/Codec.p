// Pure-P big-endian wire codecs for the abstract Carrot model.
// Timestamp and payload values are bounded by the model's integer representation.

type tDecodeResult = (
  valid: bool,
  crcOk: bool,
  frame: tCarrotFrame,
  consumed: int
);

type tDatagramDecodeResult = (
  valid: bool,
  crcOk: bool,
  badEntries: int,
  datagram: tCarrotDatagram
);

fun CarrotU8(value: int): seq[int] {
  var result: seq[int];
  assert value >= 0 && value <= 255, "u8 value out of range";
  result = default(seq[int]);
  result += (0, value);
  return result;
}

fun CarrotU16(value: int): seq[int] {
  var result: seq[int];
  var high: int;
  var low: int;
  assert value >= 0 && value <= 65535, "u16 value out of range";
  high = value / 256;
  low = value - high * 256;
  result = CarrotU8(high);
  result = CarrotAppendPayload(result, CarrotU8(low));
  return result;
}

fun CarrotU32(value: int): seq[int] {
  var result: seq[int];
  var high: int;
  var low: int;
  assert value >= 0, "u32 value must be nonnegative and representable by the model int";
  high = value / 65536;
  low = value - high * 65536;
  result = CarrotU16(high);
  result = CarrotAppendPayload(result, CarrotU16(low));
  return result;
}

fun CarrotU64(value: int): seq[int] {
  var little: seq[int];
  var result: seq[int];
  var remaining: int;
  var i: int;
  assert value >= 0, "Negative timestamp";
  little = default(seq[int]);
  remaining = value;
  i = 0;
  while (i < 8) {
    little += (sizeof(little), remaining - ((remaining / 256) * 256));
    remaining = remaining / 256;
    i = i + 1;
  }
  result = default(seq[int]);
  i = 0;
  while (i < 8) {
    result += (sizeof(result), little[7 - i]);
    i = i + 1;
  }
  return result;
}

fun CarrotReadU16(bytes: seq[int], offset: int): int {
  return bytes[offset] * 256 + bytes[offset + 1];
}

fun CarrotReadU32(bytes: seq[int], offset: int): int {
  var high: int;
  var low: int;
  high = CarrotReadU16(bytes, offset);
  low = CarrotReadU16(bytes, offset + 2);
  return high * 65536 + low;
}

fun CarrotReadU64(bytes: seq[int], offset: int): int {
  var value: int;
  var i: int;
  value = 0;
  i = 0;
  while (i < 8) {
    value = value * 256 + bytes[offset + i];
    i = i + 1;
  }
  return value;
}

fun CarrotBitSet(value: int, bit: int): bool {
  var divisor: int;
  var i: int;
  var shifted: int;
  divisor = 1;
  i = 0;
  while (i < bit) {
    divisor = divisor * 2;
    i = i + 1;
  }
  shifted = value / divisor;
  return shifted - ((shifted / 2) * 2) == 1;
}

fun CarrotEncodeFrame(frame: tCarrotFrame): seq[int] {
  var result: seq[int];
  var first: int;
  var flags: int;
  var participant: int;
  result = default(seq[int]);

  if (frame.kind == ACK_FRAME) {
    participant = frame.receiver;
  } else {
    participant = frame.sender;
  }
  assert participant >= 0 && participant < 16384, "Participant ID outside 14 bits";
  first = (frame.kind to int) * 16384 + participant;
  result = CarrotU16(first);

  if (frame.kind == DATA_FRAME) {
    flags = 0;
    if (frame.retry) {
      flags = flags + 1;
    }
    if (frame.timeMisalign) {
      flags = flags + 2;
    }
    if (frame.rollover) {
      flags = flags + 4;
    }
    if (frame.more) {
      flags = flags + 8;
    }
    if (frame.requestAck) {
      flags = flags + 16;
    }
    result = CarrotAppendPayload(result, CarrotU16(frame.sequence));
    result = CarrotAppendPayload(result, CarrotU8(flags));
    result = CarrotAppendPayload(result, CarrotU8(frame.retryOrdinal));
    result = CarrotAppendPayload(result, CarrotU16(frame.crc));
    result = CarrotAppendPayload(result, CarrotU64(frame.originNs));
    result = CarrotAppendPayload(result, CarrotU32(sizeof(frame.payload)));
    result = CarrotAppendPayload(result, CarrotU32(frame.chunk));
    result = CarrotAppendPayload(result, frame.payload);
  } else if (frame.kind == ACK_FRAME) {
    assert frame.origin >= 0 && frame.origin < 16384, "Origin ID outside 14 bits";
    flags = 0;
    if (frame.ok) {
      flags = flags + 1;
    }
    if (frame.late) {
      flags = flags + 2;
    }
    if (frame.skipped) {
      flags = flags + 4;
    }
    if (frame.timeMisalign) {
      flags = flags + 8;
    }
    if (frame.hasTimestamp) {
      flags = flags + 16;
    }
    if (frame.cumulative) {
      flags = flags + 32;
    }
    if (frame.flowControl) {
      flags = flags + 64;
    }
    result = CarrotAppendPayload(result, CarrotU16(frame.origin));
    result = CarrotAppendPayload(result, CarrotU16(frame.sequence));
    result = CarrotAppendPayload(result, CarrotU8(flags));
    result = CarrotAppendPayload(result, CarrotU8(frame.missed));
    if (frame.hasTimestamp) {
      result = CarrotAppendPayload(result, CarrotU64(frame.rxNs));
    }
    if (frame.flowControl) {
      // Fixed option order: flow-control block follows the timestamp.
      result = CarrotAppendPayload(result, CarrotU16(frame.freeSlots));
      result = CarrotAppendPayload(result, CarrotU16(frame.freeBytes));
    }
  } else if (frame.kind == DISCOVERY_FRAME) {
    flags = 0;
    if (frame.established) {
      flags = flags + 1;
    }
    if (frame.conflict) {
      flags = flags + 2;
    }
    if (frame.announceRequest) {
      flags = flags + 4;
    }
    if (frame.idRequest) {
      flags = flags + 8;
    }
    // R7: TIME_ANNOUNCE (bit 4) deleted; discovery bits 4..7 reserved.
    result = CarrotAppendPayload(result, CarrotU8(flags));
    result = CarrotAppendPayload(result, CarrotU8(frame.retryOrdinal));
    result = CarrotAppendPayload(result, CarrotU64(frame.originNs));
  }
  return result;
}

fun CarrotDecodeFrame(bytes: seq[int]): tDecodeResult {
  var result: tDecodeResult;
  var frame: tCarrotFrame;
  var first: int;
  var kindValue: int;
  var participant: int;
  var flags: int;
  var sequence: int;
  var crc: int;
  var originNs: int;
  var chunkSize: int;
  var chunk: int;
  var origin: int;
  var missed: int;
  var rxNs: int;
  var retryOrdinal: int;
  var expectedLen: int;
  var offset: int;
  result = (valid = false, crcOk = false, frame = CarrotEmptyFrame(), consumed = 0);
  if (sizeof(bytes) < 2) {
    return result;
  }

  first = CarrotReadU16(bytes, 0);
  kindValue = first / 16384;
  participant = first - kindValue * 16384;
  if (kindValue < 0 || kindValue > 2 || participant >= 16384) {
    return result;
  }
  frame = CarrotEmptyFrame();
  if (kindValue == 0) {
    frame.kind = DATA_FRAME;
    frame.sender = participant;
  } else if (kindValue == 1) {
    frame.kind = ACK_FRAME;
    frame.receiver = participant;
  } else {
    frame.kind = DISCOVERY_FRAME;
    frame.sender = participant;
  }

  if (frame.kind == DATA_FRAME) {
    if (sizeof(bytes) < 24) {
      return result;
    }
    sequence = CarrotReadU16(bytes, 2);
    flags = bytes[4];
    retryOrdinal = bytes[5];
    crc = CarrotReadU16(bytes, 6);
    originNs = CarrotReadU64(bytes, 8);
    chunkSize = CarrotReadU32(bytes, 16);
    chunk = CarrotReadU32(bytes, 20);
    if (flags >= 32 || sizeof(bytes) != 24 + chunkSize) {
      return result;
    }
    frame.sequence = sequence;
    frame.retry = CarrotBitSet(flags, 0);
    frame.timeMisalign = CarrotBitSet(flags, 1);
        frame.rollover = CarrotBitSet(flags, 2);
    frame.more = CarrotBitSet(flags, 3);
    frame.requestAck = CarrotBitSet(flags, 4);
    frame.retryOrdinal = retryOrdinal;
    frame.crc = crc;
    frame.originNs = originNs;
    frame.chunk = chunk;
    frame.payload = CarrotSlicePayload(bytes, 24, chunkSize);
    // R8.2: payload CRC is a semantic check, not an envelope check. The frame
    // decodes structurally; the core counts the CRC failure and never ACKs it.
    result = (valid = true, crcOk = frame.crc == CarrotCrc(frame.payload), frame = frame, consumed = sizeof(bytes));
    return result;
  }

  if (frame.kind == ACK_FRAME) {
    if (sizeof(bytes) < 8 || sizeof(bytes) > 20) {
      return result;
    }
    origin = CarrotReadU16(bytes, 2);
    sequence = CarrotReadU16(bytes, 4);
    flags = bytes[6];
    missed = bytes[7];
    if (origin >= 16384 || flags >= 128) {
      return result;
    }
    frame.origin = origin;
    frame.sequence = sequence;
    frame.ok = CarrotBitSet(flags, 0);
    frame.late = CarrotBitSet(flags, 1);
    frame.skipped = CarrotBitSet(flags, 2);
    frame.timeMisalign = CarrotBitSet(flags, 3);
    frame.hasTimestamp = CarrotBitSet(flags, 4);
    frame.cumulative = CarrotBitSet(flags, 5);
    frame.flowControl = CarrotBitSet(flags, 6);
    frame.missed = missed;
    // Length MUST equal 8 + 8*RX_TIMESTAMP_PRESENT + 4*FLOW_CONTROL_PRESENT.
    expectedLen = 8;
    if (frame.hasTimestamp) {
      expectedLen = expectedLen + 8;
    }
    if (frame.flowControl) {
      expectedLen = expectedLen + 4;
    }
    if (sizeof(bytes) != expectedLen) {
      return result;
    }
    offset = 8;
    if (frame.hasTimestamp) {
      frame.rxNs = CarrotReadU64(bytes, offset);
      offset = offset + 8;
    }
    if (frame.flowControl) {
      frame.freeSlots = CarrotReadU16(bytes, offset);
      frame.freeBytes = CarrotReadU16(bytes, offset + 2);
    }
    if (frame.skipped && frame.cumulative) {
      return result;
    }
    if (frame.skipped && frame.ok) {
      return result;
    }
    result = (valid = true, crcOk = true, frame = frame, consumed = sizeof(bytes));
    return result;
  }

  if (sizeof(bytes) != 12) {
    return result;
  }
  flags = bytes[2];
  retryOrdinal = bytes[3];
  originNs = CarrotReadU64(bytes, 4);
  if (flags >= 16) {
    return result;
  }
  frame.established = CarrotBitSet(flags, 0);
  frame.conflict = CarrotBitSet(flags, 1);
  frame.announceRequest = CarrotBitSet(flags, 2);
  frame.idRequest = CarrotBitSet(flags, 3);
  frame.retryOrdinal = retryOrdinal;
  frame.originNs = originNs;
  result = (valid = true, crcOk = true, frame = frame, consumed = sizeof(bytes));
  return result;
}

fun CarrotEncodeDatagram(datagram: tCarrotDatagram): seq[int] {
  var result: seq[int];
  var encoded: seq[int];
  var i: int;
  if (!datagram.batched) {
    if (sizeof(datagram.frames) != 1) {
      return default(seq[int]);
    }
    return CarrotEncodeFrame(datagram.frames[0]);
  }
  if (sizeof(datagram.frames) == 0) {
    return default(seq[int]);
  }
  result = CarrotU16(17234);
  result = CarrotAppendPayload(result, CarrotU8(1));
  result = CarrotAppendPayload(result, CarrotU8(0));
  result = CarrotAppendPayload(result, CarrotU32(sizeof(datagram.frames)));
  i = 0;
  while (i < sizeof(datagram.frames)) {
    encoded = CarrotEncodeFrame(datagram.frames[i]);
    result = CarrotAppendPayload(result, CarrotU16(sizeof(encoded)));
    result = CarrotAppendPayload(result, encoded);
    i = i + 1;
  }
  return result;
}

fun CarrotDecodeDatagram(bytes: seq[int], batched: bool, mtu: int): tDatagramDecodeResult {
  var result: tDatagramDecodeResult;
  var frameResult: tDecodeResult;
  var datagram: tCarrotDatagram;
  var frames: seq[tCarrotFrame];
  var magic: int;
  var version: int;
  var flags: int;
  var count: int;
  var frameLength: int;
  var offset: int;
  var bad: int;
  var i: int;
  result = (valid = false, crcOk = false, badEntries = 0, datagram = (frames = default(seq[tCarrotFrame]), batched = batched, mtu = mtu));

  if (!batched) {
    frameResult = CarrotDecodeFrame(bytes);
    if (!frameResult.valid) {
      return result;
    }
    datagram = (frames = CarrotSingleton(frameResult.frame), batched = false, mtu = mtu);
    if (CarrotDatagramWireSize(datagram) > mtu) {
      return result;
    }
    return (valid = true, crcOk = frameResult.crcOk, badEntries = 0, datagram = datagram);
  }

  if (sizeof(bytes) < 8) {
    return result;
  }
  magic = CarrotReadU16(bytes, 0);
  version = bytes[2];
  flags = bytes[3];
  count = CarrotReadU32(bytes, 4);
  if (magic != 17234 || version != 1 || flags != 0 || count == 0) {
    return result;
  }
  frames = default(seq[tCarrotFrame]);
  bad = 0;
  offset = 8;
  i = 0;
  while (i < count) {
    if (offset + 2 > sizeof(bytes)) {
      return result;
    }
    frameLength = CarrotReadU16(bytes, offset);
    offset = offset + 2;
    if (frameLength == 0 || offset + frameLength > sizeof(bytes)) {
      // Structural envelope failure: entry length unusable for re-synchronization.
      return result;
    }
    frameResult = CarrotDecodeFrame(CarrotSlicePayload(bytes, offset, frameLength));
    if (!frameResult.valid || frameResult.consumed != frameLength) {
      // R8.2: semantic entry failure. frame_length remains authoritative for
      // skipping; drop this entry, count it, and continue with later entries.
      bad = bad + 1;
    } else {
      frames += (sizeof(frames), frameResult.frame);
    }
    offset = offset + frameLength;
    i = i + 1;
  }
  if (offset != sizeof(bytes)) {
    return result;
  }
  datagram = (frames = frames, batched = true, mtu = mtu);
  if (CarrotDatagramWireSize(datagram) > mtu) {
    return result;
  }
  return (valid = true, crcOk = true, badEntries = bad, datagram = datagram);
}
