// Language-neutral protocol values and pure-P helper functions.
// The model uses bounded abstract payloads; it does not depend on Rust or other target code.

enum tFrameKind { DATA_FRAME, ACK_FRAME, DISCOVERY_FRAME }
enum tStrategy { RX_STRATEGY, TX_STRATEGY, HYBRID_STRATEGY }
enum tStalePolicy { DROP_POLICY, ALL_POLICY, LATEST_POLICY }
enum tIdState { ID_CANDIDATE, ID_ESTABLISHED, ID_CONFLICT_STATE }

type tCarrotFrame = (
  kind: tFrameKind,
  sender: int,
  sequence: int,
  chunk: int,
  more: bool,
  retry: bool,
  retryOrdinal: int,
  rollover: bool,
  timeMisalign: bool,
  payload: seq[int],
  crc: int,
  originNs: int,
  receiver: int,
  origin: int,
  ok: bool,
  late: bool,
  skipped: bool,
  cumulative: bool,
  hasTimestamp: bool,
  missed: int,
  rxNs: int,
  established: bool,
  conflict: bool,
  announceRequest: bool,
  idRequest: bool,
  // REQUEST_ACK data flag (spec 5.2): receiver must acknowledge immediately.
  requestAck: bool,
  // FLOW_CONTROL_PRESENT ack option (spec 6.1/6.4): headroom block fields.
  flowControl: bool,
  freeSlots: int,
  freeBytes: int
);

type tAckInfo = (
  receiver: int,
  origin: int,
  sequence: int,
  ok: bool,
  late: bool,
  skipped: bool,
  cumulative: bool,
  missed: int,
  rxNs: int,
  hasTimestamp: bool,
  timeMisalign: bool,
  flowControl: bool,
  freeSlots: int,
  freeBytes: int
);

type tDiscoveryInfo = (
  sender: int,
  established: bool,
  conflict: bool,
  announceRequest: bool,
  idRequest: bool,
  retryOrdinal: int,
  originNs: int
);

type tCarrotConfig = (
  id: int,
  strategy: tStrategy,
  stalePolicy: tStalePolicy,
  latencyDeadlineUs: int,
  retryPeriodUs: int,
  totalRetries: int,
  hybridAckInterval: int,
  retryWindow: int,
  reorderWindow: int,
  reorderTimeoutUs: int,
  messageTimeoutUs: int,
  clockSync: bool,
  latencyMetrics: bool,
  maxFrameSize: int,
  queueCapacity: int,
  reassemblyBufferSize: int,
  retryEnabled: bool,
  reliable: bool,
  initialSequence: int,
  initialWrapped: bool,
  dynamicDiscovery: bool,
  discoveryWindowUs: int,
  discoveryAnnouncePeriodUs: int,
  discoveryRetryPeriodUs: int,
  discoveryMaxRetries: int,
  discoveryBackoffMinUs: int,
  discoveryBackoffMaxUs: int,
  nackReportDelayUs: int,
  nackDelayDeadlinePct: int,
  historyOverride: int,
  receiverLivenessTimeoutUs: int,
  flowControlAdvertise: bool
);

type tCarrotDatagram = (
  frames: seq[tCarrotFrame],
  batched: bool,
  mtu: int
);

type tSendRequest = (
  frames: seq[tCarrotFrame],
  destination: machine,
  broadcast: bool,
  sender: int
);

type tWireDatagram = (
  bytes: seq[int],
  batched: bool,
  mtu: int
);

type tSendResult = (
  sentCount: int,
  remaining: seq[tCarrotFrame]
);

type tCodecTrace = (
  frames: seq[tCarrotFrame],
  bytes: seq[int],
  batched: bool,
  mtu: int
);

type tGap = (
  origin: int,
  firstMissing: int,
  count: int
);

type tFrameError = (
  origin: int,
  reason: int
);

type tCarrotMessage = (
  sender: int,
  receiver: int,
  firstSequence: int,
  lastSequence: int,
  payload: seq[int],
  originNs: int,
  complete: bool
);

type tLatencySample = (
  valid: bool,
  value: int,
  clockSync: bool
);

type tRetryExhausted = (
  sender: int,
  sequence: int
);

event eQueueMessage: (payload: seq[int], originNs: int);
// Queue with REQUEST_ACK (spec 5.2): the message's frames carry the flag.
event eQueueMessageAcked: (payload: seq[int], originNs: int);
event eQueueMessageNow: seq[int];
event eFlush;
event eSendFrames: tSendRequest;
event eSendAck: tCarrotFrame;
event eDatagram: tCarrotDatagram;
event eWireDatagram: tWireDatagram;
event eFrame: tCarrotFrame;
event eDelivered: tCarrotMessage;
event eFrameDelivered: tCarrotFrame;
event eGapDetected: tGap;
event eAckSent: tCarrotFrame;
event eDatagramSent: tCarrotDatagram;
event eRetryDue: int;
event eHybridFlush;
event eClockTick: int;
event eMessageTimeout: int;
event eReorderTimeout: int;
event eDiscoveryWindowElapsed: int;
event eRegisterNode: (id: int, node: machine);
event eUnregisterNode: int;
event eSetObserver: (observer: machine, expected: int);
event eTransportReady;
event eWatchAck: (observer: machine, origin: int);
event eAckRouted;
event eSetPartial: (enabled: bool, after: int);
event eSendResult: tSendResult;
event eFrameError: tFrameError;
event eLateDropped: tCarrotMessage;
event eRetryExhausted: tRetryExhausted;
event eDiscoverySent: tCarrotFrame;
event eLatencySample: tLatencySample;
event eExpectDeliveries: int;
event eExpectReleases: int;

// D5/D6/D7 geometry model (repair pacing, window slow-start, receiver buffer
// capacity). eBufDrop announces a forced drop burst at the modeled kernel
// receive buffer; eRepairPeriod summarizes one retry period of timeout-driven
// repairs; eWindowUpdate announces effective-window transitions.
event eBufDrop: (dest: int, origin: int);
event eRepairPeriod: (origin: int, repairs: int, budget: int);
event eWindowUpdate: (origin: int, effective: int, floorBound: int, cap: int);
event eSetBuffers: int;
event eBufferIn: (wire: tWireDatagram, origin: int);
// Deterministic phase synchronization: the transport acknowledges a probe
// strictly after processing all earlier test-machine commands (per-pair FIFO).
event eTransportProbe: machine;
event eTransportProbeAck;

event eSetStall: (dest: int, stalled: bool);
event eDrainBuffers: (dest: int, credit: int);
event eCodecTrace: tCodecTrace;

// Resolution-model events (SPEC_REVIEW R1-R10).
// R2: unified poll(now) entry point absorbing retry/reorder/gap/discovery timers.
event ePoll: int;
// R6.5: application-driven re-ID, legal only at quiescence.
event eChangeId: int;
// R6 + addendum: ID-safety conflict detection event (never a silent drop).
event eIdConflict: (id: int, peer: int, reason: int);
// R6.2: presence-by-events; one event per observed discovery frame.
event eDiscoveryObserved: tDiscoveryInfo;
// R1/R10.2: sender released a retained frame (all tracked receivers acknowledged).
event eFrameReleased: (sender: int, sequence: int);
// R1 open question 2: tracked receiver stopped feeding back.
event eReceiverStale: (receiver: int, sinceNs: int);
// R4/R8: CRC-invalid frame observed (never ACKed).
event eBadFrameSeen: (origin: int, sequence: int);
// R5: receiver reset all slot state for an origin (atomic, per-origin).
event eSlotReset: (origin: int, receiver: int, expected: int, epochBit: bool);
// D4: a reliable sender processed a receiver headroom advertisement.
event eFlowAdvertised: (receiver: int, freeSlots: int, freeBytes: int);
// Generic scenario-end marker for negative monitors.
event eScenarioEnd: int;
// Scenario checkpoint; monitors assert the carried expected value holds here.
event eMarker: int;

fun CarrotEmptyFrame(): tCarrotFrame {
  var frame: tCarrotFrame;
  frame = default(tCarrotFrame);
  return frame;
}

fun CarrotDataFrame(
  sender: int,
  sequence: int,
  chunk: int,
  more: bool,
  isRetry: bool,
  retryOrdinal: int,
  rollover: bool,
  timeMisalign: bool,
  payload: seq[int],
  originNs: int
): tCarrotFrame {
  var frame: tCarrotFrame;
  frame = CarrotEmptyFrame();
  frame.kind = DATA_FRAME;
  frame.sender = sender;
  frame.sequence = sequence;
  frame.chunk = chunk;
  frame.more = more;
  frame.retry = isRetry;
  frame.retryOrdinal = retryOrdinal;
  frame.rollover = rollover;
  frame.timeMisalign = timeMisalign;
  frame.payload = payload;
  frame.crc = CarrotCrc(payload);
  frame.originNs = originNs;
  return frame;
}

fun CarrotAckFrame(info: tAckInfo): tCarrotFrame {
  var frame: tCarrotFrame;
  frame = CarrotEmptyFrame();
  frame.kind = ACK_FRAME;
  frame.receiver = info.receiver;
  frame.origin = info.origin;
  frame.sequence = info.sequence;
  frame.ok = info.ok;
  frame.late = info.late;
  frame.skipped = info.skipped;
  frame.cumulative = info.cumulative;
  frame.missed = info.missed;
  frame.rxNs = info.rxNs;
  frame.hasTimestamp = info.hasTimestamp;
  frame.timeMisalign = info.timeMisalign;
  frame.flowControl = info.flowControl;
  frame.freeSlots = info.freeSlots;
  frame.freeBytes = info.freeBytes;
  return frame;
}

fun CarrotDiscoveryFrame(info: tDiscoveryInfo): tCarrotFrame {
  var frame: tCarrotFrame;
  frame = CarrotEmptyFrame();
  frame.kind = DISCOVERY_FRAME;
  frame.sender = info.sender;
  frame.established = info.established;
  frame.conflict = info.conflict;
  frame.announceRequest = info.announceRequest;
  frame.idRequest = info.idRequest;
  frame.retryOrdinal = info.retryOrdinal;
  frame.originNs = info.originNs;
  return frame;
}

fun CarrotNextSequence(sequence: int): int {
  if (sequence == 65535) {
    return 0;
  }
  return sequence + 1;
}

fun CarrotSequenceDistance(startSequence: int, endSequence: int): int {
  if (endSequence >= startSequence) {
    return endSequence - startSequence;
  }
  return endSequence + 65536 - startSequence;
}

fun CarrotSeqOlderOrEqual(candidate: int, reference: int): bool {
  if (candidate == reference) {
    return true;
  }
  return CarrotSequenceDistance(candidate, reference) < 32768;
}

// Arithmetic XOR for bounded 16-bit values. P does not require host bitwise operators.
fun CarrotXor(a: int, b: int): int {
  var result: int;
  var place: int;
  var aBit: int;
  var bBit: int;
  result = 0;
  place = 1;
  while (place <= 32768) {
    aBit = a - ((a / 2) * 2);
    bBit = b - ((b / 2) * 2);
    if (aBit != bBit) {
      result = result + place;
    }
    a = a / 2;
    b = b / 2;
    place = place * 2;
  }
  return result;
}

// CRC-16/CCITT-FALSE, implemented with bounded arithmetic for model checking.
fun CarrotCrc(payload: seq[int]): int {
  var crc: int;
  var i: int;
  var bit: int;
  crc = 65535;
  i = 0;
  while (i < sizeof(payload)) {
    crc = CarrotXor(crc, payload[i] * 256);
    bit = 0;
    while (bit < 8) {
      if (crc >= 32768) {
        crc = crc * 2;
        if (crc >= 65536) {
          crc = crc - 65536;
        }
        crc = CarrotXor(crc, 4129);
      } else {
        crc = crc * 2;
      }
      bit = bit + 1;
    }
    i = i + 1;
  }
  return crc;
}

fun CarrotFrameWireSize(frame: tCarrotFrame): int {
  var total: int;
  if (frame.kind == DATA_FRAME) {
    return 24 + sizeof(frame.payload);
  }
  if (frame.kind == ACK_FRAME) {
    // 8 base + optional 8-byte timestamp + optional 4-byte flow-control block.
    total = 8;
    if (frame.hasTimestamp) {
      total = total + 8;
    }
    if (frame.flowControl) {
      total = total + 4;
    }
    return total;
  }
  if (frame.kind == DISCOVERY_FRAME) {
    return 12;
  }
  return -1;
}

fun CarrotDatagramWireSize(datagram: tCarrotDatagram): int {
  var total: int;
  var i: int;
  if (!datagram.batched) {
    if (sizeof(datagram.frames) == 1) {
      return CarrotFrameWireSize(datagram.frames[0]);
    }
    return -1;
  }
  total = 8;
  i = 0;
  while (i < sizeof(datagram.frames)) {
    total = total + 2 + CarrotFrameWireSize(datagram.frames[i]);
    i = i + 1;
  }
  return total;
}

fun CarrotDatagramHasRetry(datagram: tCarrotDatagram): bool {
  var i: int;
  i = 0;
  while (i < sizeof(datagram.frames)) {
    if (datagram.frames[i].retry) {
      return true;
    }
    i = i + 1;
  }
  return false;
}

fun CarrotSlicePayload(payload: seq[int], offset: int, length: int): seq[int] {
  var result: seq[int];
  var i: int;
  result = default(seq[int]);
  i = 0;
  while (i < length) {
    result += (sizeof(result), payload[offset + i]);
    i = i + 1;
  }
  return result;
}

fun CarrotAppendPayload(left: seq[int], right: seq[int]): seq[int] {
  var result: seq[int];
  var i: int;
  result = left;
  i = 0;
  while (i < sizeof(right)) {
    result += (sizeof(result), right[i]);
    i = i + 1;
  }
  return result;
}

fun CarrotMakeRetry(frame: tCarrotFrame): tCarrotFrame {
  var retry: tCarrotFrame;
  retry = frame;
  retry.retry = true;
  if (frame.retryOrdinal == 255) {
    retry.retryOrdinal = 0;
  } else {
    retry.retryOrdinal = frame.retryOrdinal + 1;
  }
  return retry;
}

fun CarrotPreviousSequence(sequence: int): int {
  if (sequence == 0) {
    return 65535;
  }
  return sequence - 1;
}

fun CarrotSliceFrames(frames: seq[tCarrotFrame], offset: int, length: int): seq[tCarrotFrame] {
  var result: seq[tCarrotFrame];
  var i: int;
  result = default(seq[tCarrotFrame]);
  i = 0;
  while (i < length) {
    result += (sizeof(result), frames[offset + i]);
    i = i + 1;
  }
  return result;
}

fun CarrotSingleton(frame: tCarrotFrame): seq[tCarrotFrame] {
  var result: seq[tCarrotFrame];
  result = default(seq[tCarrotFrame]);
  result += (0, frame);
  return result;
}

fun CarrotPayloadEqual(left: seq[int], right: seq[int]): bool {
  var i: int;
  if (sizeof(left) != sizeof(right)) {
    return false;
  }
  i = 0;
  while (i < sizeof(left)) {
    if (left[i] != right[i]) {
      return false;
    }
    i = i + 1;
  }
  return true;
}

fun CarrotDefaultConfig(id: int): tCarrotConfig {
  var config: tCarrotConfig;
  config = default(tCarrotConfig);
  config.id = id;
  config.strategy = RX_STRATEGY;
  config.stalePolicy = DROP_POLICY;
  config.latencyDeadlineUs = 1000000;
  config.retryPeriodUs = 10000;
  config.totalRetries = 3;
  config.hybridAckInterval = 8;
  config.retryWindow = 8;
  config.reorderWindow = 8;
  config.reorderTimeoutUs = 50000;
  config.messageTimeoutUs = 1000000;
  config.clockSync = false;
  config.latencyMetrics = false;
  config.maxFrameSize = 1472;
  config.queueCapacity = 16;
  config.reassemblyBufferSize = 4096;
  config.retryEnabled = false;
  config.reliable = false;
  config.initialSequence = 0;
  config.initialWrapped = false;
  config.dynamicDiscovery = false;
  config.discoveryWindowUs = 1000000;
  config.discoveryAnnouncePeriodUs = 1000000;
  config.discoveryRetryPeriodUs = 200000;
  config.discoveryMaxRetries = 2;
  config.discoveryBackoffMinUs = 100000;
  config.discoveryBackoffMaxUs = 900000;
  // R2 holdoff: default 0 in the model so baseline scenarios keep immediate
  // reporting; holdoff scenarios opt in explicitly (spec default is 100 us).
  config.nackReportDelayUs = 0;
  config.nackDelayDeadlinePct = 10;
  // R4: 0 = computed minimum RETRY_WINDOW + REORDER_WINDOW + margin.
  config.historyOverride = 0;
  config.receiverLivenessTimeoutUs = 0;
  config.flowControlAdvertise = false;
  return config;
}

fun CarrotDatagramHasData(datagram: tCarrotDatagram): bool {
  var i: int;
  i = 0;
  while (i < sizeof(datagram.frames)) {
    if (datagram.frames[i].kind == DATA_FRAME) {
      return true;
    }
    i = i + 1;
  }
  return false;
}

fun CarrotSliceWire(wires: seq[tWireDatagram], offset: int, length: int): seq[tWireDatagram] {
  var result: seq[tWireDatagram];
  var i: int;
  i = 0;
  while (i < length) {
    result += (sizeof(result), wires[offset + i]);
    i = i + 1;
  }
  return result;
}
