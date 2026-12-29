// Comprehensive abstract Carrot core node model.
// Time is represented in nanoseconds; configuration durations are converted from us.
//
// Implements SPEC_REVIEW resolutions R1-R10 (agreed 2026-02-07):
//   R1 per-receiver release accounting (reliable mode), receiver liveness event
//   R2 unified poll(now); gap declared only on window overflow or reorder timeout;
//      NACK holdoff (RX strategy); declare-and-advance for fragments; re-declaration
//      at most once per REORDER_TIMEOUT, cancelled by a covering retransmission
//   R3 one fast retransmit per frame, then a strict RETRY_PERIOD floor
//   R4 half-space never-deliver rule; release-assist ACKs per strategy
//   R5 sticky epoch bit, 1->0 slot reset, K=2 consecutive-run rule, per-origin slots
//   R6 strict discovery arbiter, presence events, backoff rebind, change_id at
//      quiescence, same-ID conflict event (never silent drop)
//   R7 no time mutation from received frames (TIME_ANNOUNCE deleted)
//   R8 per-entry batch isolation with structural/semantic split (with Codec.p)
//   R9 Queued->Sent state; retry timers start at first flush; queued never eligible
//   R10.7 combined window arithmetic constraint
//
// Spec 2026-07 (immediate-nack-and-request-ack, spec 5.2/6.1/6.4/7.1/7.5):
//   D1 gap reporting on detection: a forward-jump arrival reports [expected, seq)
//      immediately under every strategy (RX behind holdoff); resolution by arrival
//      cancels unfired reports; pure reordering never declares; declaration keeps
//      the shared re-report bound.
//   D2 REQUEST_ACK data flag: accepted flagged frames bypass strategy batching.
//   D3 reliable preset never abandons through the watermark: timeout declaration
//      does not advance expected under reliable; overflow branch is unchanged.
//   D4 FLOW_CONTROL_PRESENT ack option: receivers advertise free reorder slots
//      and free reassembly bytes (256-byte units); reliable senders clamp
//      unacknowledged outstanding to the minimum advertised headroom; absent
//      advertisement is unconstrained; non-reliable senders ignore it.
machine CoreNode {
  var id: int;
  var config: tCarrotConfig;
  var transport: machine;
  var nextSequence: int;
  var sequenceWrapped: bool;
  var nowNs: int;
  var queue: seq[tCarrotFrame];
  var retryFrames: map[int, tCarrotFrame];
  var retryCounts: map[int, int];
  var lastSent: map[int, int];
  var retryRequested: map[int, bool];
  var frameSent: map[int, bool];
  var ackReceived: int;
  var lossReportsReceived: int;
  var retriesSent: int;
  var retryExhausted: int;
  var retryEvicted: int;
  // D5/D6: repair pacing budget counter and reliable window slow-start state.
  var effectiveWindow: int;
  var periodStartNs: int;
  var periodRepairs: int;
  var periodAckBase: int;
  var periodTimeoutRepairs: int;
  var framesQueued: int;
  var framesAcked: int;
  var expected: map[int, int];
  var pending: map[int, map[int, tCarrotFrame]];
  var delivered: map[int, seq[int]];
  var lateDelivered: map[int, seq[int]];
  var assemblyActive: map[int, bool];
  var assemblyChunk: map[int, int];
  var assemblyPayload: map[int, seq[int]];
  var assemblyOrigin: map[int, int];
  var assemblyFirst: map[int, int];
  var hybridCount: map[int, int];
  var latestDelivered: map[int, int];
  var latencyCount: int;
  var latencySum: int;
  var latencyMin: int;
  var latencyMax: int;
  var invalidLatencyCount: int;
  var idState: tIdState;
  var discoveryRetry: int;
  var lastEstablishedAnnouncementNs: int;
  var establishedAnnouncementSent: bool;
  var conflictDue: int;
  // R5 session identity: receiver state is (epoch_bit, expected) per origin.
  var epochKnown: map[int, bool];
  var epochBit: map[int, bool];
  var backwardRun: map[int, int];
  // R2 gap declaration bookkeeping per origin.
  var gapOpen: map[int, bool];
  var gapFirst: map[int, int];
  var gapCount: map[int, int];
  var gapReportedNs: map[int, int];
  var holdoffDue: map[int, int];
  var pendingHoleSince: map[int, int];
  var holeDeclared: map[int, bool];
  var gapAdvanced: map[int, bool];
  // D4 advertised receiver headroom (reliable senders only).
  var advSlots: map[int, int];
  var advBytes: map[int, int];
  var unackedBytes: int;
  // R1 per-receiver accounting (sender side, reliable mode).
  var rxTracked: seq[int];
  var rxAcked: map[int, map[int, bool]];
  var rxLastSeen: map[int, int];
  var rxStaleAnnounced: map[int, bool];

  start state Init {
    entry(input: (config: tCarrotConfig, transport: machine)) {
      config = input.config;
      id = config.id;
      assert config.retryWindow > 0 && config.retryWindow < 32768, "Invalid retry window";
      assert config.reorderWindow > 0 && config.reorderWindow < 32768, "Invalid reorder window";
      // R10.7: sender retention + receiver reorder span must stay in one half-space.
      assert config.retryWindow + config.reorderWindow < 32768,
        "Combined retry+reorder windows exceed half the sequence space";
      assert config.hybridAckInterval > 0, "Hybrid ACK interval must be positive";
      assert config.maxFrameSize > 24, "Data header exceeds maximum frame size";
      assert config.queueCapacity > 0, "Queue capacity must be positive";
      assert config.reassemblyBufferSize >= 0, "Invalid reassembly buffer size";
      assert !config.reliable || (config.strategy != RX_STRATEGY && config.retryEnabled), "Reliable requires TX/hybrid and retry";
      assert config.nackDelayDeadlinePct >= 0 && config.nackDelayDeadlinePct <= 100, "Invalid NACK delay fraction";
      transport = input.transport;
      send transport, eRegisterNode, (id = id, node = this);
      nextSequence = config.initialSequence;
      sequenceWrapped = config.initialWrapped;
      nowNs = 0;
      ackReceived = 0;
      lossReportsReceived = 0;
      retriesSent = 0;
      retryExhausted = 0;
      retryEvicted = 0;
      framesQueued = 0;
      framesAcked = 0;
      periodStartNs = 0;
      periodRepairs = 0;
      periodAckBase = 0;
      periodTimeoutRepairs = 0;
      effectiveWindow = (config.retryWindow / 4);
      if (effectiveWindow < 1) {
        effectiveWindow = 1;
      }
      latencyCount = 0;
      latencySum = 0;
      latencyMin = 0;
      latencyMax = 0;
      invalidLatencyCount = 0;
      discoveryRetry = 0;
      lastEstablishedAnnouncementNs = 0;
      establishedAnnouncementSent = false;
      conflictDue = -1;
      assert config.discoveryWindowUs > 0, "Discovery window must be positive";
      assert config.discoveryAnnouncePeriodUs >= 0, "Invalid discovery announcement period";
      assert config.discoveryBackoffMinUs <= config.discoveryBackoffMaxUs, "Invalid discovery backoff range";
      if (config.dynamicDiscovery) {
        idState = ID_CANDIDATE;
        SendDiscovery(1);
      } else {
        idState = ID_ESTABLISHED;
        SendDiscovery(0);
      }
      goto Ready;
    }
  }

  state Ready {
    on eQueueMessage do (request: (payload: seq[int], originNs: int)) {
      QueueMessage(request.payload, request.originNs, false);
    }

    on eQueueMessageAcked do (request: (payload: seq[int], originNs: int)) {
      QueueMessage(request.payload, request.originNs, true);
    }

    on eQueueMessageNow do (payload: seq[int]) {
      QueueMessage(payload, nowNs, false);
    }

    on eFlush do {
      // D6: slow-start gates EGRESS, not application admission. Queued frames
      // stay in storage (like a TCP socket buffer) until the effective window
      // has room for sent-but-unacknowledged data.
      var allow: int;
      var batch: seq[tCarrotFrame];
      var sentUnacked: int;
      var keys2: seq[int];
      var i: int;
      allow = sizeof(queue);
      if (config.reliable && RetryEnabled()) {
        sentUnacked = 0;
        keys2 = keys(retryFrames);
        i = 0;
        while (i < sizeof(keys2)) {
          if (frameSent[keys2[i]]) {
            sentUnacked = sentUnacked + 1;
          }
          i = i + 1;
        }
        if (effectiveWindow > sentUnacked) {
          allow = effectiveWindow - sentUnacked;
        } else {
          allow = 0;
        }
        if (allow > sizeof(queue)) {
          allow = sizeof(queue);
        }
      }
      i = 0;
      while (i < allow) {
        batch += (sizeof(batch), queue[i]);
        i = i + 1;
      }
      if (allow < sizeof(queue)) {
        queue = CarrotSliceFrames(queue, allow, sizeof(queue) - allow);
      } else {
        queue = default(seq[tCarrotFrame]);
      }
      MarkSent(batch);
      SendDataFrames(batch);
    }

    on eSendResult do (result: tSendResult) {
      var remaining: seq[tCarrotFrame];
      var i: int;
      remaining = result.remaining;
      i = 0;
      while (i < sizeof(queue)) {
        remaining += (sizeof(remaining), queue[i]);
        i = i + 1;
      }
      queue = remaining;
      announce eFrameError, (origin = id, reason = 13);
    }

    on eDatagram do (datagram: tCarrotDatagram) {
      var i: int;
      i = 0;
      while (i < sizeof(datagram.frames)) {
        ProcessFrame(datagram.frames[i]);
        i = i + 1;
      }
    }

    on eWireDatagram do (wire: tWireDatagram) {
      var decoded: tDatagramDecodeResult;
      var i: int;
      decoded = CarrotDecodeDatagram(wire.bytes, wire.batched, wire.mtu);
      if (!decoded.valid) {
        // Structural envelope failure: whole-datagram reject (R8.2).
        announce eFrameError, (origin = id, reason = 12);
        return;
      }
      // R8.2: semantic entry failures are counted per entry; later entries of the
      // same batch were already kept by the decoder.
      i = 0;
      while (i < decoded.badEntries) {
        announce eFrameError, (origin = id, reason = 14);
        i = i + 1;
      }
      i = 0;
      while (i < sizeof(decoded.datagram.frames)) {
        ProcessFrame(decoded.datagram.frames[i]);
        i = i + 1;
      }
    }

    on eFrame do (frame: tCarrotFrame) {
      ProcessFrame(frame);
    }

    on eRetryDue do (timeNs: int) {
      PollNow(timeNs);
    }

    on ePoll do (timeNs: int) {
      PollNow(timeNs);
    }

    on eChangeId do (newId: int) {
      ChangeId(newId);
    }

    on eHybridFlush do {
      FlushHybridAcks();
    }

    // Scenario markers arrive ordered after all earlier events to this node;
    // re-announcing gives monitors a correctly sequenced checkpoint.
    // Checkpoint marker: monitors observe sent events directly; the node
    // itself has no reaction.
    on eMarker do (ignored: int) { }

    on eScenarioEnd do (ignored: int) { }

    on eClockTick do (timeNs: int) {
      nowNs = timeNs;
    }

    on eMessageTimeout do (origin: int) {
      EnsureOrigin(origin);
      if (assemblyActive[origin]) {
        announce eFrameError, (origin = origin, reason = 3);
        ResetAssembly(origin);
      }
    }

    on eReorderTimeout do (origin: int) {
      HandleReorderTimeout(origin);
    }

    on eDiscoveryWindowElapsed do (origin: int) {
      if (origin == id && conflictDue < 0) {
        if (idState == ID_CANDIDATE) {
          idState = ID_ESTABLISHED;
          SendDiscovery(0);
        } else if (idState == ID_ESTABLISHED) {
          if (establishedAnnouncementSent == false || (config.discoveryAnnouncePeriodUs > 0 && nowNs - lastEstablishedAnnouncementNs >= config.discoveryAnnouncePeriodUs)) {
            SendDiscovery(0);
          }
        }
      }
    }
  }

  // R2: unified timer entry point. The integrator calls poll(now) once per receive
  // batch and at least once per poll-interval bound; every time-driven behavior
  // (retries, gap reports and holdoffs, discovery rebind, receiver liveness) runs here.
  fun PollNow(timeNs: int) {
    nowNs = timeNs;
    UpdateRepairWindow(timeNs);
    OnRetryDue(timeNs);
    DeclareTimeoutHoles(timeNs);
    CheckGapReports(timeNs);
    CheckDiscoveryTimers(timeNs);
    CheckReceiverLiveness(timeNs);
  }

  fun RetryEnabled(): bool {
    return config.retryEnabled;
  }

  fun TrackingEnabled(): bool {
    return config.strategy != RX_STRATEGY || RetryEnabled();
  }

  fun Unacknowledged(): int {
    return framesQueued - framesAcked;
  }

  fun HistorySpan(): int {
    if (config.historyOverride > 0) {
      return config.historyOverride;
    }
    return config.retryWindow + config.reorderWindow + 8;
  }

  fun EnsureOrigin(origin: int) {
    if (!(origin in expected)) {
      expected[origin] = config.initialSequence;
    }
    if (!(origin in pending)) {
      pending[origin] = default(map[int, tCarrotFrame]);
    pendingHoleSince[origin] = -1;
    }
    if (!(origin in pendingHoleSince)) {
      pendingHoleSince[origin] = -1;
    }
    if (!(origin in delivered)) {
      delivered[origin] = default(seq[int]);
    }
    if (!(origin in lateDelivered)) {
      lateDelivered[origin] = default(seq[int]);
    }
    if (!(origin in assemblyActive)) {
      assemblyActive[origin] = false;
      assemblyChunk[origin] = 0;
      assemblyPayload[origin] = default(seq[int]);
      assemblyOrigin[origin] = 0;
      assemblyFirst[origin] = 0;
    }
    if (!(origin in hybridCount)) {
      hybridCount[origin] = 0;
    }
    if (!(origin in backwardRun)) {
      backwardRun[origin] = -1;
    }
    if (!(origin in epochKnown)) {
      epochKnown[origin] = false;
      epochBit[origin] = false;
    }
    if (!(origin in gapOpen)) {
      gapOpen[origin] = false;
      gapFirst[origin] = 0;
      gapCount[origin] = 0;
      gapReportedNs[origin] = 0;
      holdoffDue[origin] = -1;
    }
    if (!(origin in holeDeclared)) {
      holeDeclared[origin] = false;
    }
    if (!(origin in gapAdvanced)) {
      gapAdvanced[origin] = false;
    }
  }

  fun IsDelivered(origin: int, sequence: int): bool {
    var i: int;
    i = 0;
    while (i < sizeof(delivered[origin])) {
      if (delivered[origin][i] == sequence) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  fun MarkDelivered(origin: int, sequence: int) {
    delivered[origin] += (sizeof(delivered[origin]), sequence);
    while (sizeof(delivered[origin]) > HistorySpan()) {
      delivered[origin] -= (0);
    }
  }

  fun ContainsSeq(history: seq[int], sequence: int): bool {
    var i: int;
    i = 0;
    while (i < sizeof(history)) {
      if (history[i] == sequence) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  fun MarkLateDelivered(origin: int, sequence: int) {
    lateDelivered[origin] += (sizeof(lateDelivered[origin]), sequence);
    while (sizeof(lateDelivered[origin]) > HistorySpan()) {
      lateDelivered[origin] -= (0);
    }
  }

  // R5: atomic per-origin slot reset. All receiver state for one origin is cleared
  // together (expected, pending, assembly, duplicate history, gap state, epoch bit).
  fun ResetOriginSlot(origin: int, syncSequence: int, bit: bool) {
    EnsureOrigin(origin);
    pending[origin] = default(map[int, tCarrotFrame]);
    pendingHoleSince[origin] = -1;
    delivered[origin] = default(seq[int]);
    lateDelivered[origin] = default(seq[int]);
    ResetAssembly(origin);
    hybridCount[origin] = 0;
    latestDelivered -= (origin);
    backwardRun[origin] = -1;
    gapOpen[origin] = false;
    holdoffDue[origin] = -1;
    holeDeclared[origin] = false;
    gapAdvanced[origin] = false;
    expected[origin] = syncSequence;
    epochKnown[origin] = true;
    epochBit[origin] = bit;
    announce eSlotReset, (origin = origin, receiver = id, expected = syncSequence, epochBit = bit);
  }

  fun ProcessFrame(frame: tCarrotFrame) {
    var origin: int;
    var expectedSequence: int;
    var distance: int;
    if (frame.kind == ACK_FRAME) {
      AcceptAck(frame);
      return;
    }
    if (frame.kind == DISCOVERY_FRAME) {
      AcceptDiscovery(frame);
      return;
    }
    if (frame.sender == id) {
      // R6 addendum: non-loopback same-ID data must raise an ID-conflict event,
      // never a silent drop; the frame itself is still processed normally.
      announce eIdConflict, (id = id, peer = frame.sender, reason = 1);
    }

    EnsureOrigin(frame.sender);
    origin = frame.sender;
    if (frame.crc != CarrotCrc(frame.payload)) {
      // R4: CRC-invalid frames are error path only; never ACKed.
      announce eFrameError, (origin = origin, reason = 1);
      announce eBadFrameSeen, (origin = origin, sequence = frame.sequence);
      return;
    }

    // R5: sticky epoch bit transitions.
    if (epochKnown[origin]) {
      if (epochBit[origin] && !frame.rollover) {
        if (frame.retry) {
          // A retransmission inherits its bit unchanged, so a bit-0 retry seen
          // after the wrap is a stale pre-wrap copy, not instance evidence:
          // never delivered as new; the duplicate rules decide any assist ACK.
          HandleBackwardFrame(frame, origin);
          return;
        }
        // 1 -> 0 on an original frame: definite new instance for this origin.
        // Atomic slot reset, then the triggering frame is accepted as the first
        // frame of the new instance.
        ResetOriginSlot(origin, frame.sequence, false);
        AcceptAsExpected(frame, origin);
        return;
      }
      if (!epochBit[origin] && frame.rollover) {
        // 0 -> 1: wrap of a continuing instance; shift epoch and continue.
        epochBit[origin] = true;
      }
    } else {
      epochKnown[origin] = true;
      epochBit[origin] = frame.rollover;
    }

    expectedSequence = expected[origin];
    if (frame.sequence == expectedSequence) {
      backwardRun[origin] = -1;
      AcceptAsExpected(frame, origin);
      return;
    }

    distance = CarrotSequenceDistance(expectedSequence, frame.sequence);
    if (distance >= 32768) {
      // R4: backward half-space is never delivered as a new sequence.
      HandleBackwardFrame(frame, origin);
      return;
    }

    backwardRun[origin] = -1;
    if (frame.sequence in pending[origin]) {
      // Duplicate hitting the reorder buffer: not re-buffered, ACKed per strategy.
      AckDuplicate(frame, origin);
      return;
    }
    if (distance <= config.reorderWindow) {
      // D1: the buffered arrival jumped over expected and detects the range.
      if (pendingHoleSince[origin] < 0) {
        pendingHoleSince[origin] = nowNs;
      }
      pending[origin][frame.sequence] = frame;
      DetectHole(origin, frame.sequence);
      CheckHoleResolved(origin);
      return;
    }

    // R2: window overflow => declare and advance. Applies to fragments as well as
    // single frames (clause 4); partial assembly is reported incomplete and reset.
    DeclareGap(origin, expectedSequence, distance);
    gapAdvanced[origin] = true;
    ResetAssembly(origin);
    PrunePending(origin, frame.sequence);
    expected[origin] = frame.sequence;
    AcceptAsExpected(frame, origin);
  }

  // D1 (spec 7.1): a forward-jump arrival detects [expected, arriving) and reports
  // it immediately under every strategy (RX behind the holdoff, which now starts at
  // detection). No gap metric event, no expected advance. An arrival that extends an
  // already-open range purchases no fresh report; the shared re-report bound governs.
  fun DetectHole(origin: int, arriving: int) {
    var distance: int;
    EnsureOrigin(origin);
    distance = CarrotSequenceDistance(expected[origin], arriving);
    if (distance == 0) {
      return;
    }
    if (!gapOpen[origin]) {
      OpenGapReport(origin, expected[origin], distance);
    } else if (CarrotSequenceDistance(gapFirst[origin], arriving) > gapCount[origin]) {
      gapCount[origin] = CarrotSequenceDistance(gapFirst[origin], arriving);
    }
  }

  // D1: resolution. Once every position of the open range has arrived (buffered in
  // pending or released through expected), the range closes silently: an unfired RX
  // holdoff report is cancelled and re-reporting stops. Pure reordering therefore
  // never declares, never counts late, and produces at most the single early loss
  // report. Abandoned ranges (declared with declare-and-advance) are NOT resolved
  // here: they keep the bounded re-report cadence until a covering retransmission
  // cancels them; under the reliable preset expected never advances, so a passed
  // position is always genuine delivery (D3).
  fun CheckHoleResolved(origin: int) {
    var i: int;
    var sequence: int;
    var passed: bool;
    if (!gapOpen[origin] || gapAdvanced[origin]) {
      return;
    }
    sequence = gapFirst[origin];
    i = 0;
    while (i < gapCount[origin]) {
      passed = CarrotSequenceDistance(expected[origin], sequence) >= 32768;
      if (!passed && !(sequence in pending[origin])) {
        return;
      }
      sequence = CarrotNextSequence(sequence);
      i = i + 1;
    }
    gapOpen[origin] = false;
    holdoffDue[origin] = -1;
    gapReportedNs[origin] = -1;
    holeDeclared[origin] = false;
  }

  fun AcceptAsExpected(frame: tCarrotFrame, origin: int) {
    AcceptData(frame);
    expected[origin] = CarrotNextSequence(frame.sequence);
    ReleasePending(origin);
    MaybeHybridAck(frame);
  }

  // R4 + R5: backward half-space handling.
  fun HandleBackwardFrame(frame: tCarrotFrame, origin: int) {
    // R5.3: consecutive-run rule. Two advancing non-retry frames within the
    // backward half-space can only mean stale receiver state (new instance).
    if (!frame.retry) {
      if (backwardRun[origin] >= 0 && frame.sequence == CarrotNextSequence(backwardRun[origin])) {
        ResetOriginSlot(origin, frame.sequence, frame.rollover);
        AcceptAsExpected(frame, origin);
        return;
      }
      backwardRun[origin] = frame.sequence;
    }

    // A retransmission covering an open declared gap cancels its report and any
    // pending re-declaration (R2 clause 2).
    if (frame.retry && gapOpen[origin] &&
        CarrotSequenceDistance(gapFirst[origin], frame.sequence) < gapCount[origin]) {
      gapOpen[origin] = false;
      holdoffDue[origin] = -1;
    }

    // Release-assist ACKs, emitted only when the epoch bit matches, so a stale
    // instance can never release a current instance's buffers (R5 corner 6).
    AckDuplicate(frame, origin);

    // Stale policy effects: a skipped frame arriving late may be delivered at most
    // once under ALL, never under DROP, and never as a new sequence number.
    if (config.stalePolicy == ALL_POLICY) {
      if (!ContainsSeq(delivered[origin], frame.sequence) &&
          !ContainsSeq(lateDelivered[origin], frame.sequence)) {
        DeliverMessage(origin, frame.sequence, frame.sequence, frame.payload, frame.originNs, true);
        MarkLateDelivered(origin, frame.sequence);
      }
    }
  }

  fun AckDuplicate(frame: tCarrotFrame, origin: int) {
    if (epochBit[origin] != frame.rollover) {
      return;
    }
    if (config.strategy == TX_STRATEGY) {
      SendFrameAck(frame, DataIsLate(frame));
    } else if (config.strategy == HYBRID_STRATEGY) {
      SendWatermarkAck(origin, frame);
    } else if (frame.requestAck) {
      // D2: RX release-assist duplicates of flagged frames get the single frame ACK.
      SendFrameAck(frame, DataIsLate(frame));
    }
  }

  // R4: cumulative ACK at expected - 1. Everything below expected is done with.
  fun SendWatermarkAck(origin: int, triggerFrame: tCarrotFrame) {
    var info: tAckInfo;
    info = (
      receiver = id,
      origin = origin,
      sequence = CarrotPreviousSequence(expected[origin]),
      ok = true,
      late = DataIsLate(triggerFrame),
      skipped = false,
      cumulative = true,
      missed = 0,
      rxNs = nowNs,
      hasTimestamp = config.latencyMetrics,
      timeMisalign = !config.clockSync || nowNs < triggerFrame.originNs,
      flowControl = false,
      freeSlots = 0,
      freeBytes = 0
    );
    SendAck(CarrotAckFrame(FillFlowControl(info, origin)));
  }

  fun PrunePending(origin: int, newExpected: int) {
    var candidates: seq[int];
    var i: int;
    var candidate: int;
    candidates = keys(pending[origin]);
    i = 0;
    while (i < sizeof(candidates)) {
      candidate = candidates[i];
      if (CarrotSeqOlderOrEqual(candidate, newExpected) ||
          CarrotSequenceDistance(newExpected, candidate) > config.reorderWindow) {
        pending[origin] -= (candidate);
      }
      i = i + 1;
    }
  }

  fun ReleasePending(origin: int) {
    var currentPending: map[int, tCarrotFrame];
    var nextSequence: int;
    var frame: tCarrotFrame;
    currentPending = pending[origin];
    nextSequence = expected[origin];
    while (nextSequence in currentPending) {
      frame = currentPending[nextSequence];
      currentPending -= (nextSequence);
      AcceptData(frame);
      nextSequence = CarrotNextSequence(nextSequence);
      expected[origin] = nextSequence;
      MaybeHybridAck(frame);
    }
    pending[origin] = currentPending;
    CheckHoleResolved(origin);
    if (sizeof(currentPending) == 0) {
      pendingHoleSince[origin] = -1;
    } else {
      // The hole moved with expected; restart the reorder clock.
      pendingHoleSince[origin] = nowNs;
    }
  }

  fun DataIsLate(frame: tCarrotFrame): bool {
    if (!config.clockSync || nowNs < frame.originNs) {
      return false;
    }
    return nowNs - frame.originNs > config.latencyDeadlineUs * 1000;
  }

  fun AcceptData(frame: tCarrotFrame) {
    var origin: int;
    var late: bool;
    origin = frame.sender;
    EnsureOrigin(origin);
    late = DataIsLate(frame);

    if (config.strategy == TX_STRATEGY) {
      SendFrameAck(frame, late);
    }
    if (config.strategy == RX_STRATEGY && frame.requestAck) {
      // D2: RX single-frame acknowledgement is the opt-in exception to RX silence.
      SendFrameAck(frame, late);
    }

    if (frame.chunk == 0) {
      if (assemblyActive[origin]) {
        announce eFrameError, (origin = origin, reason = 4);
        ResetAssembly(origin);
      }
      DeliverMessage(origin, frame.sequence, frame.sequence, frame.payload, frame.originNs, late);
    } else if (frame.chunk == 1) {
      if (assemblyActive[origin] || !frame.more) {
        announce eFrameError, (origin = origin, reason = 5);
        ResetAssembly(origin);
      } else if (sizeof(frame.payload) > config.reassemblyBufferSize) {
        announce eFrameError, (origin = origin, reason = 10);
        ResetAssembly(origin);
      } else {
        assemblyActive[origin] = true;
        assemblyChunk[origin] = 1;
        assemblyPayload[origin] = frame.payload;
        assemblyOrigin[origin] = frame.originNs;
        assemblyFirst[origin] = frame.sequence;
      }
    } else {
      if (!assemblyActive[origin] || frame.chunk != assemblyChunk[origin] + 1) {
        announce eFrameError, (origin = origin, reason = 6);
        ResetAssembly(origin);
      } else if (sizeof(assemblyPayload[origin]) + sizeof(frame.payload) > config.reassemblyBufferSize) {
        announce eFrameError, (origin = origin, reason = 11);
        ResetAssembly(origin);
      } else {
        assemblyPayload[origin] = CarrotAppendPayload(assemblyPayload[origin], frame.payload);
        assemblyChunk[origin] = frame.chunk;
        if (!frame.more) {
          DeliverMessage(
            origin,
            assemblyFirst[origin],
            frame.sequence,
            assemblyPayload[origin],
            assemblyOrigin[origin],
            late
          );
          ResetAssembly(origin);
        }
      }
    }
  }

  fun ResetAssembly(origin: int) {
    assemblyActive[origin] = false;
    assemblyChunk[origin] = 0;
    assemblyPayload[origin] = default(seq[int]);
    assemblyOrigin[origin] = 0;
    assemblyFirst[origin] = 0;
  }

  fun ClearPending(origin: int) {
    var emptyPending: map[int, tCarrotFrame];
    pending[origin] = emptyPending;
  }

  fun DeliverMessage(
    origin: int,
    firstSequence: int,
    lastSequence: int,
    payload: seq[int],
    originNs: int,
    late: bool
  ) {
    var message: tCarrotMessage;
    var sample: int;
    var seqMark: int;
    var steps: int;
    message = (
      sender = origin,
      receiver = id,
      firstSequence = firstSequence,
      lastSequence = lastSequence,
      payload = payload,
      originNs = originNs,
      complete = true
    );

    if (late && config.stalePolicy == DROP_POLICY) {
      announce eLateDropped, message;
      return;
    }
    if (config.stalePolicy == LATEST_POLICY && origin in latestDelivered) {
      if (CarrotSeqOlderOrEqual(firstSequence, latestDelivered[origin]) && firstSequence != latestDelivered[origin]) {
        announce eLateDropped, message;
        return;
      }
    }

    if (config.stalePolicy == LATEST_POLICY) {
      DiscardSuperseded(origin, lastSequence);
    }
    // R4: the bounded delivered history exists for ALL-policy late/duplicate
    // classification; delivery decisions never depend on it otherwise, so the
    // other policies skip the bookkeeping (and the model's state space stays
    // proportional to the behavior that is actually observable).
    if (config.stalePolicy == ALL_POLICY) {
      steps = CarrotSequenceDistance(firstSequence, lastSequence);
      seqMark = 0;
      while (seqMark <= steps) {
        MarkDelivered(origin, (firstSequence + seqMark) % 65536);
        seqMark = seqMark + 1;
      }
    }
    announce eDelivered, message;
    latestDelivered[origin] = lastSequence;
    if (config.clockSync && nowNs >= originNs) {
      sample = nowNs - originNs;
      if (latencyCount == 0) {
        latencyMin = sample;
        latencyMax = sample;
      } else {
        if (sample < latencyMin) {
          latencyMin = sample;
        }
        if (sample > latencyMax) {
          latencyMax = sample;
        }
      }
      latencyCount = latencyCount + 1;
      latencySum = latencySum + sample;
      announce eLatencySample, (valid = true, value = sample, clockSync = true);
    } else {
      invalidLatencyCount = invalidLatencyCount + 1;
      announce eLatencySample, (valid = false, value = -1, clockSync = config.clockSync);
    }
  }

  fun DiscardSuperseded(origin: int, newLastSequence: int) {
    var candidates: seq[int];
    var i: int;
    var candidate: int;
    EnsureOrigin(origin);
    candidates = keys(pending[origin]);
    i = 0;
    while (i < sizeof(candidates)) {
      candidate = candidates[i];
      if (CarrotSeqOlderOrEqual(candidate, newLastSequence)) {
        pending[origin] -= (candidate);
      }
      i = i + 1;
    }
  }

  fun SendFrameAck(frame: tCarrotFrame, late: bool) {
    var info: tAckInfo;
    info = (
      receiver = id,
      origin = frame.sender,
      sequence = frame.sequence,
      ok = true,
      late = late,
      skipped = false,
      cumulative = false,
      missed = 0,
      rxNs = nowNs,
      hasTimestamp = config.latencyMetrics,
      timeMisalign = !config.clockSync || nowNs < frame.originNs,
      flowControl = false,
      freeSlots = 0,
      freeBytes = 0
    );
    SendAck(CarrotAckFrame(FillFlowControl(info, frame.sender)));
  }

  // D4 (spec 6.4): receiver headroom, measured when the acknowledgement coverage
  // is computed. Free slots are reorder-window positions; free bytes are reassembly
  // buffer space in 256-byte units, saturating. Loss reports omit the block (the
  // spec makes it MAY on any kind; positive ACKs are the normative carrier).
  fun FillFlowControl(info: tAckInfo, origin: int): tAckInfo {
    var bytesFree: int;
    if (!config.flowControlAdvertise) {
      return info;
    }
    EnsureOrigin(origin);
    info.flowControl = true;
    info.freeSlots = config.reorderWindow - sizeof(pending[origin]);
    if (info.freeSlots < 0) {
      info.freeSlots = 0;
    }
    bytesFree = (config.reassemblyBufferSize - sizeof(assemblyPayload[origin])) / 256;
    if (bytesFree < 0) {
      bytesFree = 0;
    }
    if (bytesFree > 65535) {
      bytesFree = 65535;
    }
    info.freeBytes = bytesFree;
    return info;
  }

  fun MaybeHybridAck(frame: tCarrotFrame) {
    var info: tAckInfo;
    var acknowledgementSequence: int;
    if (config.strategy != HYBRID_STRATEGY) {
      return;
    }
    EnsureOrigin(frame.sender);
    hybridCount[frame.sender] = hybridCount[frame.sender] + 1;
    if (hybridCount[frame.sender] >= config.hybridAckInterval || (frame.chunk > 0 && !frame.more) || frame.requestAck) {
      acknowledgementSequence = CarrotPreviousSequence(expected[frame.sender]);
      info = (
        receiver = id,
        origin = frame.sender,
        sequence = acknowledgementSequence,
        ok = true,
        late = DataIsLate(frame),
        skipped = false,
        cumulative = true,
        missed = 0,
        rxNs = nowNs,
        hasTimestamp = config.latencyMetrics,
        timeMisalign = !config.clockSync || nowNs < frame.originNs,
        flowControl = false,
        freeSlots = 0,
        freeBytes = 0
      );
      SendAck(CarrotAckFrame(FillFlowControl(info, frame.sender)));
      hybridCount[frame.sender] = 0;
    }
  }

  fun FlushHybridAcks() {
    var origins: seq[int];
    var i: int;
    var origin: int;
    var acknowledgementSequence: int;
    var info: tAckInfo;
    if (config.strategy != HYBRID_STRATEGY) {
      return;
    }
    origins = keys(expected);
    i = 0;
    while (i < sizeof(origins)) {
      origin = origins[i];
      if (hybridCount[origin] > 0) {
        acknowledgementSequence = CarrotPreviousSequence(expected[origin]);
        info = (
          receiver = id,
          origin = origin,
          sequence = acknowledgementSequence,
          ok = true,
          late = false,
          skipped = false,
          cumulative = true,
          missed = 0,
          rxNs = nowNs,
          hasTimestamp = config.latencyMetrics,
          timeMisalign = !config.clockSync,
          flowControl = false,
          freeSlots = 0,
          freeBytes = 0
        );
        SendAck(CarrotAckFrame(FillFlowControl(info, origin)));
        hybridCount[origin] = 0;
      }
      i = i + 1;
    }
  }

  // R2 clause 2 + D1: gap declaration. Emits the coalesced metric event, then opens
  // the reporting phase for the range.
  fun DeclareGap(origin: int, firstMissing: int, count: int) {
    announce eGapDetected, (origin = origin, firstMissing = firstMissing, count = count);
    holeDeclared[origin] = true;
    OpenGapReport(origin, firstMissing, count);
  }

  // D1: reporting phase for one range (detected or declared): one report, either
  // immediately or behind the RX holdoff. The shared once-per-REORDER_TIMEOUT
  // re-report bound in CheckGapReports governs from here.
  fun OpenGapReport(origin: int, firstMissing: int, count: int) {
    EnsureOrigin(origin);
    gapOpen[origin] = true;
    gapFirst[origin] = firstMissing;
    gapCount[origin] = count;
    gapAdvanced[origin] = false;
    if (config.strategy == RX_STRATEGY && EffectiveNackDelayUs() > 0) {
      // R2 clause 3: uniform draw in [0, effective_delay_max]; application-supplied
      // randomness is modeled by the checker's nondeterministic choice.
      holdoffDue[origin] = nowNs + NackDelayDrawUs() * 1000;
      gapReportedNs[origin] = -1;
    } else {
      EmitGapReport(origin);
    }
  }

  fun EffectiveNackDelayUs(): int {
    var delay: int;
    var cap: int;
    delay = config.nackReportDelayUs;
    cap = config.latencyDeadlineUs * config.nackDelayDeadlinePct / 100;
    if (cap < delay) {
      return cap;
    }
    return delay;
  }

  // Uniform draw in [0, effective_delay_max] modeled as a quantized nondeterministic
  // choice (the integrator supplies the actual value in production; R6.3).
  fun NackDelayDrawUs(): int {
    var maxUs: int;
    var steps: int;
    maxUs = EffectiveNackDelayUs();
    steps = maxUs / 10 + 1;
    if (steps > 19) {
      steps = 19;
    }
    return choose(steps + 1) * (maxUs / steps);
  }

  fun EmitGapReport(origin: int) {
    var remaining: int;
    var first: int;
    var chunkCount: int;
    var info: tAckInfo;
    remaining = gapCount[origin];
    first = gapFirst[origin];
    while (remaining > 0) {
      chunkCount = remaining;
      if (chunkCount > 255) {
        chunkCount = 255;
      }
      info = (
        receiver = id,
        origin = origin,
        sequence = first,
        ok = false,
        late = false,
        skipped = true,
        cumulative = false,
        missed = chunkCount,
        rxNs = nowNs,
        hasTimestamp = config.latencyMetrics,
        timeMisalign = !config.clockSync,
        flowControl = false,
        freeSlots = 0,
        freeBytes = 0
      );
      SendAck(CarrotAckFrame(info));
      first = first + chunkCount;
      if (first >= 65536) {
        first = first - 65536;
      }
      remaining = remaining - chunkCount;
    }
    gapReportedNs[origin] = nowNs;
  }

  // R2 clause 2: holdoff firing and re-declaration at most once per REORDER_TIMEOUT.
  // R2 clause 1 (option B): a silent in-window hole becomes a declared gap
  // once REORDER_TIMEOUT elapses without the missing frames arriving.
  fun DeclareTimeoutHoles(now: int) {
    var origins: seq[int];
    var i: int;
    var origin: int;
    origins = keys(pendingHoleSince);
    i = 0;
    while (i < sizeof(origins)) {
      origin = origins[i];
      if (pendingHoleSince[origin] >= 0 &&
          now - pendingHoleSince[origin] >= config.reorderTimeoutUs * 1000) {
        HandleReorderTimeout(origin);
        pendingHoleSince[origin] = -1;
      }
      i = i + 1;
    }
  }

  fun CheckGapReports(now: int) {
    var origins: seq[int];
    var i: int;
    var origin: int;
    origins = keys(gapOpen);
    i = 0;
    while (i < sizeof(origins)) {
      origin = origins[i];
      if (gapOpen[origin]) {
        if (holdoffDue[origin] >= 0 && now >= holdoffDue[origin]) {
          holdoffDue[origin] = -1;
          EmitGapReport(origin);
        } else if (holdoffDue[origin] < 0 && gapReportedNs[origin] >= 0 &&
                   now - gapReportedNs[origin] >= config.reorderTimeoutUs * 1000) {
          announce eGapDetected, (origin = origin, firstMissing = gapFirst[origin], count = gapCount[origin]);
          EmitGapReport(origin);
        }
      }
      i = i + 1;
    }
  }

  fun SendAck(frame: tCarrotFrame) {
    announce eAckSent, frame;
    send transport, eSendAck, frame;
  }

  fun JoinReceiver(receiver: int) {
    var i: int;
    i = 0;
    while (i < sizeof(rxTracked)) {
      if (rxTracked[i] == receiver) {
        return;
      }
      i = i + 1;
    }
    rxTracked += (sizeof(rxTracked), receiver);
    rxAcked[receiver] = default(map[int, bool]);
    rxLastSeen[receiver] = nowNs;
    rxStaleAnnounced[receiver] = false;
  }

  fun AcceptAck(frame: tCarrotFrame) {
    var sequences: seq[int];
    var i: int;
    var sequence: int;
    var offset: int;
    if (frame.origin != id) {
      return;
    }
    if (frame.flowControl) {
      // D4: any acknowledgement kind refreshes the receiver's advertised headroom.
      // Only the reliable preset acts on it; others store nothing.
      if (config.reliable) {
        advSlots[frame.receiver] = frame.freeSlots;
        advBytes[frame.receiver] = frame.freeBytes * 256;
        announce eFlowAdvertised, (receiver = frame.receiver, freeSlots = frame.freeSlots, freeBytes = frame.freeBytes * 256);
      }
    }
    if (frame.skipped) {
      lossReportsReceived = lossReportsReceived + 1;
      JoinReceiver(frame.receiver);
      if (!RetryEnabled()) {
        return;
      }
      offset = 0;
      while (offset < frame.missed) {
        sequence = frame.sequence + offset;
        if (sequence >= 65536) {
          sequence = sequence - 65536;
        }
        retryRequested[sequence] = true;
        offset = offset + 1;
      }
      return;
    }
    if (!frame.ok) {
      return;
    }

    ackReceived = ackReceived + 1;
    if (config.reliable) {
      AcceptReliableAck(frame);
      return;
    }

    // Non-reliable modes: single-ACK global release (observability semantics).
    sequences = keys(retryFrames);
    i = 0;
    while (i < sizeof(sequences)) {
      sequence = sequences[i];
      if (frame.cumulative) {
        if (CarrotSeqOlderOrEqual(sequence, frame.sequence)) {
          if (sequence in retryFrames) {
            framesAcked = framesAcked + 1;
            unackedBytes = unackedBytes - sizeof(retryFrames[sequence].payload);
            announce eFrameReleased, (sender = id, sequence = sequence);
          }
          RemoveRetry(sequence);
        }
      } else if (sequence == frame.sequence) {
        if (sequence in retryFrames) {
          framesAcked = framesAcked + 1;
          unackedBytes = unackedBytes - sizeof(retryFrames[sequence].payload);
          announce eFrameReleased, (sender = id, sequence = sequence);
        }
        RemoveRetry(sequence);
      }
      i = i + 1;
    }
  }

  // R1: reliable release requires every tracked receiver's watermark at or past
  // the frame's sequence. Tracked set is an implicit join on first feedback, plus
  // explicit interest observed via establishment announcements.
  fun AcceptReliableAck(frame: tCarrotFrame) {
    var receiver: int;
    var sequences: seq[int];
    var i: int;
    var sequence: int;
    var allAcked: bool;
    var r: int;
    var releaseList: seq[int];
    var k: int;
    receiver = frame.receiver;
    JoinReceiver(receiver);
    rxLastSeen[receiver] = nowNs;
    rxStaleAnnounced[receiver] = false;
    if (frame.cumulative) {
      sequences = keys(retryFrames);
      i = 0;
      while (i < sizeof(sequences)) {
        if (CarrotSeqOlderOrEqual(sequences[i], frame.sequence)) {
          rxAcked[receiver][sequences[i]] = true;
        }
        i = i + 1;
      }
    } else if (frame.sequence in retryFrames) {
      rxAcked[receiver][frame.sequence] = true;
    }

    sequences = keys(retryFrames);
    i = 0;
    while (i < sizeof(sequences)) {
      sequence = sequences[i];
      allAcked = sizeof(rxTracked) > 0;
      k = 0;
      while (k < sizeof(rxTracked)) {
        r = rxTracked[k];
        if (!(sequence in rxAcked[r])) {
          allAcked = false;
        }
        k = k + 1;
      }
      if (allAcked) {
        releaseList += (sizeof(releaseList), sequence);
      }
      i = i + 1;
    }
    k = 0;
    while (k < sizeof(releaseList)) {
      sequence = releaseList[k];
      framesAcked = framesAcked + 1;
      if (sequence in retryFrames) {
        unackedBytes = unackedBytes - sizeof(retryFrames[sequence].payload);
      }
      i = 0;
      while (i < sizeof(rxTracked)) {
        if (sequence in rxAcked[rxTracked[i]]) {
          rxAcked[rxTracked[i]] -= (sequence);
        }
        i = i + 1;
      }
      announce eFrameReleased, (sender = id, sequence = sequence);
      RemoveRetry(sequence);
      k = k + 1;
    }
  }

  fun RemoveRetry(sequence: int) {
    if (sequence in retryFrames) {
      retryFrames -= (sequence);
    }
    if (sequence in retryCounts) {
      retryCounts -= (sequence);
    }
    if (sequence in lastSent) {
      lastSent -= (sequence);
    }
    if (sequence in retryRequested) {
      retryRequested -= (sequence);
    }
    if (sequence in frameSent) {
      frameSent -= (sequence);
    }
  }

  fun SendDataFrames(frames: seq[tCarrotFrame]) {
    if (sizeof(frames) == 0) {
      return;
    }
    send transport, eSendFrames, (
      frames = frames,
      destination = default(machine),
      broadcast = true,
      sender = id
    );
  }

  // R9: Queued -> Sent at first successful handoff. This timestamp is the single
  // reference for RETRY_PERIOD spacing and the R3 fast-retransmit precondition.
  fun MarkSent(frames: seq[tCarrotFrame]) {
    var i: int;
    i = 0;
    while (i < sizeof(frames)) {
      if (TrackingEnabled() && frames[i].sequence in frameSent) {
        frameSent[frames[i].sequence] = true;
        lastSent[frames[i].sequence] = nowNs;
      }
      i = i + 1;
    }
  }

  fun QueueMessage(payload: seq[int], originNs: int, requestAck: bool) {
    var maxPayload: int;
    var total: int;
    var offset: int;
    var length: int;
    var chunk: int;
    var more: bool;
    maxPayload = config.maxFrameSize - 24;
    assert maxPayload > 0, "Carrot data header exceeds configured frame size";
    total = sizeof(payload);
    if (total == 0) {
      QueueOneFrame(payload, originNs, 0, 0, 0, false, requestAck);
      return;
    }
    offset = 0;
    chunk = 0;
    if (total > maxPayload) {
      chunk = 1;
    }
    while (offset < total) {
      length = total - offset;
      if (length > maxPayload) {
        length = maxPayload;
      }
      more = offset + length < total;
      QueueOneFrame(payload, originNs, offset, length, chunk, more, requestAck);
      offset = offset + length;
      chunk = chunk + 1;
    }
  }

  fun EvictOldestRxRetry() {
    var sequences: seq[int];
    var i: int;
    var sequence: int;
    var age: int;
    var oldest: int;
    var oldestAge: int;
    var found: bool;
    if (sizeof(retryFrames) == 0) {
      return;
    }
    sequences = keys(retryFrames);
    found = false;
    oldestAge = 0;
    i = 0;
    while (i < sizeof(sequences)) {
      sequence = sequences[i];
      age = CarrotSequenceDistance(retryFrames[sequence].sequence, nextSequence);
      if (age < 32768 && (!found || age > oldestAge)) {
        found = true;
        oldest = sequence;
        oldestAge = age;
      }
      i = i + 1;
    }
    if (found) {
      retryFrames -= (oldest);
      retryCounts -= (oldest);
      lastSent -= (oldest);
      retryRequested -= (oldest);
      frameSent -= (oldest);
      retryEvicted = retryEvicted + 1;
    }
  }

  fun QueueOneFrame(
    payload: seq[int],
    originNs: int,
    offset: int,
    length: int,
    chunk: int,
    more: bool,
    requestAck: bool
  ) {
    var frame: tCarrotFrame;
    var sequence: int;
    var chunkPayload: seq[int];
    // R9: window admission counts from queue time (committed storage bound).
    if (RetryEnabled() && config.strategy == RX_STRATEGY && sizeof(retryFrames) >= config.retryWindow) {
      EvictOldestRxRetry();
    }
    // R9 hard ring bound (D6 slow-start gates egress in flush, not here).
    if (RetryEnabled() && config.strategy != RX_STRATEGY && sizeof(retryFrames) >= config.retryWindow) {
      announce eFrameError, (origin = id, reason = 7);
      return;
    }
    if (FlowControlBlocks(length)) {
      // D4: receiver-advertised headroom backpressure (reliable preset only).
      announce eFrameError, (origin = id, reason = 7);
      return;
    }
    if (sizeof(queue) >= config.queueCapacity) {
      announce eFrameError, (origin = id, reason = 9);
      return;
    }
    sequence = nextSequence;
    chunkPayload = CarrotSlicePayload(payload, offset, length);
    // R5: sticky epoch bit: 0 throughout the first epoch, 1 on every frame of
    // every subsequent epoch. Retries inherit it unchanged from the retained frame.
    frame = CarrotDataFrame(
      id,
      sequence,
      chunk,
      more,
      false,
      0,
      sequenceWrapped,
      !config.clockSync,
      chunkPayload,
      originNs
    );
    frame.requestAck = requestAck;
    queue += (sizeof(queue), frame);
    if (TrackingEnabled()) {
      framesQueued = framesQueued + 1;
      unackedBytes = unackedBytes + length;
      retryFrames[sequence] = frame;
      retryCounts[sequence] = 0;
      retryRequested[sequence] = false;
      frameSent[sequence] = false;
    }
    if (sequence == 65535) {
      nextSequence = 0;
      sequenceWrapped = true;
    } else {
      nextSequence = sequence + 1;
    }
  }

  // D4 (spec 6.4): reliable-preset clamp. Unacknowledged outstanding frames toward
  // the tracked set stay within the minimum advertised free slots, and outstanding
  // payload bytes within the minimum advertised byte headroom. Receivers that never
  // advertise impose no clamp; non-reliable senders never consult this rule.
  fun FlowControlBlocks(length: int): bool {
    var i: int;
    var receiver: int;
    var found: bool;
    var minSlots: int;
    var minBytes: int;
    if (!config.reliable) {
      return false;
    }
    i = 0;
    found = false;
    minSlots = 65536;
    minBytes = 2147483647;
    while (i < sizeof(rxTracked)) {
      receiver = rxTracked[i];
      if (receiver in advSlots) {
        found = true;
        if (advSlots[receiver] < minSlots) {
          minSlots = advSlots[receiver];
        }
        if (advBytes[receiver] < minBytes) {
          minBytes = advBytes[receiver];
        }
      }
      i = i + 1;
    }
    if (!found) {
      return false;
    }
    if (framesQueued - framesAcked >= minSlots) {
      return true;
    }
    if (unackedBytes + length > minBytes) {
      return true;
    }
    return false;
  }

  // D6 (spec 7.5): reliable slow-start clocked by RETRY_PERIOD boundaries.
  // Growth needs acknowledgement progress and zero retransmissions; any
  // retransmitted period halves the pipeline depth, floored at the start.
  fun WindowFloor(): int {
    var bound: int;
    bound = config.retryWindow / 4;
    if (bound < 1) {
      bound = 1;
    }
    return bound;
  }

  fun RepairBudget(): int {
    return WindowFloor();
  }

  fun UpdateRepairWindow(timeNs: int) {
    if (!RetryEnabled()) {
      return;
    }
    if (timeNs - periodStartNs < config.retryPeriodUs * 1000) {
      return;
    }
    announce eRepairPeriod, (origin = id, repairs = periodTimeoutRepairs, budget = RepairBudget());
    // D5: the timeout-repair budget is period-scoped, not call-scoped.
    periodTimeoutRepairs = 0;
    if (!config.reliable) {
      periodRepairs = 0;
      periodAckBase = framesAcked;
      periodStartNs = timeNs;
      return;
    }
    if (periodRepairs > 0) {
      effectiveWindow = effectiveWindow / 2;
      if (effectiveWindow < WindowFloor()) {
        effectiveWindow = WindowFloor();
      }
    } else if (framesAcked > periodAckBase) {
      effectiveWindow = effectiveWindow * 2;
      if (effectiveWindow > config.retryWindow) {
        effectiveWindow = config.retryWindow;
      }
    }
    announce eWindowUpdate, (origin = id, effective = effectiveWindow,
      floorBound = WindowFloor(), cap = config.retryWindow);
    periodRepairs = 0;
    periodAckBase = framesAcked;
    periodStartNs = timeNs;
  }

  // Timeout periods back off exponentially per entry: the k-th retransmission
  // of an unacknowledged frame waits RETRY_PERIOD * 2^min(k, 6). Requested
  // (skip-report-driven) retransmissions keep the fast R3 rules. Bounded
  // duplicate volume is what makes the derived safe geometry overflow-free
  // even under a long receiver stall.
  fun EntryPeriod(sequence: int): int {
    var exponent: int;
    var multiplier: int;
    exponent = retryCounts[sequence];
    if (exponent > 6) {
      exponent = 6;
    }
    multiplier = 1;
    while (exponent > 0) {
      multiplier = multiplier * 2;
      exponent = exponent - 1;
    }
    return config.retryPeriodUs * 1000 * multiplier;
  }

  fun OnRetryDue(timeNs: int) {
    var sequences: seq[int];
    var i: int;
    var sequence: int;
    var retry: tCarrotFrame;
    var rxOnly: bool;
    var due: bool;
    var age: int;
    var j: int;
    var budgetLeft: int;
    var requestedDue: bool;
    if (!RetryEnabled()) {
      return;
    }
    rxOnly = config.strategy == RX_STRATEGY;
    sequences = keys(retryFrames);
    // D5: repair pacing is oldest-first by sequence age, so a budgeted period
    // always advances the head of the retry ring.
    i = 1;
    while (i < sizeof(sequences)) {
      sequence = sequences[i];
      age = CarrotSequenceDistance(sequence, nextSequence);
      j = i - 1;
      while (j >= 0 && CarrotSequenceDistance(sequences[j], nextSequence) < age) {
        sequences[j + 1] = sequences[j];
        j = j - 1;
      }
      sequences[j + 1] = sequence;
      i = i + 1;
    }
    budgetLeft = RepairBudget() - periodTimeoutRepairs;
    i = 0;
    while (i < sizeof(sequences)) {
      sequence = sequences[i];
      due = false;
      requestedDue = false;
      // R9: entries still in Queued state are never retry-eligible at any age.
      if (frameSent[sequence]) {
        if (retryRequested[sequence]) {
          // R3: one fast retransmit (original sent, never retransmitted) is exempt
          // from the floor; every later retry obeys the strict RETRY_PERIOD.
          if (retryCounts[sequence] == 0) {
            due = true;
            requestedDue = true;
          } else if (timeNs - lastSent[sequence] >= config.retryPeriodUs * 1000) {
            due = true;
            requestedDue = true;
          }
        } else if (!rxOnly && timeNs - lastSent[sequence] >= EntryPeriod(sequence)) {
          due = true;
        }
      }
      // D5: requested (NACK/fast) retransmissions are exempt from the budget;
      // timeout-driven repairs are limited per period, oldest first.
      if (due && (requestedDue || budgetLeft > 0)) {
        if (config.reliable || retryCounts[sequence] < config.totalRetries) {
          retry = CarrotMakeRetry(retryFrames[sequence]);
          retryFrames[sequence] = retry;
          if (config.reliable) {
            if (retryCounts[sequence] < 65535) {
              retryCounts[sequence] = retryCounts[sequence] + 1;
            }
          } else {
            retryCounts[sequence] = retryCounts[sequence] + 1;
          }
          lastSent[sequence] = timeNs;
          retryRequested[sequence] = false;
          SendDataFrames(CarrotSingleton(retry));
          retriesSent = retriesSent + 1;
          periodRepairs = periodRepairs + 1;
          if (!requestedDue) {
            budgetLeft = budgetLeft - 1;
            periodTimeoutRepairs = periodTimeoutRepairs + 1;
          }
        } else {
          announce eRetryExhausted, (sender = id, sequence = sequence);
          retryExhausted = retryExhausted + 1;
          RemoveRetry(sequence);
        }
      }
      i = i + 1;
    }
  }

  fun HandleReorderTimeout(origin: int) {
    var candidates: seq[int];
    var candidate: int;
    var first: int;
    var firstDistance: int;
    var distance: int;
    EnsureOrigin(origin);
    if (sizeof(pending[origin]) == 0) {
      return;
    }
    candidates = keys(pending[origin]);
    first = candidates[0];
    firstDistance = CarrotSequenceDistance(expected[origin], first);
    candidate = 0;
    while (candidate < sizeof(candidates)) {
      distance = CarrotSequenceDistance(expected[origin], candidates[candidate]);
      if (distance < firstDistance) {
        first = candidates[candidate];
        firstDistance = distance;
      }
      candidate = candidate + 1;
    }
    if (firstDistance == 0) {
      ReleasePending(origin);
      return;
    }
    if (config.reliable) {
      // D3 (spec 7.1): reliable never abandons through the watermark. Timeout
      // declaration does NOT advance expected past unresolved holes; the range stays
      // reported under the shared bound (CheckGapReports paces re-reports) and the
      // cumulative ACK watermark therefore remains below the oldest hole.
      if (!gapOpen[origin]) {
        OpenGapReport(origin, expected[origin], firstDistance);
      }
      if (!holeDeclared[origin]) {
        holeDeclared[origin] = true;
        announce eGapDetected, (origin = origin, firstMissing = expected[origin], count = firstDistance);
      }
      return;
    }
    DeclareGap(origin, expected[origin], firstDistance);
    gapAdvanced[origin] = true;
    expected[origin] = first;
    ReleasePending(origin);
  }

  // R6: the core is a deterministic arbiter with events. Response rules are strict:
  // ID_REQUEST is answered if and only if the node currently holds the announced ID;
  // a node inside its own candidate window responds to nothing. Every observed
  // discovery frame produces exactly one presence event; the core keeps no peer
  // table. TIME state is never touched here (R7).
  fun AcceptDiscovery(frame: tCarrotFrame) {
    announce eDiscoveryObserved, (
      sender = frame.sender,
      established = frame.established,
      conflict = frame.conflict,
      announceRequest = frame.announceRequest,
      idRequest = frame.idRequest,
      retryOrdinal = frame.retryOrdinal,
      originNs = frame.originNs
    );
    if (config.reliable && frame.established && frame.sender != id) {
      // R1 membership: explicit interest via establishment announcements.
      JoinReceiver(frame.sender);
    }
    if (frame.sender == id) {
      // Foreign frame using our own participant ID (the transport suppresses true
      // loopback): an ID-safety violation, reported, never silently dropped.
      if (frame.idRequest) {
        if (idState == ID_ESTABLISHED) {
          // R6.1: the holder answers a probe for its own ID with ID_ESTABLISHED.
          SendDiscovery(0);
        }
        return;
      }
      if (frame.established || frame.conflict) {
        if (frame.conflict) {
          announce eIdConflict, (id = id, peer = frame.sender, reason = 3);
        } else {
          announce eIdConflict, (id = id, peer = frame.sender, reason = 2);
        }
        announce eFrameError, (origin = id, reason = 8);
        if (idState == ID_ESTABLISHED && frame.established) {
          idState = ID_CONFLICT_STATE;
          SendDiscovery(2);
        }
        if (config.dynamicDiscovery) {
          // R6.4: abandon the candidate/contested ID, randomized backoff draw in
          // [DISCOVERY_BACKOFF_MIN_US, DISCOVERY_BACKOFF_MAX_US], then a fresh
          // candidate and window (applied by CheckDiscoveryTimers at the draw).
          BeginRebind();
        }
      }
      return;
    }
    if (frame.idRequest) {
      // Not our ID: a non-holder never responds (R6.1, replacing the inverted rule).
      return;
    }
    if (frame.announceRequest) {
      if (idState == ID_ESTABLISHED) {
        SendDiscovery(0);
      }
      return;
    }
    if (frame.established) {
      // R5.4: an establishment announcement for an origin first observed here
      // guarantees a clean slot (redundancy for a lost first frame). A fresh slot
      // is created clean when the origin's first data frame arrives, so no slot
      // state is materialized here; periodic announcements must NOT reset live
      // state for already-tracked origins.
      return;
    }
  }

  fun BeginRebind() {
    var spanUs: int;
    var steps: int;
    // Randomized backoff draw in [min, max] (R6.4), quantized for exploration; the
    // integrator/helper library supplies the actual draw in production (R6.3).
    spanUs = config.discoveryBackoffMaxUs - config.discoveryBackoffMinUs;
    steps = spanUs / 10 + 1;
    if (steps > 19) {
      steps = 19;
    }
    conflictDue = nowNs + (config.discoveryBackoffMinUs + choose(steps + 1) * (spanUs / steps)) * 1000;
  }

  fun CheckDiscoveryTimers(now: int) {
    if (conflictDue >= 0 && now >= conflictDue) {
      conflictDue = -1;
      ReassignId();
    }
  }

  // R1 open question 2: a silent tracked receiver never blocks release silently.
  fun CheckReceiverLiveness(now: int) {
    var i: int;
    var receiver: int;
    if (!config.reliable || config.receiverLivenessTimeoutUs <= 0) {
      return;
    }
    i = 0;
    while (i < sizeof(rxTracked)) {
      receiver = rxTracked[i];
      if (now - rxLastSeen[receiver] >= config.receiverLivenessTimeoutUs * 1000) {
        if (!(receiver in rxStaleAnnounced) || !rxStaleAnnounced[receiver]) {
          announce eReceiverStale, (receiver = receiver, sinceNs = rxLastSeen[receiver]);
          rxStaleAnnounced[receiver] = true;
        }
      }
      i = i + 1;
    }
  }

  fun ReassignId() {
    var newId: int;
    send transport, eUnregisterNode, id;
    // Caller-supplied candidate draw (R6.3), constrained to differ from the
    // contested ID; the helper library outside the core provides distribution.
    newId = (id + 1 + choose(9)) % 10;
    id = newId;
    config.id = id;
    send transport, eRegisterNode, (id = id, node = this);
    discoveryRetry = 0;
    idState = ID_CANDIDATE;
    SendDiscovery(1);
  }

  // R6.5: change_id is legal only at quiescence (empty send queue and retry
  // window) and resets sender and receiver state, followed by the normal
  // ID_REQUEST/ID_ESTABLISHED flow.
  fun ChangeId(newId: int) {
    if (sizeof(queue) > 0 || sizeof(retryFrames) > 0) {
      announce eFrameError, (origin = id, reason = 20);
      return;
    }
    send transport, eUnregisterNode, id;
    id = newId;
    config.id = id;
    send transport, eRegisterNode, (id = id, node = this);
    nextSequence = config.initialSequence;
    sequenceWrapped = config.initialWrapped;
    retryFrames = default(map[int, tCarrotFrame]);
    retryCounts = default(map[int, int]);
    lastSent = default(map[int, int]);
    retryRequested = default(map[int, bool]);
    frameSent = default(map[int, bool]);
    framesQueued = 0;
    framesAcked = 0;
    expected = default(map[int, int]);
    pending = default(map[int, map[int, tCarrotFrame]]);
    pendingHoleSince = default(map[int, int]);
    delivered = default(map[int, seq[int]]);
    lateDelivered = default(map[int, seq[int]]);
    assemblyActive = default(map[int, bool]);
    assemblyChunk = default(map[int, int]);
    assemblyPayload = default(map[int, seq[int]]);
    assemblyOrigin = default(map[int, int]);
    assemblyFirst = default(map[int, int]);
    hybridCount = default(map[int, int]);
    latestDelivered = default(map[int, int]);
    epochKnown = default(map[int, bool]);
    epochBit = default(map[int, bool]);
    backwardRun = default(map[int, int]);
    gapOpen = default(map[int, bool]);
    gapFirst = default(map[int, int]);
    gapCount = default(map[int, int]);
    gapReportedNs = default(map[int, int]);
    holdoffDue = default(map[int, int]);
    gapAdvanced = default(map[int, bool]);
    holeDeclared = default(map[int, bool]);
    rxTracked = default(seq[int]);
    rxAcked = default(map[int, map[int, bool]]);
    rxLastSeen = default(map[int, int]);
    rxStaleAnnounced = default(map[int, bool]);
    advSlots = default(map[int, int]);
    advBytes = default(map[int, int]);
    unackedBytes = 0;
    holeDeclared = default(map[int, bool]);
    conflictDue = -1;
    discoveryRetry = 0;
    if (config.dynamicDiscovery) {
      idState = ID_CANDIDATE;
      SendDiscovery(1);
    } else {
      idState = ID_ESTABLISHED;
      SendDiscovery(0);
    }
  }

  fun SendDiscovery(kind: int) {
    var info: tDiscoveryInfo;
    var ordinal: int;
    ordinal = discoveryRetry;
    while (ordinal >= 256) {
      ordinal = ordinal - 256;
    }
    info = (
      sender = id,
      established = kind == 0,
      conflict = kind == 2,
      announceRequest = false,
      idRequest = kind == 1,
      retryOrdinal = ordinal,
      originNs = nowNs
    );
    discoveryRetry = discoveryRetry + 1;
    if (kind == 0) {
      lastEstablishedAnnouncementNs = nowNs;
      establishedAnnouncementSent = true;
    }
    announce eDiscoverySent, CarrotDiscoveryFrame(info);
    SendDataFrames(CarrotSingleton(CarrotDiscoveryFrame(info)));
  }
}
