// Comprehensive abstract Carrot core node model.
// Time is represented in nanoseconds; configuration durations are converted from us.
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
  var ackReceived: int;
  var lossReportsReceived: int;
  var retriesSent: int;
  var retryExhausted: int;
  var retryEvicted: int;
  var framesQueued: int;
  var framesAcked: int;
  var expected: map[int, int];
  var pending: map[int, map[int, tCarrotFrame]];
  var delivered: map[int, seq[int]];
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

  start state Init {
    entry(input: (config: tCarrotConfig, transport: machine)) {
      config = input.config;
      id = config.id;
      assert config.retryWindow > 0 && config.retryWindow < 32768, "Invalid retry window";
      assert config.reorderWindow > 0 && config.reorderWindow < 32768, "Invalid reorder window";
      assert config.hybridAckInterval > 0, "Hybrid ACK interval must be positive";
      assert config.maxFrameSize > 24, "Data header exceeds maximum frame size";
      assert config.queueCapacity > 0, "Queue capacity must be positive";
      assert config.reassemblyBufferSize >= 0, "Invalid reassembly buffer size";
      assert !config.reliable || (config.strategy != RX_STRATEGY && config.retryEnabled), "Reliable requires TX/hybrid and retry";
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
      latencyCount = 0;
      latencySum = 0;
      latencyMin = 0;
      latencyMax = 0;
      invalidLatencyCount = 0;
      discoveryRetry = 0;
      lastEstablishedAnnouncementNs = 0;
      establishedAnnouncementSent = false;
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
      QueueMessage(request.payload, request.originNs);
    }

    on eQueueMessageNow do (payload: seq[int]) {
      QueueMessage(payload, nowNs);
    }

    on eFlush do {
      SendDataFrames(queue);
      queue = default(seq[tCarrotFrame]);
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
        announce eFrameError, (origin = id, reason = 12);
        return;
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
      OnRetryDue(timeNs);
    }

    on eHybridFlush do {
      FlushHybridAcks();
    }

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
      if (origin == id) {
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

  fun RetryEnabled(): bool {
    return config.retryEnabled;
  }

  fun TrackingEnabled(): bool {
    return config.strategy != RX_STRATEGY || RetryEnabled();
  }

  fun Unacknowledged(): int {
    return framesQueued - framesAcked;
  }

  fun EnsureOrigin(origin: int) {
    if (!(origin in expected)) {
      expected[origin] = config.initialSequence;
    }
    if (!(origin in pending)) {
      pending[origin] = default(map[int, tCarrotFrame]);
    }
    if (!(origin in delivered)) {
      delivered[origin] = default(seq[int]);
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
    while (sizeof(delivered[origin]) > config.reorderWindow * 2) {
      delivered[origin] -= (0);
    }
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
      return;
    }

    EnsureOrigin(frame.sender);
    origin = frame.sender;
    if (frame.crc != CarrotCrc(frame.payload)) {
      announce eFrameError, (origin = origin, reason = 1);
      return;
    }

    expectedSequence = expected[origin];
    if (IsDelivered(origin, frame.sequence) || frame.sequence in pending[origin]) {
      if (config.strategy != RX_STRATEGY) {
        SendFrameAck(frame, DataIsLate(frame));
      }
      return;
    }

    if (frame.sequence == expectedSequence) {
      AcceptData(frame);
      expected[origin] = CarrotNextSequence(expectedSequence);
      ReleasePending(origin);
      MaybeHybridAck(frame);
    } else {
      distance = CarrotSequenceDistance(expectedSequence, frame.sequence);
      if (distance < 32768 && distance <= config.reorderWindow) {
        pending[origin][frame.sequence] = frame;
        if (distance > 0) {
          ReportGap(origin, expectedSequence, distance);
        }
      } else if (distance < 32768 && frame.chunk == 0) {
        ReportGap(origin, expectedSequence, distance);
        ResetAssembly(origin);
        ClearPending(origin);
        expected[origin] = frame.sequence;
        AcceptData(frame);
        expected[origin] = CarrotNextSequence(frame.sequence);
        ReleasePending(origin);
        MaybeHybridAck(frame);
      } else {
        if (distance < 32768) {
          ReportGap(origin, expectedSequence, distance);
        }
        announce eFrameError, (origin = origin, reason = 2);
      }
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
      timeMisalign = !config.clockSync || nowNs < frame.originNs
    );
    SendAck(CarrotAckFrame(info));
  }

  fun MaybeHybridAck(frame: tCarrotFrame) {
    var info: tAckInfo;
    var acknowledgementSequence: int;
    if (config.strategy != HYBRID_STRATEGY) {
      return;
    }
    EnsureOrigin(frame.sender);
    hybridCount[frame.sender] = hybridCount[frame.sender] + 1;
    if (hybridCount[frame.sender] >= config.hybridAckInterval || (frame.chunk > 0 && !frame.more)) {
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
        timeMisalign = !config.clockSync || nowNs < frame.originNs
      );
      SendAck(CarrotAckFrame(info));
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
          timeMisalign = !config.clockSync
        );
        SendAck(CarrotAckFrame(info));
        hybridCount[origin] = 0;
      }
      i = i + 1;
    }
  }

  fun ReportGap(origin: int, firstMissing: int, count: int) {
    // ACK/NACK reporting is observability in every mode. Retry only controls
    // whether the sender acts on a loss report.
    SendGap(origin, firstMissing, count);
  }

  fun SendGap(origin: int, firstMissing: int, count: int) {
    var remaining: int;
    var first: int;
    var chunkCount: int;
    var info: tAckInfo;
    // Report the complete range once; NACK chunking does not require
    // duplicating the metric event for every chunk.
    announce eGapDetected, (origin = origin, firstMissing = firstMissing, count = count);
    remaining = count;
    first = firstMissing;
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
        timeMisalign = !config.clockSync
      );
      SendAck(CarrotAckFrame(info));
      first = first + chunkCount;
      if (first >= 65536) {
        first = first - 65536;
      }
      remaining = remaining - chunkCount;
    }
  }

  fun SendAck(frame: tCarrotFrame) {
    announce eAckSent, frame;
    send transport, eSendAck, frame;
  }

  fun AcceptAck(frame: tCarrotFrame) {
    var sequences: seq[int];
    var i: int;
    var sequence: int;
    var offset: int;
    if (frame.origin != id) {
      return;
    }
    if (frame.skipped) {
      lossReportsReceived = lossReportsReceived + 1;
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
    sequences = keys(retryFrames);
    i = 0;
    while (i < sizeof(sequences)) {
      sequence = sequences[i];
      if (frame.cumulative) {
        if (CarrotSeqOlderOrEqual(sequence, frame.sequence)) {
          if (sequence in retryFrames) {
            framesAcked = framesAcked + 1;
          }
          RemoveRetry(sequence);
        }
      } else if (sequence == frame.sequence) {
        if (sequence in retryFrames) {
          framesAcked = framesAcked + 1;
        }
        RemoveRetry(sequence);
      }
      i = i + 1;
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

  fun QueueMessage(payload: seq[int], originNs: int) {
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
      QueueOneFrame(payload, originNs, 0, 0, 0, false);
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
      QueueOneFrame(payload, originNs, offset, length, chunk, more);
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
      retryEvicted = retryEvicted + 1;
    }
  }

  fun QueueOneFrame(
    payload: seq[int],
    originNs: int,
    offset: int,
    length: int,
    chunk: int,
    more: bool
  ) {
    var frame: tCarrotFrame;
    var sequence: int;
    var chunkPayload: seq[int];
    if (RetryEnabled() && config.strategy == RX_STRATEGY && sizeof(retryFrames) >= config.retryWindow) {
      EvictOldestRxRetry();
    }
    if (RetryEnabled() && config.strategy != RX_STRATEGY && sizeof(retryFrames) >= config.retryWindow) {
      announce eFrameError, (origin = id, reason = 7);
      return;
    }
    if (sizeof(queue) >= config.queueCapacity) {
      announce eFrameError, (origin = id, reason = 9);
      return;
    }
    sequence = nextSequence;
    chunkPayload = CarrotSlicePayload(payload, offset, length);
    frame = CarrotDataFrame(
      id,
      sequence,
      chunk,
      more,
      false,
      0,
      sequenceWrapped && sequence == 0,
      !config.clockSync,
      chunkPayload,
      originNs
    );
    queue += (sizeof(queue), frame);
    if (TrackingEnabled()) {
      framesQueued = framesQueued + 1;
      retryFrames[sequence] = frame;
      retryCounts[sequence] = 0;
      lastSent[sequence] = nowNs;
      retryRequested[sequence] = false;
    }
    if (sequence == 65535) {
      nextSequence = 0;
      sequenceWrapped = true;
    } else {
      nextSequence = sequence + 1;
    }
  }

  fun OnRetryDue(timeNs: int) {
    var sequences: seq[int];
    var i: int;
    var sequence: int;
    var retry: tCarrotFrame;
    var rxOnly: bool;
    nowNs = timeNs;
    if (!RetryEnabled()) {
      return;
    }
    rxOnly = config.strategy == RX_STRATEGY;
    sequences = keys(retryFrames);
    i = 0;
    while (i < sizeof(sequences)) {
      sequence = sequences[i];
      if (retryRequested[sequence] || (!rxOnly && nowNs - lastSent[sequence] >= config.retryPeriodUs * 1000)) {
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
          lastSent[sequence] = nowNs;
          retryRequested[sequence] = false;
          SendDataFrames(CarrotSingleton(retry));
          retriesSent = retriesSent + 1;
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
    ReportGap(origin, expected[origin], firstDistance);
    expected[origin] = first;
    ReleasePending(origin);
  }

  fun AcceptDiscovery(frame: tCarrotFrame) {
    if (frame.idRequest && frame.sender != id) {
      SendDiscovery(0);
      return;
    }
    if (frame.sender == id) {
      if (idState == ID_CANDIDATE && (frame.idRequest || frame.established)) {
        ReassignId();
      } else if (frame.established && idState == ID_ESTABLISHED) {
        idState = ID_CONFLICT_STATE;
        announce eFrameError, (origin = id, reason = 8);
      } else if (frame.idRequest && idState == ID_ESTABLISHED) {
        SendDiscovery(2);
      } else if (frame.conflict) {
        idState = ID_CONFLICT_STATE;
        announce eFrameError, (origin = id, reason = 8);
      }
      return;
    }
    if (frame.announceRequest && idState == ID_ESTABLISHED) {
      SendDiscovery(0);
    }
    if (frame.timeAnnounce) {
      nowNs = frame.originNs;
      config.clockSync = true;
    }
  }

  fun ReassignId() {
    send transport, eUnregisterNode, id;
    id = choose(10);
    config.id = id;
    send transport, eRegisterNode, (id = id, node = this);
    discoveryRetry = 0;
    idState = ID_CANDIDATE;
    SendDiscovery(1);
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
      timeAnnounce = false,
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
