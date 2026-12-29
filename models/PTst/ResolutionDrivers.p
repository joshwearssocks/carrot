// Scenario drivers for SPEC_REVIEW resolutions R1-R10.
// Pairs each behavior with the monitors in PSpec/ResolutionSafety.p.

fun ResInject(receiver: CoreNode, sender: int, sequence: int, isRetry: bool, rollover: bool) {
  var ordinal: int;
  ordinal = 0;
  if (isRetry) {
    ordinal = 1;
  }
  send receiver, eFrame, CarrotDataFrame(
    sender, sequence, 0, false, isRetry, ordinal, rollover, false,
    FeaturePayload(1, (sequence % 190) + 10), 0);
}

fun ResInjectNack(node: CoreNode, receiverId: int, origin: int, sequence: int, missed: int) {
  var info: tAckInfo;
  info = (receiver = receiverId, origin = origin, sequence = sequence, ok = false,
    late = false, skipped = true, cumulative = false, missed = missed, rxNs = 0,
    hasTimestamp = false, timeMisalign = true, flowControl = false, freeSlots = 0, freeBytes = 0);
  send node, eFrame, CarrotAckFrame(info);
}

// ---------- R4 duplicate recognition ----------

// TX receiver ACKs a duplicate of an already-delivered frame even when the
// delivered history is minimal (F7 shape: recognition is half-space based).
machine DupAckTxTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      var i: int;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.strategy = TX_STRATEGY;
      config.historyOverride = 1;
      receiver = new CoreNode((config = config, transport = transport));
      i = 0;
      while (i < 6) {
        ResInject(receiver, 1, i, false, false);
        i = i + 1;
      }
      send receiver, eMarker, 2;
      ResInject(receiver, 1, 2, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// Hybrid receiver answers a duplicate with a cumulative ACK at expected - 1
// (R4 release-assist bonus; releases the whole lost-ACK backlog).
machine DupAckHybridTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      var i: int;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.strategy = HYBRID_STRATEGY;
      config.hybridAckInterval = 16;
      config.historyOverride = 1;
      receiver = new CoreNode((config = config, transport = transport));
      i = 0;
      while (i < 5) {
        ResInject(receiver, 1, i, false, false);
        i = i + 1;
      }
      send receiver, eMarker, 4;
      ResInject(receiver, 1, 2, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// RX strategy duplicates (pending-buffer and backward) are silently discarded.
machine DupSilentRxTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = config, transport = transport));
      announce eExpectDeliveries, 3;
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 2, false, false);
      ResInject(receiver, 1, 2, false, false);
      ResInject(receiver, 1, 1, false, false);
      ResInject(receiver, 1, 0, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// TX duplicate hitting the pending buffer: not re-buffered, frame-ACKed.
machine DupPendingAckTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.strategy = TX_STRATEGY;
      receiver = new CoreNode((config = config, transport = transport));
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 2, false, false);
      send receiver, eMarker, 2;
      ResInject(receiver, 1, 2, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// CRC-invalid frame: error path only, never ACKed (sender must keep retrying).
machine CrcDupNoAckTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      var frame: tCarrotFrame;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.strategy = TX_STRATEGY;
      receiver = new CoreNode((config = config, transport = transport));
      frame = CarrotDataFrame(1, 3, 0, false, false, 0, false, false, FeaturePayload(2, 77), 0);
      frame.payload[0] = frame.payload[0] + 7;
      send receiver, eFrame, frame;
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// Full-stack F7 regression: reliable hybrid sender retains a frame whose
// periodic ACK has not fired; the receiver's retransmission arrives as a
// duplicate and its cumulative watermark ACK releases the retained frame with
// no delivered history involved. After release, further polls must be quiet.
machine HybridF7ReleaseTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(1);
      senderConfig.strategy = HYBRID_STRATEGY;
      senderConfig.retryEnabled = true;
      senderConfig.reliable = true;
      senderConfig.totalRetries = 0;
      senderConfig.retryPeriodUs = 1;
      senderConfig.retryWindow = 4;
      senderConfig.hybridAckInterval = 16;
      receiverConfig = CarrotDefaultConfig(2);
      receiverConfig.strategy = HYBRID_STRATEGY;
      receiverConfig.hybridAckInterval = 16;
      receiverConfig.historyOverride = 1;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 42), originNs = 0);
      send sender, eFlush;
      send sender, ePoll, 2000;
      send sender, ePoll, 4000;
      send sender, ePoll, 6000;
      send sender, ePoll, 8000;
            goto Done;
    }
  }
  state Done { }
}

// Skipped frame arriving late under each stale policy (param): DROP discards,
// ALL delivers exactly once, LATEST discards (superseded).
param pLatePolicy: int;

machine LateArrivalTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.reorderWindow = 1;
      if (pLatePolicy == 0) {
        config.stalePolicy = DROP_POLICY;
      } else if (pLatePolicy == 1) {
        config.stalePolicy = ALL_POLICY;
      } else {
        config.stalePolicy = LATEST_POLICY;
      }
      receiver = new CoreNode((config = config, transport = transport));
      if (pLatePolicy == 1) {
        announce eExpectDeliveries, 3;
      } else {
        announce eExpectDeliveries, 2;
      }
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 3, false, false);
      ResInject(receiver, 1, 1, false, false);
      ResInject(receiver, 1, 1, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// Half-space boundary arithmetic (R4.5/R5/R10.7): param bases place the test at
// the sequence-space middle and just before the wrap.
param pBaseSeq: int;

machine HalfSpaceBoundaryTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      var i: int;
      var expected: int;
      var backward: int;
      var forward: int;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.initialSequence = pBaseSeq;
      receiver = new CoreNode((config = config, transport = transport));
      announce eExpectDeliveries, 101;
      i = 0;
      while (i < 100) {
        ResInject(receiver, 1, (pBaseSeq + i) % 65536, false, false);
        i = i + 1;
      }
      expected = (pBaseSeq + 100) % 65536;
      backward = (expected + 32768) % 65536;
      forward = (expected + 32767) % 65536;
      // exactly at the backward boundary (distance 32768): duplicate, no delivery
      ResInject(receiver, 1, backward, false, false);
      // far forward out-of-window: declare-and-advance, delivered (101st)
      ResInject(receiver, 1, forward, false, false);
      // expected - 1 boundary duplicate and a non-advancing backward frame
      ResInject(receiver, 1, forward, false, false);
      ResInject(receiver, 1, (forward + 65535) % 65536, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// ---------- R5 session identity ----------

// Sticky epoch bit 1 -> 0: definite new instance, atomic slot reset, the
// triggering frame is accepted as the first frame of the new session.
machine EpochRestartTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      var i: int;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.initialSequence = 5;
      receiver = new CoreNode((config = config, transport = transport));
      announce eExpectDeliveries, 6;
      i = 5;
      while (i < 9) {
        ResInject(receiver, 1, i, false, true);
        i = i + 1;
      }
      // restarted instance: bit cleared, sequences jump
      ResInject(receiver, 1, 20, false, false);
      ResInject(receiver, 1, 21, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// Receiver idle across the sender's first wrap: sticky bit 0 -> 1 continues
// the instance; frames on both sides of the wrap are delivered in order.
machine EpochWrapIdleTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var i: int;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(99);
      senderConfig.initialSequence = 65534;
      receiverConfig = CarrotDefaultConfig(100);
      receiverConfig.initialSequence = 65534;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      announce eExpectDeliveries, 4;
      i = 0;
      while (i < 4) {
        send sender, eQueueMessage, (payload = FeaturePayload(1, 30 + i), originNs = 0);
        i = i + 1;
      }
      send sender, eFlush;
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// K=2 consecutive-run rule: a restarted instance with the same sticky bit is
// detected within K+1 frames and its frames are delivered (blackhole freedom).
machine K2DetectTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      var i: int;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = config, transport = transport));
      announce eExpectDeliveries, 11;
      i = 0;
      while (i < 6) {
        ResInject(receiver, 1, i, false, false);
        i = i + 1;
      }
      // restarted instance, same sticky bit: first backward frame discarded,
      // the second consecutive advancing frame triggers the reset
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 1, false, false);
      ResInject(receiver, 1, 2, false, false);
      ResInject(receiver, 1, 3, false, false);
      ResInject(receiver, 1, 4, false, false);
      ResInject(receiver, 1, 5, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// Negative suppression: reorders, duplicates, and retransmissions within the
// window must never trigger a slot reset.
machine K2SuppressTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      var i: int;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = config, transport = transport));
      announce eExpectDeliveries, 5;
      i = 0;
      while (i < 4) {
        ResInject(receiver, 1, i, false, false);
        i = i + 1;
      }
      ResInject(receiver, 1, 2, false, false);
      // a retransmission of the next sequence is exempt from the run detector
      ResInject(receiver, 1, 3, true, false);
      // non-advancing backward frames must not build a run
      ResInject(receiver, 1, 2, false, false);
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 2, false, false);
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 4, false, false);
      ResInject(receiver, 1, 3, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// Per-origin isolation: restarting one sender resets only that origin's slot.
machine MultiSenderRestartTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = config, transport = transport));
      announce eExpectDeliveries, 9;
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 1, false, false);
      ResInject(receiver, 1, 2, false, false);
      ResInject(receiver, 3, 10, false, false);
      ResInject(receiver, 3, 11, false, false);
      ResInject(receiver, 3, 12, false, false);
      // origin 1 restarts (K=2 rule fires); origin 3 is untouched
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 1, false, false);
      ResInject(receiver, 1, 2, false, false);
      ResInject(receiver, 3, 13, false, false);
      // a duplicate from origin 3 must stay suppressed after origin 1's reset
      ResInject(receiver, 3, 11, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// ---------- R2 gap declaration ----------

// Benign in-window reordering is completely silent (supersedes the F2
// expectation of a NACK at the first out-of-order frame).
machine ReorderSilentTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = config, transport = transport));
      announce eExpectDeliveries, 4;
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 2, false, false);
      ResInject(receiver, 1, 3, false, false);
      ResInject(receiver, 1, 1, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// A retransmission covering the declared range during the RX holdoff cancels
// the report entirely.
machine HoldoffCancelTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.reorderWindow = 2;
      config.nackReportDelayUs = 999;
      receiver = new CoreNode((config = config, transport = transport));
      announce eExpectDeliveries, 4;
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 3, false, false);
      // covering retransmissions arrive during the holdoff window
      ResInject(receiver, 1, 1, true, false);
      ResInject(receiver, 1, 2, true, false);
      send receiver, ePoll, 5000000;
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// A genuine loss is reported once the holdoff expires.
machine HoldoffReportTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.reorderWindow = 2;
      config.nackReportDelayUs = 999;
      receiver = new CoreNode((config = config, transport = transport));
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 3, false, false);
      // first poll: REORDER_TIMEOUT (50 ms) declares the gap and starts the
      // holdoff; second poll: past the holdoff, so the loss report must fire.
      send receiver, ePoll, 60000000;
      send receiver, ePoll, 61000000;
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// An unresolved range is re-declared at most once per REORDER_TIMEOUT
// (default 50 ms = 50,000,000 ns).
machine NackRedeclareTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.reorderWindow = 1;
      receiver = new CoreNode((config = config, transport = transport));
      ResInject(receiver, 1, 0, false, false);
      ResInject(receiver, 1, 3, false, false);
      send receiver, ePoll, 40000000;
      send receiver, ePoll, 95000000;
      send receiver, ePoll, 135000000;
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// ---------- R9 Queued -> Sent ----------

// Queued-but-never-flushed frames are never retry-eligible: a queue stall is
// backpressure owned by the application, not simulated loss.
machine QueueStallTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.strategy = TX_STRATEGY;
      config.retryEnabled = true;
      config.totalRetries = 1;
      config.retryPeriodUs = 1;
      config.retryWindow = 4;
      sender = new CoreNode((config = config, transport = transport));
      send sender, eQueueMessage, (payload = FeaturePayload(1, 10), originNs = 0);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 20), originNs = 0);
      send sender, ePoll, 500000000;
      ResInjectNack(sender, 9, 1, 0, 2);
      send sender, ePoll, 1000000000;
      send transport, eMarker, 0;
      send sender, ePoll, 1500000000;
      send transport, eMarker, 0;
      send transport, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// ---------- R3 retry pacing ----------

// One fast retransmit per frame, then a strict RETRY_PERIOD floor: a second
// loss report cannot purchase a second spacing exemption.
machine FastRetryPacingTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.strategy = TX_STRATEGY;
      config.retryEnabled = true;
      config.totalRetries = 3;
      config.retryPeriodUs = 1000;
      config.retryWindow = 4;
      sender = new CoreNode((config = config, transport = transport));
      send sender, eQueueMessage, (payload = FeaturePayload(1, 10), originNs = 0);
      send sender, eFlush;
      ResInjectNack(sender, 9, 1, 0, 1);
      send sender, ePoll, 500000;
      send transport, eMarker, 1;
      ResInjectNack(sender, 9, 1, 0, 1);
      send sender, ePoll, 700000;
      send transport, eMarker, 1;
      send sender, ePoll, 1600000;
      send transport, eMarker, 2;
      send transport, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// ---------- R1 per-receiver accounting ----------

// Reliable release requires every tracked receiver to acknowledge; the healthy
// receiver's ACK alone must not release the frame.
machine TwoReceiverReleaseTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var first: CoreNode;
      var second: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(1);
      senderConfig.strategy = TX_STRATEGY;
      senderConfig.retryEnabled = true;
      senderConfig.reliable = true;
      senderConfig.totalRetries = 0;
      senderConfig.retryPeriodUs = 1000;
      senderConfig.retryWindow = 4;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiverConfig = CarrotDefaultConfig(2);
      receiverConfig.strategy = TX_STRATEGY;
      first = new CoreNode((config = receiverConfig, transport = transport));
      receiverConfig = CarrotDefaultConfig(3);
      receiverConfig.strategy = TX_STRATEGY;
      second = new CoreNode((config = receiverConfig, transport = transport));
      WaitForParticipantCount(transport, this, 3);
      announce eExpectReleases, 1;
      send sender, eQueueMessage, (payload = FeaturePayload(1, 10), originNs = 0);
      send sender, eFlush;
            goto Done;
    }
  }
  state Done { }
}

// A non-participating receiver (candidate window: no announcements, no ACKs)
// stays outside the tracked set and must not block release.
machine NonParticipantReleaseTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var acker: CoreNode;
      var listener: CoreNode;
      var senderConfig: tCarrotConfig;
      var listenerConfig: tCarrotConfig;
      var ackerConfig: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(1);
      senderConfig.strategy = TX_STRATEGY;
      senderConfig.retryEnabled = true;
      senderConfig.reliable = true;
      senderConfig.totalRetries = 0;
      senderConfig.retryPeriodUs = 1000;
      senderConfig.retryWindow = 4;
      sender = new CoreNode((config = senderConfig, transport = transport));
      ackerConfig = CarrotDefaultConfig(2);
      ackerConfig.strategy = TX_STRATEGY;
      acker = new CoreNode((config = ackerConfig, transport = transport));
      listenerConfig = CarrotDefaultConfig(3);
      listenerConfig.dynamicDiscovery = true;
      listener = new CoreNode((config = listenerConfig, transport = transport));
      WaitForParticipantCount(transport, this, 3);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 10), originNs = 0);
      send sender, eFlush;
            goto Done;
    }
  }
  state Done { }
}

// A tracked receiver that stops feeding back must surface the liveness event
// (the application, not the protocol, decides eviction).
machine ReceiverStaleTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(1);
      senderConfig.strategy = TX_STRATEGY;
      senderConfig.retryEnabled = true;
      senderConfig.reliable = true;
      senderConfig.totalRetries = 0;
      senderConfig.retryPeriodUs = 1000;
      senderConfig.retryWindow = 4;
      senderConfig.receiverLivenessTimeoutUs = 1000;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiverConfig = CarrotDefaultConfig(2);
      receiverConfig.strategy = TX_STRATEGY;
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForParticipantCount(transport, this, 2);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 10), originNs = 0);
      send sender, eFlush;
      // Join the receiver through real feedback, then fall silent. Polls are
      // spaced far beyond the liveness timeout, so whichever poll first sees
      // the joined slot must raise the stale event regardless of wire order.
      WaitForAckFor(transport, this, 1);
      send sender, ePoll, 500000000;
      send sender, ePoll, 1000000000;
      send sender, ePoll, 1500000000;
      send sender, ePoll, 2000000000;
      goto Done;
    }
  }
  state Done { }
}

// R10.2/R5 accounting at a nonzero initial_sequence across the wrap: exact
// ACK matching releases every frame exactly once, and released frames are
// never retransmitted by later polls.
machine InitialSeqAccountingTest {
  var transport2: UdpTransport;
  var sender2: CoreNode;
  var i2: int;

  start state Init {
    entry {
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      transport2 = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(1);
      senderConfig.strategy = TX_STRATEGY;
      senderConfig.retryEnabled = true;
      senderConfig.reliable = true;
      senderConfig.totalRetries = 0;
      senderConfig.retryPeriodUs = 1;
      senderConfig.retryWindow = 4;
      senderConfig.initialSequence = 65534;
      receiverConfig = CarrotDefaultConfig(2);
      receiverConfig.strategy = HYBRID_STRATEGY;
      receiverConfig.hybridAckInterval = 1;
      receiverConfig.initialSequence = 65534;
      sender2 = new CoreNode((config = senderConfig, transport = transport2));
      new CoreNode((config = receiverConfig, transport = transport2));
      WaitForTransport(transport2, this);
      announce eExpectDeliveries, 3;
      i2 = 0;
      while (i2 < 3) {
        send sender2, eQueueMessage, (payload = FeaturePayload(1, 50 + i2), originNs = 0);
        i2 = i2 + 1;
      }
      i2 = 0;
      goto Pump;
    }
  }

  // slow-start egress: the backlog drains as acknowledgements grow the
  // effective window. Each flush is preceded by a transport probe
  // round-trip, which synchronizes the asynchronous acknowledgements
  // into the sender mailbox ahead of the flush.
  state Pump {
    entry {
      send sender2, ePoll, 5000 + i2 * 4000;
      send transport2, eTransportProbe, this;
      receive {
        case eTransportProbeAck: {
          send sender2, eFlush;
          i2 = i2 + 1;
          if (i2 < 12) {
            goto Pump;
          }
          goto Finish;
        }
      }
    }
  }

  state Finish {
    entry {
      send transport2, eTransportProbe, this;
      receive {
        case eTransportProbeAck: {
          goto Done;
        }
      }
    }
  }

  state Done { }
}

// ---------- R6 discovery ----------

// Response matrix: the established holder answers probes for its own ID and
// ANNOUNCE_REQUESTs; a non-holder probe is ignored by everyone; a
// candidate-window node responds to nothing.
machine DiscMatrixTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var holder: CoreNode;
      var candidate: CoreNode;
      var candidateConfig: tCarrotConfig;
      var frame: tCarrotFrame;
      var info: tDiscoveryInfo;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      holder = new CoreNode((config = CarrotDefaultConfig(1), transport = transport));
      candidateConfig = CarrotDefaultConfig(2);
      candidateConfig.dynamicDiscovery = true;
      candidate = new CoreNode((config = candidateConfig, transport = transport));
      WaitForTransport(transport, this);
      send holder, eMarker, 0;
      // probe for an ID nobody holds: neither node answers
      info = (sender = 3, established = false, conflict = false, announceRequest = false,
        idRequest = true, retryOrdinal = 0, originNs = 0);
      frame = CarrotDiscoveryFrame(info);
      send holder, eFrame, frame;
      send candidate, eFrame, frame;
      // probe for the holder's own ID: the holder answers ID_ESTABLISHED
      info = (sender = 1, established = false, conflict = false, announceRequest = false,
        idRequest = true, retryOrdinal = 0, originNs = 0);
      frame = CarrotDiscoveryFrame(info);
      send holder, eFrame, frame;
      // ANNOUNCE_REQUEST: every established holder answers after jitter
      info = (sender = 3, established = false, conflict = false, announceRequest = true,
        idRequest = false, retryOrdinal = 0, originNs = 0);
      frame = CarrotDiscoveryFrame(info);
      send holder, eFrame, frame;
      send holder, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// Candidate conflict: abandon, back off within [min, max], re-enter as a
// fresh candidate only after the draw expires.
machine CandidateBackoffTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var node: CoreNode;
      var nodeConfig: tCarrotConfig;
      var frame: tCarrotFrame;
      var info: tDiscoveryInfo;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      nodeConfig = CarrotDefaultConfig(1);
      nodeConfig.dynamicDiscovery = true;
      node = new CoreNode((config = nodeConfig, transport = transport));
      WaitForParticipantCount(transport, this, 1);
      info = (sender = 1, established = true, conflict = false, announceRequest = false,
        idRequest = false, retryOrdinal = 0, originNs = 0);
      frame = CarrotDiscoveryFrame(info);
      send node, eFrame, frame;
      // before the backoff minimum (100 ms) only the initial probe exists
      send node, ePoll, 50000000;
      send node, eMarker, 1;
      // after the backoff maximum (900 ms) the fresh candidate probe must exist
      send node, ePoll, 1500000000;
      send node, eMarker, 2;
      send node, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// change_id at non-quiescence is rejected with an error and changes nothing.
machine ChangeIdRejectTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.strategy = TX_STRATEGY;
      config.retryEnabled = true;
      config.retryWindow = 4;
      sender = new CoreNode((config = config, transport = transport));
      send sender, eQueueMessage, (payload = FeaturePayload(1, 10), originNs = 0);
      send sender, eChangeId, 5;
            goto Done;
    }
  }
  state Done { }
}

// change_id at quiescence resets state and re-establishes under the new ID.
machine ChangeIdAcceptTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.strategy = TX_STRATEGY;
      sender = new CoreNode((config = config, transport = transport));
      WaitForParticipantCount(transport, this, 1);
      send sender, eChangeId, 7;
            goto Done;
    }
  }
  state Done { }
}

// R6 addendum: a same-ID data frame raises the ID-conflict event and is still
// processed normally (delivery effects reported).
machine SameIdDataConflictTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = config, transport = transport));
      ResInject(receiver, 2, 0, false, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// R6.2: exactly one presence event per discovery frame on the wire.
machine PresenceAuditTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var first: CoreNode;
      var second: CoreNode;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      first = new CoreNode((config = CarrotDefaultConfig(1), transport = transport));
      second = new CoreNode((config = CarrotDefaultConfig(2), transport = transport));
      WaitForTransport(transport, this);
      // The audit counts every announcement on the wire against presence
      // events one-for-one from the first handshake exchange.
      send first, eClockTick, 2000000;
      send first, eDiscoveryWindowElapsed, 1;
      send second, eClockTick, 2000000;
      send second, eDiscoveryWindowElapsed, 2;
      goto Done;
    }
  }
  state Done { }
}

// ---------- R8 batch isolation ----------

// One unparseable entry and one CRC-corrupt entry in a four-entry batch: both
// good entries are still delivered; the failures are counted per entry.
machine BatchIsolationTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      var good0: tCarrotFrame;
      var good1: tCarrotFrame;
      var corrupt: tCarrotFrame;
      var bytes: seq[int];
      var entryBytes: seq[int];
      transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = config, transport = transport));
      good0 = CarrotDataFrame(1, 0, 0, false, false, 0, false, false, FeaturePayload(1, 11), 0);
      good1 = CarrotDataFrame(1, 1, 0, false, false, 0, false, false, FeaturePayload(1, 12), 0);
      corrupt = CarrotDataFrame(1, 2, 0, false, false, 0, false, false, FeaturePayload(1, 13), 0);

      bytes = CarrotU16(17234);
      bytes = CarrotAppendPayload(bytes, CarrotU16(256));
      bytes = CarrotAppendPayload(bytes, CarrotU32(4));
      entryBytes = CarrotEncodeFrame(good0);
      bytes = CarrotAppendPayload(bytes, CarrotU16(sizeof(entryBytes)));
      bytes = CarrotAppendPayload(bytes, entryBytes);
      entryBytes = CarrotU32(0);
      bytes = CarrotAppendPayload(bytes, CarrotU16(sizeof(entryBytes)));
      bytes = CarrotAppendPayload(bytes, entryBytes);
      entryBytes = CarrotEncodeFrame(corrupt);
      entryBytes[24] = entryBytes[24] + 3;
      bytes = CarrotAppendPayload(bytes, CarrotU16(sizeof(entryBytes)));
      bytes = CarrotAppendPayload(bytes, entryBytes);
      entryBytes = CarrotEncodeFrame(good1);
      bytes = CarrotAppendPayload(bytes, CarrotU16(sizeof(entryBytes)));
      bytes = CarrotAppendPayload(bytes, entryBytes);

      send receiver, eWireDatagram, (bytes = bytes, batched = true, mtu = 256);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}
