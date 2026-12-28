// Deterministic drivers for the spec 2026-07 changes: reporting on detection,
// REQUEST_ACK, reliable watermark safety, and flow-control advertisement.
// Reuses the direct-injection style of ResolutionDrivers.

fun FlowInject(receiver: CoreNode, sender: int, sequence: int, requestAck: bool) {
  var frame: tCarrotFrame;
  frame = CarrotDataFrame(
    sender, sequence, 0, false, false, 0, false, false,
    FeaturePayload(1, (sequence % 190) + 10), 0);
  frame.requestAck = requestAck;
  send receiver, eFrame, frame;
}

fun FlowAck(receiverId: int, origin: int, sequence: int, cumulative: bool,
            flow: bool, slots: int, bytesUnits: int): tAckInfo {
  var info: tAckInfo;
  info = (receiver = receiverId, origin = origin, sequence = sequence, ok = true,
    late = false, skipped = false, cumulative = cumulative, missed = 0, rxNs = 0,
    hasTimestamp = false, timeMisalign = false,
    flowControl = flow, freeSlots = slots, freeBytes = bytesUnits);
  return info;
}

// ---------- D1: reporting on detection ----------

// Hybrid receiver, frames 0,2,1 (1 arrives late): exactly one loss report at
// detection of the hole; resolution by arrival; no declaration.
machine FlowReorderHybridTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.strategy = HYBRID_STRATEGY;
      config.hybridAckInterval = 100;
      receiver = new CoreNode((config = config, transport = transport));
      FlowInject(receiver, 1, 0, false);
      FlowInject(receiver, 1, 2, false);
      FlowInject(receiver, 1, 1, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// RX strategy, same shape: one early report (default holdoff 0), no declaration.
machine FlowReorderRxTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = config, transport = transport));
      FlowInject(receiver, 1, 0, false);
      FlowInject(receiver, 1, 2, false);
      FlowInject(receiver, 1, 1, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// TX strategy, same shape.
machine FlowReorderTxTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.strategy = TX_STRATEGY;
      receiver = new CoreNode((config = config, transport = transport));
      FlowInject(receiver, 1, 0, false);
      FlowInject(receiver, 1, 2, false);
      FlowInject(receiver, 1, 1, false);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// D1 reporting bound: detection reports once at t=0; the timeout declaration at
// t=60 ms is the one permitted re-report; the t=100 ms poll falls inside the
// next REORDER_TIMEOUT and must stay silent. Exactly two reports total.
machine FlowReReportBoundTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.reorderWindow = 8;
      receiver = new CoreNode((config = config, transport = transport));
      FlowInject(receiver, 1, 0, false);
      FlowInject(receiver, 1, 2, false);
      send receiver, ePoll, 20000000;
      send receiver, ePoll, 60000000;
      send receiver, ePoll, 100000000;
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// ---------- D2: REQUEST_ACK ----------

// Hybrid with a large interval: an unflagged frame stays unacknowledged; the
// flagged frame forces the cumulative watermark immediately.
machine FlowReqAckHybridTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.strategy = HYBRID_STRATEGY;
      config.hybridAckInterval = 100;
      receiver = new CoreNode((config = config, transport = transport));
      FlowInject(receiver, 1, 0, false);
      FlowInject(receiver, 1, 1, true);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// RX stays silent for unflagged data and answers the flagged frame once.
machine FlowReqAckRxTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = config, transport = transport));
      FlowInject(receiver, 1, 0, false);
      FlowInject(receiver, 1, 1, true);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// ---------- D3: reliable watermark safety ----------

// Reliable hybrid receiver: frames 0,1 acknowledged; frame 2 lost; 3 arrives and
// detects the hole. Timeout declaration (t=60 ms) must not advance expected or
// let the watermark reach the hole. The retransmission of 2 resolves everything.
machine FlowReliableWatermarkTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.strategy = HYBRID_STRATEGY;
      config.retryEnabled = true;
      config.reliable = true;
      config.hybridAckInterval = 1;
      receiver = new CoreNode((config = config, transport = transport));
      FlowInject(receiver, 1, 0, false);
      FlowInject(receiver, 1, 1, false);
      FlowInject(receiver, 1, 3, false);
      send receiver, ePoll, 60000000;
      send receiver, ePoll, 120000000;
      FlowInject(receiver, 1, 2, true);
      send receiver, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// ---------- D4: flow control ----------

// Reliable sender, receiver advertises 2 free slots. After the first
// flow-control ACK the sender may queue only up to the advertised headroom;
// the third queue attempt must hit the window-full result.
machine FlowClampTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.strategy = HYBRID_STRATEGY;
      config.retryEnabled = true;
      config.reliable = true;
      config.retryWindow = 64;
      config.queueCapacity = 64;
      config.hybridAckInterval = 8;
      sender = new CoreNode((config = config, transport = transport));
      send sender, eQueueMessage, (payload = FeaturePayload(1, 10), originNs = 0);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 20), originNs = 0);
      send sender, eFlush;
      send sender, eFrame, CarrotAckFrame(FlowAck(2, 1, 0, true, true, 2, 1000));
      send sender, eQueueMessage, (payload = FeaturePayload(1, 30), originNs = 0);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 40), originNs = 0);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 50), originNs = 0);
      send sender, eFlush;
      send sender, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// Reliable sender, receiver never advertises: no clamp within the retry window.
machine FlowAbsentNoClampTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.strategy = HYBRID_STRATEGY;
      config.retryEnabled = true;
      config.reliable = true;
      config.retryWindow = 64;
      config.queueCapacity = 64;
      config.hybridAckInterval = 8;
      sender = new CoreNode((config = config, transport = transport));
      send sender, eQueueMessage, (payload = FeaturePayload(1, 10), originNs = 0);
      send sender, eFlush;
      send sender, eFrame, CarrotAckFrame(FlowAck(2, 1, 0, true, false, 0, 0));
      send sender, eQueueMessage, (payload = FeaturePayload(1, 30), originNs = 0);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 40), originNs = 0);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 50), originNs = 0);
      send sender, eFlush;
      send sender, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}

// Non-reliable sender ignores advertisements entirely (spec 6.4).
machine FlowNonReliableIgnoresTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.strategy = TX_STRATEGY;
      config.retryEnabled = true;
      config.retryWindow = 64;
      config.queueCapacity = 64;
      sender = new CoreNode((config = config, transport = transport));
      send sender, eQueueMessage, (payload = FeaturePayload(1, 10), originNs = 0);
      send sender, eFlush;
      send sender, eFrame, CarrotAckFrame(FlowAck(2, 1, 0, false, true, 0, 0));
      send sender, eQueueMessage, (payload = FeaturePayload(1, 30), originNs = 0);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 40), originNs = 0);
      send sender, eQueueMessage, (payload = FeaturePayload(1, 50), originNs = 0);
      send sender, eFlush;
      send sender, eScenarioEnd, 0;
      goto Done;
    }
  }
  state Done { }
}
