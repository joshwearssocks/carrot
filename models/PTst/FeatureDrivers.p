fun FeaturePayload(length: int, value: int): seq[int] {
  var payload: seq[int];
  var i: int;
  payload = default(seq[int]);
  i = 0;
  while (i < length) {
    payload += (sizeof(payload), value + i);
    i = i + 1;
  }
  return payload;
}

machine FragmentationTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 64, batchEnabled = false, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(1);
      receiverConfig = CarrotDefaultConfig(2);
      senderConfig.maxFrameSize = 30;
      receiverConfig.maxFrameSize = 30;
      senderConfig.reassemblyBufferSize = 32;
      receiverConfig.reassemblyBufferSize = 32;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      payload = FeaturePayload(14, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      goto Done;
    }
  }
  state Done {
  }
}

machine RetryTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = true));
      senderConfig = CarrotDefaultConfig(1);
      receiverConfig = CarrotDefaultConfig(2);
      senderConfig.strategy = TX_STRATEGY;
      senderConfig.retryEnabled = true;
      senderConfig.totalRetries = 2;
      senderConfig.retryPeriodUs = 1;
      senderConfig.retryWindow = 4;
      receiverConfig.strategy = TX_STRATEGY;
      receiverConfig.retryEnabled = true;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      payload = FeaturePayload(4, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      send sender, eRetryDue, 2000;
      send sender, eRetryDue, 4000;
      send sender, eRetryDue, 6000;
      goto Done;
    }
  }
  state Done {
  }
}

machine HybridTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 64, batchEnabled = true, dropEnabled = true));
      senderConfig = CarrotDefaultConfig(1);
      receiverConfig = CarrotDefaultConfig(2);
      senderConfig.strategy = HYBRID_STRATEGY;
      senderConfig.retryEnabled = true;
      senderConfig.totalRetries = 1;
      senderConfig.retryPeriodUs = 1;
      senderConfig.retryWindow = 4;
      senderConfig.maxFrameSize = 30;
      receiverConfig.strategy = HYBRID_STRATEGY;
      receiverConfig.retryEnabled = true;
      receiverConfig.maxFrameSize = 30;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      payload = FeaturePayload(14, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      send sender, eRetryDue, 2000;
      send sender, eRetryDue, 4000;
      goto Done;
    }
  }
  state Done {
  }
}

machine WrapTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      var frame: tCarrotFrame;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      receiverConfig = CarrotDefaultConfig(2);
      receiverConfig.initialSequence = 65535;
      receiverConfig.initialWrapped = true;
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      payload = FeaturePayload(2, 10);
      frame = CarrotDataFrame(1, 65535, 0, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      frame = CarrotDataFrame(1, 0, 0, false, false, 0, true, false, payload, 0);
      send receiver, eFrame, frame;
      goto Done;
    }
  }
  state Done {
  }
}

param pPolicy: int;
param pSync: bool;

machine QoSTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      var frame: tCarrotFrame;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      receiverConfig = CarrotDefaultConfig(2);
      receiverConfig.clockSync = pSync;
      receiverConfig.latencyDeadlineUs = 10;
      if (pPolicy == 0) {
        receiverConfig.stalePolicy = DROP_POLICY;
      } else if (pPolicy == 1) {
        receiverConfig.stalePolicy = ALL_POLICY;
      } else {
        receiverConfig.stalePolicy = LATEST_POLICY;
      }
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      send receiver, eClockTick, 20000;
      payload = FeaturePayload(2, 10);
      frame = CarrotDataFrame(1, 0, 0, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      goto Done;
    }
  }
  state Done {
  }
}

machine DiscoveryCollisionTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var node: CoreNode;
      var nodeConfig: tCarrotConfig;
      var frame: tCarrotFrame;
      var info: tDiscoveryInfo;
      transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = false));
      nodeConfig = CarrotDefaultConfig(1);
      nodeConfig.dynamicDiscovery = true;
      node = new CoreNode((config = nodeConfig, transport = transport));
      // R6: a candidate never responds to probes. A real collision appears as an
      // established announcement for the candidate's ID: abandon, back off within
      // [DISCOVERY_BACKOFF_MIN_US, MAX], then re-enter as a fresh candidate.
      info = (sender = 1, established = true, conflict = false, announceRequest = false,
        idRequest = false, retryOrdinal = 0, originNs = 0);
      frame = CarrotDiscoveryFrame(info);
      send node, eFrame, frame;
      // Before the backoff minimum there must be no rebind; after the maximum the
      // fresh candidate probe must appear.
      send node, ePoll, 50000000;
      send node, ePoll, 2000000000;
      goto Done;
    }
  }
  state Done {
  }
}

machine DiscoveryTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var first: CoreNode;
      var second: CoreNode;
      var firstConfig: tCarrotConfig;
      var secondConfig: tCarrotConfig;
      var frame: tCarrotFrame;
      var info: tDiscoveryInfo;
      transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = false));
      firstConfig = CarrotDefaultConfig(1);
      secondConfig = CarrotDefaultConfig(2);
      firstConfig.dynamicDiscovery = true;
      first = new CoreNode((config = firstConfig, transport = transport));
      second = new CoreNode((config = secondConfig, transport = transport));
      WaitForTransport(transport, this);
      send first, eDiscoveryWindowElapsed, 1;
      info = (sender = 1, established = true, conflict = false, announceRequest = false,
        idRequest = false, retryOrdinal = 0, originNs = 0);
      frame = CarrotDiscoveryFrame(info);
      send first, eFrame, frame;
      info = (sender = 1, established = false, conflict = false, announceRequest = true,
        idRequest = false, retryOrdinal = 0, originNs = 0);
      frame = CarrotDiscoveryFrame(info);
      send second, eFrame, frame;
      info = (sender = 1, established = false, conflict = false, announceRequest = false,
        idRequest = true, retryOrdinal = 0, originNs = 0);
      frame = CarrotDiscoveryFrame(info);
      send second, eFrame, frame;
      goto Done;
    }
  }
  state Done {
  }
}
