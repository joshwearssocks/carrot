// Deterministic mock-feedback scenarios for retry and reliable behavior.
machine RxTimerMockLossTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.retryEnabled = true;
      config.retryPeriodUs = 1;
      config.retryWindow = 1;
      sender = new CoreNode((config = config, transport = transport));
      send transport, eSetObserver, (observer = this, expected = 1);
      receive {
        case eTransportReady: { }
      }
      payload = FeaturePayload(4, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      // per-entry exponential backoff: 1us, +2us, +4us
      send sender, eRetryDue, 1000;
      send sender, eRetryDue, 3000;
      send sender, eRetryDue, 7000;
      goto Done;
    }
  }
  state Done {
  }
}

machine RxNackMockLossTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      var payload: seq[int];
      var nackInfo: tAckInfo;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.retryEnabled = true;
      config.retryPeriodUs = 1;
      config.retryWindow = 1;
      sender = new CoreNode((config = config, transport = transport));
      send transport, eSetObserver, (observer = this, expected = 1);
      receive {
        case eTransportReady: { }
      }
      payload = FeaturePayload(4, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      nackInfo = (receiver = 2, origin = 1, sequence = 0, ok = false, late = false, skipped = true, cumulative = false, missed = 1, rxNs = 0, hasTimestamp = false, timeMisalign = true, flowControl = false, freeSlots = 0, freeBytes = 0);
      send sender, eFrame, CarrotAckFrame(nackInfo);
      send sender, eRetryDue, 1000;
      goto Done;
    }
  }
  state Done {
  }
}

machine ReliableTxMockLossTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      var payload: seq[int];
      var negativeAckInfo: tAckInfo;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.strategy = TX_STRATEGY;
      config.retryEnabled = true;
      config.reliable = true;
      config.totalRetries = 0;
      config.retryPeriodUs = 1;
      config.retryWindow = 1;
      sender = new CoreNode((config = config, transport = transport));
      send transport, eSetObserver, (observer = this, expected = 1);
      receive {
        case eTransportReady: { }
      }
      payload = FeaturePayload(4, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      negativeAckInfo = (receiver = 2, origin = 1, sequence = 0, ok = false, late = false, skipped = false, cumulative = false, missed = 0, rxNs = 0, hasTimestamp = false, timeMisalign = true, flowControl = false, freeSlots = 0, freeBytes = 0);
      send sender, eFrame, CarrotAckFrame(negativeAckInfo);
      // per-entry exponential backoff: 1us, +2us, +4us
      send sender, eRetryDue, 1000;
      send sender, eRetryDue, 3000;
      send sender, eRetryDue, 7000;
      goto Done;
    }
  }
  state Done {
  }
}

machine ReliableHybridMockLossTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.strategy = HYBRID_STRATEGY;
      config.retryEnabled = true;
      config.reliable = true;
      config.totalRetries = 0;
      config.retryPeriodUs = 1;
      config.retryWindow = 1;
      sender = new CoreNode((config = config, transport = transport));
      send transport, eSetObserver, (observer = this, expected = 1);
      receive {
        case eTransportReady: { }
      }
      payload = FeaturePayload(4, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      send sender, eRetryDue, 1000;
      send sender, eRetryDue, 3000;
      goto Done;
    }
  }
  state Done {
  }
}

machine LargeGapTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var config: tCarrotConfig;
      var frame: tCarrotFrame;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(2);
      config.retryEnabled = false;
      config.reorderWindow = 1;
      receiver = new CoreNode((config = config, transport = transport));
      send transport, eSetObserver, (observer = this, expected = 1);
      receive {
        case eTransportReady: { }
      }
      frame = CarrotDataFrame(1, 1000, 0, false, false, 0, false, false, FeaturePayload(1, 10), 0);
      send receiver, eFrame, frame;
      goto Done;
    }
  }
  state Done {
  }
}

machine NoRetryNackObservabilityTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      var first: tCarrotFrame;
      var later: tCarrotFrame;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(1);
      receiverConfig = CarrotDefaultConfig(2);
      receiverConfig.reorderWindow = 2;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      announce eExpectDeliveries, 1;
      payload = FeaturePayload(1, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = FeaturePayload(1, 20);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = FeaturePayload(1, 30);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      first = CarrotDataFrame(1, 0, 0, false, false, 0, false, false, FeaturePayload(1, 10), 0);
      later = CarrotDataFrame(1, 2, 0, false, false, 0, false, false, FeaturePayload(1, 30), 0);
      send receiver, eFrame, first;
      send receiver, eFrame, later;
      // R2: frame 2 is within the reorder window, so it is buffered silently;
      // the loss report follows the reorder timeout, not the first reordering.
      send receiver, eReorderTimeout, 1;
      send sender, eRetryDue, 1000;
      goto Done;
    }
  }
  state Done {
  }
}

machine AckSuppressesRetryTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var config: tCarrotConfig;
      var payload: seq[int];
      var ackInfo: tAckInfo;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      config = CarrotDefaultConfig(1);
      config.strategy = TX_STRATEGY;
      config.retryEnabled = true;
      config.reliable = true;
      config.totalRetries = 0;
      config.retryPeriodUs = 1;
      config.retryWindow = 1;
      sender = new CoreNode((config = config, transport = transport));
      send transport, eSetObserver, (observer = this, expected = 1);
      receive {
        case eTransportReady: { }
      }
      payload = FeaturePayload(4, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      ackInfo = (receiver = 2, origin = 1, sequence = 0, ok = true, late = false, skipped = false, cumulative = false, missed = 0, rxNs = 0, hasTimestamp = false, timeMisalign = true, flowControl = false, freeSlots = 0, freeBytes = 0);
      send sender, eFrame, CarrotAckFrame(ackInfo);
      send sender, eRetryDue, 1000;
      goto Done;
    }
  }
  state Done {
  }
}
