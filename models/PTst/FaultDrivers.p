machine MalformedWireTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      var frame: tCarrotFrame;
      var bytes: seq[int];
      var datagram: tCarrotDatagram;
      transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = false));
      receiverConfig = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      payload = FeaturePayload(2, 10);
      frame = CarrotDataFrame(1, 0, 0, false, false, 0, false, false, payload, 0);

      send receiver, eWireDatagram, (bytes = default(seq[int]), batched = false, mtu = 256);
      bytes = CarrotEncodeFrame(frame);
      bytes[24] = bytes[24] + 1;
      send receiver, eWireDatagram, (bytes = bytes, batched = false, mtu = 256);
      bytes = CarrotEncodeFrame(frame);
      bytes += (sizeof(bytes), 0);
      send receiver, eWireDatagram, (bytes = bytes, batched = false, mtu = 256);

      datagram = (frames = CarrotSingleton(frame), batched = true, mtu = 256);
      bytes = CarrotEncodeDatagram(datagram);
      bytes[0] = bytes[0] + 1;
      send receiver, eWireDatagram, (bytes = bytes, batched = true, mtu = 256);
      bytes = CarrotEncodeDatagram(datagram);
      bytes += (sizeof(bytes), 0);
      send receiver, eWireDatagram, (bytes = bytes, batched = true, mtu = 256);
      bytes = CarrotEncodeFrame(frame);
      send receiver, eWireDatagram, (bytes = bytes, batched = false, mtu = 1);
      goto Done;
    }
  }
  state Done {
  }
}

machine BatchLossTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 60, batchEnabled = true, dropEnabled = true));
      senderConfig = CarrotDefaultConfig(1);
      receiverConfig = CarrotDefaultConfig(2);
      senderConfig.strategy = TX_STRATEGY;
      senderConfig.retryEnabled = true;
      senderConfig.totalRetries = 1;
      senderConfig.retryPeriodUs = 1;
      receiverConfig.strategy = TX_STRATEGY;
      receiverConfig.retryEnabled = true;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      payload = FeaturePayload(1, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = FeaturePayload(1, 20);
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

machine PartialFlushTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(1);
      receiverConfig = CarrotDefaultConfig(2);
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      send transport, eSetPartial, (enabled = true, after = 1);
      WaitForTransport(transport, this);
      payload = FeaturePayload(1, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = FeaturePayload(1, 20);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = FeaturePayload(1, 30);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      goto Done;
    }
  }
  state Done {
  }
}

machine AllRecoveryTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 60, batchEnabled = true, dropEnabled = true));
      senderConfig = CarrotDefaultConfig(1);
      receiverConfig = CarrotDefaultConfig(2);
      senderConfig.strategy = TX_STRATEGY;
      senderConfig.stalePolicy = ALL_POLICY;
      senderConfig.retryEnabled = true;
      senderConfig.totalRetries = 1;
      senderConfig.retryPeriodUs = 1;
      senderConfig.retryWindow = 2;
      receiverConfig.strategy = TX_STRATEGY;
      receiverConfig.stalePolicy = ALL_POLICY;
      receiverConfig.retryEnabled = true;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      payload = FeaturePayload(1, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = FeaturePayload(1, 20);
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

machine ReorderTimeoutTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      var frame: tCarrotFrame;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      receiverConfig = CarrotDefaultConfig(2);
      receiverConfig.retryEnabled = true;
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      payload = FeaturePayload(2, 10);
      frame = CarrotDataFrame(1, 2, 0, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      send receiver, eReorderTimeout, 1;
      frame = CarrotDataFrame(1, 1, 0, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      goto Done;
    }
  }
  state Done {
  }
}

machine BufferFullTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(1);
      receiverConfig = CarrotDefaultConfig(2);
      senderConfig.queueCapacity = 1;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      payload = FeaturePayload(1, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = FeaturePayload(1, 20);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      goto Done;
    }
  }
  state Done {
  }
}
