machine FifteenFlushTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      var i: int;
      transport = new UdpTransport((mtu = 128, batchEnabled = true, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(1);
      receiverConfig = CarrotDefaultConfig(2);
      senderConfig.queueCapacity = 15;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      i = 0;
      while (i < 15) {
        payload = FeaturePayload(1, 10 + i);
        send sender, eQueueMessage, (payload = payload, originNs = 0);
        i = i + 1;
      }
      send sender, eFlush;
      goto Done;
    }
  }
  state Done {
  }
}

machine Gap300Test {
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
      receiverConfig.reorderWindow = 400;
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      payload = FeaturePayload(1, 10);
      frame = CarrotDataFrame(1, 300, 0, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      // R2: in-window reordering is silent; the gap is declared on the reorder
      // timeout, coalesced into one metric event and chunked NACK reports.
      send receiver, eReorderTimeout, 1;
      goto Done;
    }
  }
  state Done {
  }
}

machine MessageTimeoutTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      var frame: tCarrotFrame;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      receiverConfig = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      payload = FeaturePayload(2, 10);
      frame = CarrotDataFrame(1, 0, 1, true, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      send receiver, eMessageTimeout, 1;
      frame = CarrotDataFrame(1, 1, 2, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      goto Done;
    }
  }
  state Done {
  }
}

machine ReassemblyFullTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      var frame: tCarrotFrame;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      receiverConfig = CarrotDefaultConfig(2);
      receiverConfig.reassemblyBufferSize = 2;
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      payload = FeaturePayload(2, 10);
      frame = CarrotDataFrame(1, 0, 1, true, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      payload = FeaturePayload(1, 20);
      frame = CarrotDataFrame(1, 1, 2, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      goto Done;
    }
  }
  state Done {
  }
}

machine EmptyMessageTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      var frame: tCarrotFrame;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      receiverConfig = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      payload = default(seq[int]);
      frame = CarrotDataFrame(1, 0, 0, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      goto Done;
    }
  }
  state Done {
  }
}

machine SenderWrapTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      senderConfig = CarrotDefaultConfig(99);
      receiverConfig = CarrotDefaultConfig(100);
      senderConfig.initialSequence = 65535;
      receiverConfig.initialSequence = 65535;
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
