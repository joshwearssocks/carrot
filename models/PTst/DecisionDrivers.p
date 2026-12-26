machine DiscoveryPeriodZeroTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var node: CoreNode;
      var nodeConfig: tCarrotConfig;
      var frame: tCarrotFrame;
      var info: tDiscoveryInfo;
      transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = false));
      nodeConfig = CarrotDefaultConfig(1);
      nodeConfig.discoveryAnnouncePeriodUs = 0;
      node = new CoreNode((config = nodeConfig, transport = transport));
      send node, eClockTick, 2000000;
      send node, eDiscoveryWindowElapsed, 1;
      send node, eDiscoveryWindowElapsed, 1;
      info = (sender = 2, established = false, conflict = false, announceRequest = true,
        idRequest = false, timeAnnounce = false, retryOrdinal = 0, originNs = 0);
      frame = CarrotDiscoveryFrame(info);
      send node, eFrame, frame;
      goto Done;
    }
  }
  state Done {
  }
}

machine CoreTimeTest {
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
      senderConfig.clockSync = true;
      receiverConfig.clockSync = true;
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      WaitForTransport(transport, this);
      send sender, eClockTick, 5000;
      payload = FeaturePayload(1, 10);
      send sender, eQueueMessageNow, payload;
      send sender, eFlush;
      goto Done;
    }
  }
  state Done {
  }
}
