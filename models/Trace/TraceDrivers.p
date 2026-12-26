machine RetryTraceScenario {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var senderConfig: tCarrotConfig;
      var payload: seq[int];
      transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = true));
      senderConfig = CarrotDefaultConfig(1);
      senderConfig.strategy = TX_STRATEGY;
      senderConfig.retryEnabled = true;
      senderConfig.totalRetries = 1;
      senderConfig.retryPeriodUs = 1;
      senderConfig.retryWindow = 2;
      sender = new CoreNode((config = senderConfig, transport = transport));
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
