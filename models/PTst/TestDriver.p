fun WaitForParticipantCount(transport: UdpTransport, observer: machine, expected: int) {
  send transport, eSetObserver, (observer = observer, expected = expected);
  receive {
    case eTransportReady: { }
  }
}

// Blocks until one feedback frame destined for the given origin has been
// routed by the transport, so scenario timings are enqueued after the
// sender has demonstrably entered its participant/feedback phase.
fun WaitForAckFor(transport: UdpTransport, observer: machine, origin: int) {
  send transport, eWatchAck, (observer = observer, origin = origin);
  receive {
    case eAckRouted: { }
  }
}

fun WaitForTransport(transport: UdpTransport, observer: machine) {
  send transport, eSetObserver, (observer = observer, expected = 2);
  receive {
    case eTransportReady: { }
  }
}

param pMtu: int;
param pDrop: bool;
param pBatch: bool;

machine CoreUdpTest {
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
      send transport, eRegisterNode, (id = 1, node = sender);
      send transport, eRegisterNode, (id = 2, node = receiver);
      WaitForTransport(transport, this);

      payload = default(seq[int]);
      payload += (0, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = default(seq[int]);
      payload += (0, 20);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = default(seq[int]);
      payload += (0, 30);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      goto Done;
    }
  }
  state Done {
  }
}

machine CoreEdgeTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];
      var frame: tCarrotFrame;

      transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = false));
      receiverConfig = CarrotDefaultConfig(2);
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      payload = default(seq[int]);
      payload += (0, 10);

      frame = CarrotDataFrame(1, 0, 0, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      send receiver, eFrame, frame;
      frame = CarrotDataFrame(1, 2, 0, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      frame = CarrotDataFrame(1, 1, 0, false, false, 0, false, false, payload, 0);
      send receiver, eFrame, frame;
      goto Done;
    }
  }
  state Done {
  }
}

machine ConfiguredCarrotTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var sender: CoreNode;
      var receiver: CoreNode;
      var senderConfig: tCarrotConfig;
      var receiverConfig: tCarrotConfig;
      var payload: seq[int];

      transport = new UdpTransport((mtu = pMtu, batchEnabled = pBatch, dropEnabled = pDrop));
      senderConfig = CarrotDefaultConfig(1);
      receiverConfig = CarrotDefaultConfig(2);
      sender = new CoreNode((config = senderConfig, transport = transport));
      receiver = new CoreNode((config = receiverConfig, transport = transport));
      send transport, eRegisterNode, (id = 1, node = sender);
      send transport, eRegisterNode, (id = 2, node = receiver);
      WaitForTransport(transport, this);

      payload = default(seq[int]);
      payload += (0, 10);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = default(seq[int]);
      payload += (0, 20);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      payload = default(seq[int]);
      payload += (0, 30);
      send sender, eQueueMessage, (payload = payload, originNs = 0);
      send sender, eFlush;
      goto Done;
    }
  }
  state Done {
  }
}
