fun RunFanout(receiverCount: int, drop: bool, observer: machine) {
  var transport: UdpTransport;
  var sender: CoreNode;
  var receiver: CoreNode;
  var senderConfig: tCarrotConfig;
  var receiverConfig: tCarrotConfig;
  var payload: seq[int];
  var i: int;

  transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = drop));
  senderConfig = CarrotDefaultConfig(1);
  sender = new CoreNode((config = senderConfig, transport = transport));
  i = 0;
  while (i < receiverCount) {
    receiverConfig = CarrotDefaultConfig(i + 2);
    receiver = new CoreNode((config = receiverConfig, transport = transport));
    i = i + 1;
  }
  WaitForParticipantCount(transport, observer, receiverCount + 1);
  announce eExpectDeliveries, receiverCount;
  payload = FeaturePayload(1, 10);
  send sender, eQueueMessage, (payload = payload, originNs = 0);
  send sender, eFlush;
}

fun RunManyToMany(nodeCount: int, observer: machine) {
  var transport: UdpTransport;
  var node: CoreNode;
  var nodeConfig: tCarrotConfig;
  var nodes: seq[machine];
  var payload: seq[int];
  var i: int;

  transport = new UdpTransport((mtu = 256, batchEnabled = true, dropEnabled = false));
  nodes = default(seq[machine]);
  i = 0;
  while (i < nodeCount) {
    nodeConfig = CarrotDefaultConfig(i + 1);
    node = new CoreNode((config = nodeConfig, transport = transport));
    nodes += (sizeof(nodes), node);
    i = i + 1;
  }
  WaitForParticipantCount(transport, observer, nodeCount);
  announce eExpectDeliveries, nodeCount * (nodeCount - 1);

  i = 0;
  while (i < nodeCount) {
    payload = FeaturePayload(1, 10 + i);
    send nodes[i], eQueueMessage, (payload = payload, originNs = 0);
    send nodes[i], eFlush;
    i = i + 1;
  }
}

machine Fanout3Test {
  start state Init {
    entry {
      RunFanout(3, false, this);
      goto Done;
    }
  }
  state Done {
  }
}

machine Fanout4Test {
  start state Init {
    entry {
      RunFanout(4, false, this);
      goto Done;
    }
  }
  state Done {
  }
}

machine FanoutLossTest {
  start state Init {
    entry {
      RunFanout(3, true, this);
      goto Done;
    }
  }
  state Done {
  }
}

machine Many3Test {
  start state Init {
    entry {
      RunManyToMany(3, this);
      goto Done;
    }
  }
  state Done {
  }
}

machine Many4Test {
  start state Init {
    entry {
      RunManyToMany(4, this);
      goto Done;
    }
  }
  state Done {
  }
}
