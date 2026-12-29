// Geometry drivers for the D5/D6/D7 proposal: repair pacing budgets, reliable
// window slow-start, and the receiver-buffer overflow model.
//
// Phase transitions use a transport probe round-trip for determinism: the
// probe is answered strictly after the transport processed all earlier
// commands from this machine (per-pair FIFO). PEx forbids `receive` inside
// loop bodies, so scenario phases are recursive state machines.
//
// Multi-buffer scenarios follow one schedule:
//   phase 1 (clean):  8 messages, one per period round, full drain -> every
//                     round doubles the effective window (D6) and empties the
//                     retry ring via acknowledgements;
//   phase 2 (stall):  the remaining messages are queued and the receiver
//                     socket is stalled; timeout repairs accumulate (D5);
//   phase 3 (resume): full drain; the transfer must complete.

fun GeometryReliableSender(id: int, window: int): tCarrotConfig {
  var config: tCarrotConfig;
  config = CarrotDefaultConfig(id);
  config.strategy = HYBRID_STRATEGY;
  config.retryEnabled = true;
  config.reliable = true;
  config.totalRetries = 0;
  config.retryPeriodUs = 10;
  config.retryWindow = window;
  config.reorderWindow = window * 2;
  return config;
}

fun GeometryHybridReceiver(id: int, reorder: int): tCarrotConfig {
  var config: tCarrotConfig;
  config = CarrotDefaultConfig(id);
  config.strategy = HYBRID_STRATEGY;
  config.reorderWindow = reorder;
  config.hybridAckInterval = 1;
  return config;
}

fun GeometryRound(sender: CoreNode, receiver: CoreNode, transport: UdpTransport,
                  timeNs: int, drainCredit: int) {
  send sender, eFlush;
  send transport, eDrainBuffers, (dest = 1, credit = drainCredit);
  send transport, eDrainBuffers, (dest = 2, credit = drainCredit);
  send receiver, ePoll, timeNs;
  send sender, ePoll, timeNs;
}

// ---------- D6: slow-start growth on a clean path ----------

machine GeomSlowStartTest {
  var sender: CoreNode;
  var timeNs: int;
  var message: int;

  start state Init {
    entry {
      // Sender-only geometry: cumulative acknowledgements are injected
      // directly (per-pair FIFO with the queue/flush/poll stream), so the
      // RETRY_PERIOD boundaries are provably clean of retransmissions and
      // the window must double every round: floor(2) -> 4 -> 8 (cap).
      sender = new CoreNode((config = GeometryReliableSender(1, 8),
        transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false))));
      goto Stream;
    }
  }

  state Stream {
    entry {
      send sender, eQueueMessage,
        (payload = FeaturePayload(message, 8), originNs = timeNs);
      send sender, eFlush;
      send sender, eFrame, CarrotAckFrame(FlowAck(2, 1, message, true, false, 0, 0));
      timeNs = timeNs + 10001;
      send sender, ePoll, timeNs;
      message = message + 1;
      if (message < 12) {
        goto Stream;
      }
      announce eMarker, 0;
      goto Done;
    }
  }

  state Done { }
}

// ---------- shared multi-phase stall scenario body -------------------------
//
// The three machines below differ only in constants:
//   pacing test:     window 16, capacity 64 (safe)      -> no drops, complete
//   unsafe overflow: window 16, capacity 8  (2:1 unsafe) -> drop burst, complete
//   safe derived:    window 24, capacity 48 (D7 1:2)     -> no drops, complete

machine GeomStallPacingTest {
  var transport: UdpTransport;
  var sender: CoreNode;
  var receiver: CoreNode;
  var timeNs: int;
  var round: int;
  var message: int;
  var phase: int;

  start state Init {
    entry {
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      sender = new CoreNode((config = GeometryReliableSender(1, 16), transport = transport));
      receiver = new CoreNode((config = GeometryHybridReceiver(2, 32), transport = transport));
      send transport, eSetBuffers, 64;
      announce eExpectDeliveries, 12;
      send transport, eTransportProbe, this;
      goto Sync;
    }
  }

  state Sync {
    entry {
      receive {
        case eTransportProbeAck: {
          if (phase == 0) {
            goto CleanRound;
          }
          if (phase == 1) {
            goto StalledRound;
          }
          if (phase == 2) {
            goto ResumeRound;
          }
          announce eMarker, 0;
          goto Done;
        }
      }
    }
  }

  // Phase 1: one message per period round, full drain; 8 rounds double the
  // window 2 -> 4 -> 8 -> 16 and leave the ring empty.
  state CleanRound {
    entry {
      timeNs = timeNs + 10001;
      send sender, eQueueMessage, (payload = FeaturePayload(message, 12), originNs = timeNs);
      message = message + 1;
      GeometryRound(sender, receiver, transport, timeNs, 64);
      if (message == 8) {
        phase = 1;
        send transport, eSetStall, (dest = 2, stalled = true);
      }
      send transport, eTransportProbe, this;
      goto Sync;
    }
  }

  // Phase 2: queue the remaining four messages and keep pumping timers;
  // timeout repairs accumulate behind the stall, capped at the budget.
  state StalledRound {
    entry {
      if (message < 12) {
        send sender, eQueueMessage, (payload = FeaturePayload(message, 12), originNs = timeNs);
        message = message + 1;
      }
      if (round < 5) {
        round = round + 1;
        timeNs = timeNs + 10001;
        send sender, eFlush;
        send sender, ePoll, timeNs;
        send transport, eTransportProbe, this;
        goto Sync;
      }
      phase = 2;
      send transport, eSetStall, (dest = 2, stalled = false);
      send transport, eTransportProbe, this;
      goto Sync;
    }
  }

  state ResumeRound {
    entry {
      if (round < 30) {
        round = round + 1;
        timeNs = timeNs + 10001;
        GeometryRound(sender, receiver, transport, timeNs, 256);
        send transport, eTransportProbe, this;
        goto Sync;
      }
      send transport, eTransportProbe, this;
      phase = 3;
      goto Sync;
    }
  }

  state Done { }
}

// D7 negative control: capacity (8) below RETRY_WINDOW (16). The stalled
// socket overflows with NEW frames: the drop burst is the modeled session-6
// failure; D5/D6 repair it to completion afterwards.
machine GeomUnsafeOverflowTest {
  var transport: UdpTransport;
  var sender: CoreNode;
  var receiver: CoreNode;
  var timeNs: int;
  var round: int;
  var message: int;
  var phase: int;

  start state Init {
    entry {
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      sender = new CoreNode((config = GeometryReliableSender(1, 16), transport = transport));
      receiver = new CoreNode((config = GeometryHybridReceiver(2, 16), transport = transport));
      send transport, eSetBuffers, 8;
      announce eExpectDeliveries, 24;
      send transport, eTransportProbe, this;
      goto Sync;
    }
  }

  state Sync {
    entry {
      receive {
        case eTransportProbeAck: {
          if (phase == 0) {
            goto CleanRound;
          }
          if (phase == 1) {
            goto StalledRound;
          }
          if (phase == 2) {
            goto ResumeRound;
          }
          announce eMarker, 0;
          goto Done;
        }
      }
    }
  }

  state CleanRound {
    entry {
      timeNs = timeNs + 10001;
      send sender, eQueueMessage, (payload = FeaturePayload(message, 8), originNs = timeNs);
      message = message + 1;
      GeometryRound(sender, receiver, transport, timeNs, 64);
      if (message == 8) {
        phase = 1;
        send transport, eSetStall, (dest = 2, stalled = true);
      }
      send transport, eTransportProbe, this;
      goto Sync;
    }
  }

  // Phase 2: 16 messages admitted into an 8-frame stalled socket: eight NEW
  // frames overflow and are dropped (BufferDropObserved). Repairs accrue at
  // the budget while the socket stays full.
  state StalledRound {
    entry {
      if (message < 24) {
        send sender, eQueueMessage, (payload = FeaturePayload(message, 8), originNs = timeNs);
        message = message + 1;
      }
      if (round < 10) {
        round = round + 1;
        timeNs = timeNs + 10001;
        send sender, eFlush;
        send sender, ePoll, timeNs;
        send transport, eTransportProbe, this;
        goto Sync;
      }
      phase = 2;
      send transport, eSetStall, (dest = 2, stalled = false);
      send transport, eTransportProbe, this;
      goto Sync;
    }
  }

  state ResumeRound {
    entry {
      // Application-level backpressure: keep offering one message per round
      // until the egress window drains the backlog.
      if (message < 24) {
        send sender, eQueueMessage, (payload = FeaturePayload(message, 8), originNs = timeNs);
        message = message + 1;
      }
      if (round < 70) {
        round = round + 1;
        timeNs = timeNs + 10001;
        GeometryRound(sender, receiver, transport, timeNs, 256);
        send transport, eTransportProbe, this;
        goto Sync;
      }
      send transport, eTransportProbe, this;
      phase = 3;
      goto Sync;
    }
  }

  state Done { }
}

// D7 safe geometry: capacity = 2 x RETRY_WINDOW (window 24, capacity 48).
// Identical schedule; zero drops and full delivery.
machine GeomSafeDerivedTest {
  var transport: UdpTransport;
  var sender: CoreNode;
  var receiver: CoreNode;
  var timeNs: int;
  var round: int;
  var message: int;
  var phase: int;

  start state Init {
    entry {
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      sender = new CoreNode((config = GeometryReliableSender(1, 24), transport = transport));
      receiver = new CoreNode((config = GeometryHybridReceiver(2, 48), transport = transport));
      send transport, eSetBuffers, 48;
      announce eExpectDeliveries, 24;
      send transport, eTransportProbe, this;
      goto Sync;
    }
  }

  state Sync {
    entry {
      receive {
        case eTransportProbeAck: {
          if (phase == 0) {
            goto CleanRound;
          }
          if (phase == 1) {
            goto StalledRound;
          }
          if (phase == 2) {
            goto ResumeRound;
          }
          announce eMarker, 0;
          goto Done;
        }
      }
    }
  }

  state CleanRound {
    entry {
      timeNs = timeNs + 10001;
      send sender, eQueueMessage, (payload = FeaturePayload(message, 8), originNs = timeNs);
      message = message + 1;
      GeometryRound(sender, receiver, transport, timeNs, 64);
      if (message == 8) {
        phase = 1;
        send transport, eSetStall, (dest = 2, stalled = true);
      }
      send transport, eTransportProbe, this;
      goto Sync;
    }
  }

  state StalledRound {
    entry {
      if (message < 24) {
        send sender, eQueueMessage, (payload = FeaturePayload(message, 8), originNs = timeNs);
        message = message + 1;
      }
      if (round < 10) {
        round = round + 1;
        timeNs = timeNs + 10001;
        send sender, eFlush;
        send sender, ePoll, timeNs;
        send transport, eTransportProbe, this;
        goto Sync;
      }
      phase = 2;
      send transport, eSetStall, (dest = 2, stalled = false);
      send transport, eTransportProbe, this;
      goto Sync;
    }
  }

  state ResumeRound {
    entry {
      // Application-level backpressure: keep offering one message per round
      // until the egress window drains the backlog.
      if (message < 24) {
        send sender, eQueueMessage, (payload = FeaturePayload(message, 8), originNs = timeNs);
        message = message + 1;
      }
      if (round < 70) {
        round = round + 1;
        timeNs = timeNs + 10001;
        GeometryRound(sender, receiver, transport, timeNs, 256);
        send transport, eTransportProbe, this;
        goto Sync;
      }
      send transport, eTransportProbe, this;
      phase = 3;
      goto Sync;
    }
  }

  state Done { }
}

// ---------- R2 cliff documentation: late frames beyond the reorder window --

machine GeomLateBeyondWindowTest {
  start state Init {
    entry {
      var transport: UdpTransport;
      var receiver: CoreNode;
      var sequence: int;
      transport = new UdpTransport((mtu = 256, batchEnabled = false, dropEnabled = false));
      receiver = new CoreNode((config = GeometryHybridReceiver(2, 8), transport = transport));
      announce eExpectDeliveries, 8;
      sequence = 0;
      while (sequence < 4) {
        send receiver, eFrame, CarrotDataFrame(
          1, sequence, 0, false, false, 0, false, false, FeaturePayload(sequence, 8), 0);
        sequence = sequence + 1;
      }
      // A jump to sequence 12 (distance 12 > reorder window 8) declares the
      // gap and advances past the skipped range.
      while (sequence < 16) {
        if (sequence >= 12) {
          send receiver, eFrame, CarrotDataFrame(
            1, sequence, 0, false, false, 0, false, false, FeaturePayload(sequence, 8), 0);
        }
        sequence = sequence + 1;
      }
      send receiver, ePoll, 20000;
      // The skipped range arrives late, after the declaration advanced past
      // it: never delivered (unrecoverable by design).
      sequence = 4;
      while (sequence < 12) {
        send receiver, eFrame, CarrotDataFrame(
          1, sequence, 0, false, false, 0, false, false, FeaturePayload(sequence, 8), 0);
        sequence = sequence + 1;
      }
      send receiver, ePoll, 40000;
      announce eMarker, 0;
      goto Done;
    }
  }
  state Done { }
}


