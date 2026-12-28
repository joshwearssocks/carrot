// Safety monitors for the spec 2026-07 changes: gap reporting on detection,
// REQUEST_ACK, reliable watermark safety, and receiver flow control.

// RX silence under the 2026-07 spec: no positive data ACK (only loss reports for
// detected gaps, and no reply at all to unflagged duplicates). Replaces the
// pre-change NoAckSeen expectation for RX duplicate scenarios.
spec RxOnlyLossReports observes eAckSent {
  start state Init {
    on eAckSent do (frame: tCarrotFrame) {
      assert frame.skipped, "RX strategy emitted a positive acknowledgement without REQUEST_ACK";
    }
  }
}

// D1: a detected range reports once. Per (origin, firstMissing) at most one loss
// report; pure reordering must never produce a second report for the same range.
spec DetectReportsOnce observes eAckSent {
  var counts: map[int, int];

  start state Init {
    on eAckSent do (frame: tCarrotFrame) {
      var key: int;
      if (!frame.skipped) {
        return;
      }
      key = frame.origin * 65536 + frame.sequence;
      if (!(key in counts)) {
        counts[key] = 0;
      }
      counts[key] = counts[key] + 1;
      assert counts[key] <= 1, "Detected range reported more than once before resolution";
    }
  }
}

// Progress: three frames delivered (reorder scenarios deliver 0,1,2).
spec FlowDeliverThree observes eDelivered {
  var count: int;

  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eDelivered do (message: tCarrotMessage) {
      count = count + 1;
      if (count == 3) {
        goto Done;
      }
    }
  }

  state Done {
    ignore eDelivered;
  }
}

// D2 (hybrid): the first acknowledgement is the immediate cumulative watermark
// covering the flagged frame (sequence 1), not an interval or teardown artifact.
spec FlowReqAckHybridProgress observes eAckSent {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eAckSent do (frame: tCarrotFrame) {
      assert frame.cumulative && !frame.skipped && frame.sequence == 1,
        "First hybrid ACK must be the REQUEST_ACK-forced watermark for sequence 1";
      goto Done;
    }
  }

  state Done {
    ignore eAckSent;
  }
}

// D2 (RX): exactly one frame acknowledgement, for the flagged frame only.
spec FlowReqAckRxProgress observes eAckSent {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eAckSent do (frame: tCarrotFrame) {
      assert !frame.cumulative && !frame.skipped && frame.ok && frame.sequence == 1,
        "RX must emit a single frame acknowledgement for the REQUEST_ACK frame";
      goto Done;
    }
  }

  state Done {
    ignore eAckSent;
  }
}

// D3 (spec 7.1): a cumulative ACK watermark must never reach or pass an
// unresolved hole. A skipped report opens the hole for (receiver, origin); the
// hole closes only when delivery covers it.
spec WatermarkBelowHole observes eAckSent, eDelivered {
  var holes: map[int, int];

  start state Init {
    on eAckSent do (frame: tCarrotFrame) {
      var key: int;
      key = frame.receiver * 100000 + frame.origin;
      if (frame.skipped) {
        if (!(key in holes)) {
          holes[key] = frame.sequence;
        }
      } else if (frame.cumulative) {
        assert !(key in holes) || frame.sequence < holes[key],
          "Cumulative ACK watermark reached an unresolved hole (reliable must not abandon through the watermark)";
      }
    }

    on eDelivered do (message: tCarrotMessage) {
      var key: int;
      key = message.receiver * 100000 + message.sender;
      if ((key in holes) &&
          message.firstSequence <= holes[key] &&
          holes[key] <= message.lastSequence) {
        holes -= (key);
      }
    }
  }
}

// Progress: the reliable receiver recovers the hole and delivers sequence 3.
spec ReliableWatermarkRecover observes eDelivered {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eDelivered do (message: tCarrotMessage) {
      if (message.lastSequence == 3) {
        goto Done;
      }
    }
  }

  state Done {
    ignore eDelivered;
  }
}

// D4 (spec 6.4): after a headroom advertisement, new (non-retry) data sends must
// keep unacknowledged outstanding within the minimum advertised slots. Sends
// issued before the first advertisement are grandfathered.
spec FlowClampHonored observes eFlowAdvertised, eDatagramSent, eFrameReleased {
  var armed: bool;
  var haveCap: bool;
  var cap: int;
  var framesSent: int;
  var released: int;

  start state Init {
    on eFlowAdvertised do (advert: (receiver: int, freeSlots: int, freeBytes: int)) {
      armed = true;
      if (!haveCap || advert.freeSlots < cap) {
        cap = advert.freeSlots;
        haveCap = true;
      }
    }

    on eDatagramSent do (datagram: tCarrotDatagram) {
      var i: int;
      i = 0;
      while (i < sizeof(datagram.frames)) {
        if (datagram.frames[i].kind == DATA_FRAME && !datagram.frames[i].retry) {
          framesSent = framesSent + 1;
          if (armed && cap >= 0) {
            assert framesSent - released <= cap,
              "Reliable sender exceeded advertised receiver headroom";
          }
        }
        i = i + 1;
      }
    }

    on eFrameReleased do (released_: (sender: int, sequence: int)) {
      released = released + 1;
    }
  }
}

// Progress: the advertised clamp actually blocks queueing (window-full result).
spec FlowClampBlocksProgress observes eFlowAdvertised, eFrameError {
  var armed: bool;

  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eFlowAdvertised do (advert: (receiver: int, freeSlots: int, freeBytes: int)) {
      armed = true;
    }

    on eFrameError do (error: tFrameError) {
      if (armed && error.reason == 7) {
        goto Done;
      }
    }
  }

  state Done {
    ignore eFlowAdvertised, eFrameError;
  }
}

// Negative: absent advertisement, or non-reliable senders, must never produce a
// window-full rejection in these small-window scenarios.
spec FlowNoQueueReject observes eFrameError {
  start state Init {
    on eFrameError do (error: tFrameError) {
      assert error.reason != 7, "Queueing was clamped without advertised headroom";
    }
  }
}
