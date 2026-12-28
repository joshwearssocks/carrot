spec FifteenProgress observes eDelivered {
  var count: int;
  start state Init {
    entry {
      goto Waiting;
    }
  }
  hot state Waiting {
    on eDelivered do (message: tCarrotMessage) {
      count = count + 1;
      if (count == 15) {
        goto Done;
      }
    }
  }
  state Done {
    ignore eDelivered;
  }
}

spec OneMessageProgress observes eDelivered {
  start state Init {
    entry {
      goto Waiting;
    }
  }
  hot state Waiting {
    on eDelivered do (message: tCarrotMessage) {
      goto Done;
    }
  }
  state Done {
    ignore eDelivered;
  }
}

spec Gap300Progress observes eAckSent {
  var reports: int;
  var total: int;
  start state Init {
    entry {
      goto Waiting;
    }
  }
  hot state Waiting {
    on eAckSent do (frame: tCarrotFrame) {
      if (frame.skipped) {
        reports = reports + 1;
        total = total + frame.missed;
        if (reports == 2 && total == 300) {
          goto Done;
        }
      }
    }
  }
  state Done {
    ignore eAckSent;
  }
}

spec DiscoveryProgress observes eDiscoverySent {
  var count: int;
  start state Init {
    entry {
      goto Waiting;
    }
  }
  hot state Waiting {
    on eDiscoverySent do (frame: tCarrotFrame) {
      count = count + 1;
      if (count >= 2) {
        goto Done;
      }
    }
  }
  state Done {
    ignore eDiscoverySent;
  }
}

spec RolloverSafety observes eDatagramSent {
  var i: int;
  var frame: tCarrotFrame;
  start state Init {
    on eDatagramSent do (datagram: tCarrotDatagram) {
      i = 0;
      while (i < sizeof(datagram.frames)) {
        frame = datagram.frames[i];
        if (frame.kind == DATA_FRAME && frame.sender == 99 && frame.sequence == 0) {
          assert frame.rollover, "Missing rollover flag after sequence wrap";
        }
        i = i + 1;
      }
    }
  }
}
