// Deterministic mock-feedback checks for the observability/retry/reliable split.
spec NoRetryDatagram observes eDatagramSent {
  start state Init {
    on eDatagramSent do (datagram: tCarrotDatagram) {
      assert !CarrotDatagramHasRetry(datagram), "Unexpected retransmission without recovery feedback";
    }
  }
}

spec NoRetryExhaustion observes eRetryExhausted {
  start state Init {
    on eRetryExhausted do (exhausted: tRetryExhausted) {
      assert false, "Reliable retry must not exhaust its budget";
    }
  }
}

spec LargeGapProgress observes eGapDetected, eAckSent {
  var reports: int;
  var total: int;
  var gapSeen: bool;

  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eGapDetected do (gap: tGap) {
      assert gap.count == 1000, "Large gap metric must be coalesced";
      gapSeen = true;
    }

    on eAckSent do (frame: tCarrotFrame) {
      if (frame.skipped) {
        reports = reports + 1;
        total = total + frame.missed;
        if (gapSeen && reports == 4 && total == 1000) {
          goto Done;
        }
      }
    }
  }

  state Done {
    ignore eGapDetected, eAckSent;
  }
}

spec NackReportProgress observes eExpectDeliveries, eAckSent {
  start state Init {
    on eExpectDeliveries do (expected: int) {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eAckSent do (frame: tCarrotFrame) {
      if (frame.skipped) {
        goto Done;
      }
    }
  }

  state Done {
    ignore eAckSent;
  }
}

spec RxNackRetryProgress observes eDatagramSent {
  start state Init {
    on eDatagramSent do (datagram: tCarrotDatagram) {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eDatagramSent do (datagram: tCarrotDatagram) {
      if (CarrotDatagramHasRetry(datagram)) {
        goto Done;
      }
    }
  }

  state Done {
    ignore eDatagramSent;
  }
}

spec ReliableTxRetryProgress observes eDatagramSent {
  var count: int;

  start state Init {
    on eDatagramSent do (datagram: tCarrotDatagram) {
      count = 0;
      goto Waiting;
    }
  }

  hot state Waiting {
    on eDatagramSent do (datagram: tCarrotDatagram) {
      if (CarrotDatagramHasRetry(datagram)) {
        count = count + 1;
        if (count == 3) {
          goto Done;
        }
      }
    }
  }

  state Done {
    ignore eDatagramSent;
  }
}

spec ReliableHybridRetryProgress observes eDatagramSent {
  var count: int;

  start state Init {
    on eDatagramSent do (datagram: tCarrotDatagram) {
      count = 0;
      goto Waiting;
    }
  }

  hot state Waiting {
    on eDatagramSent do (datagram: tCarrotDatagram) {
      if (CarrotDatagramHasRetry(datagram)) {
        count = count + 1;
        if (count == 2) {
          goto Done;
        }
      }
    }
  }

  state Done {
    ignore eDatagramSent;
  }
}
