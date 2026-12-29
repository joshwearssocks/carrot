// Safety monitors for D5/D6/D7: repair pacing, window slow-start bounds,
// and the receiver-buffer overflow model.

// D5: every RETRY_PERIOD of timeout-driven repairs stays within the derived
// per-period budget.
spec RepairPeriodBudget observes eRepairPeriod {
  start state Init {
    on eRepairPeriod do (info: (origin: int, repairs: int, budget: int)) {
      assert info.repairs <= info.budget,
        "Timeout-driven repairs exceeded the per-period repair budget";
    }
  }
}

// D6: the reliable effective window always lives inside
// [floor, RETRY_WINDOW].
spec WindowWithinBounds observes eWindowUpdate {
  start state Init {
    on eWindowUpdate do (info: (origin: int, effective: int, floorBound: int, cap: int)) {
      assert info.effective >= info.floorBound && info.effective <= info.cap,
        "Reliable effective window escaped its bounds";
    }
  }
}

// D6 (clean path, no retransmissions): transitions only ever double, hold on
// an acknowledgement-silent period, or saturate at the cap — never shrink.
// Attached only to scenarios without loss or retransmission.
spec WindowDoublesOnCleanPeriods observes eWindowUpdate {
  var previous: int;
  var initialized: bool;

  start state Init {
    on eWindowUpdate do (info: (origin: int, effective: int, floorBound: int, cap: int)) {
      if (initialized) {
        assert info.effective == previous * 2
          || info.effective == info.cap
          || info.effective == previous,
          "Clean-path effective window must double, hold, or saturate at the cap";
      }
      previous = info.effective;
      initialized = true;
    }
  }
}

// D6 (clean path): the window reaches the cap within the scenario. Modeled
// as liveness: a run that ends without ever showing effective == cap is a bug.
spec WindowReachesCap observes eWindowUpdate {
  start hot state Waiting {
    on eWindowUpdate do (info: (origin: int, effective: int, floorBound: int, cap: int)) {
      if (info.cap > 0 && info.effective == info.cap) {
        goto Reached;
      }
    }
  }

  cold state Reached {
    on eWindowUpdate do (ignored: (origin: int, effective: int, floorBound: int, cap: int)) { }
  }
}

// D7 safe geometry: the modeled kernel receive buffer never overflows.
spec NoBufferDrop observes eBufDrop {
  start state Init {
    on eBufDrop do (info: (dest: int, origin: int)) {
      assert false, "Receiver buffer overflow under the derived (safe) geometry";
    }
  }
}

// D7 negative control: the unsafe geometry must exhibit the overflow burst
// before the scenario marker; the model detects what the hardware measured.
spec BufferDropObserved observes eBufDrop, eMarker {
  var drops: int;

  start state Init {
    on eBufDrop do (info: (dest: int, origin: int)) {
      drops = drops + 1;
    }
    on eMarker do (ignored: int) {
      assert drops > 0, "Unsafe geometry failed to produce the modeled buffer overflow";
    }
  }
}

// A declared gap must occur (documentation of the R2 cliff).
spec DeclaresGap observes eGapDetected {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eGapDetected do (gap: tGap) {
      goto Done;
    }
  }

  state Done {
    ignore eGapDetected;
  }
}
