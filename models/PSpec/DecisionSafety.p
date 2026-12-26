spec DiscoveryPeriodSafety observes eDiscoverySent {
  var count: int;
  start state Init {
    on eDiscoverySent do (frame: tCarrotFrame) {
      count = count + 1;
      if (count == 1) {
        goto WaitingForExplicit;
      }
    }
  }
  hot state WaitingForExplicit {
    on eDiscoverySent do (frame: tCarrotFrame) {
      count = count + 1;
      if (count == 2) {
        goto Done;
      }
    }
  }
  state Done {
    on eDiscoverySent do (frame: tCarrotFrame) {
      assert false, "Unexpected repeated discovery announcement";
    }
  }
}

spec CoreTimeSafety observes eDelivered {
  start state Init {
    entry {
      goto Waiting;
    }
  }
  hot state Waiting {
    on eDelivered do (message: tCarrotMessage) {
      assert message.originNs == 5000, "Core did not supply queue time";
      goto Done;
    }
  }
  state Done {
  }
}
