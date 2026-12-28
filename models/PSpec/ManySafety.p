spec ManyToManyProgress observes eExpectDeliveries, eDelivered {
  var expected: int;
  var count: int;

  start state Init {
    on eExpectDeliveries do (expectedCount: int) {
      expected = expectedCount;
      count = 0;
      goto Waiting;
    }
  }

  hot state Waiting {
    on eDelivered do (message: tCarrotMessage) {
      count = count + 1;
      assert count <= expected, "More deliveries than the scenario expected";
      if (count == expected) {
        goto Done;
      }
    }
  }

  state Done {
    ignore eDelivered, eExpectDeliveries;
  }
}
