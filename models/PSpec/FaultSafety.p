spec NoDelivery observes eDelivered {
  start state Init {
    on eDelivered do (message: tCarrotMessage) {
      assert false, "Malformed or invalid input produced a delivered message";
    }
  }
}
