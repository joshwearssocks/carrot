spec CodecTraceFinish observes eCodecTrace {
  var count: int;
  start state Init {
    on eCodecTrace do (trace: tCodecTrace) {
      count = count + 1;
      if (count == 4) {
        assert false, "codec trace export";
      }
    }
  }
}

spec RetryTraceFinish observes eRetryExhausted {
  start state Init {
    on eRetryExhausted do (exhausted: tRetryExhausted) {
      assert false, "retry trace export";
    }
  }
}

spec FanoutTraceFinish observes eDelivered {
  var count: int;
  start state Init {
    on eDelivered do (message: tCarrotMessage) {
      count = count + 1;
      if (count == 3) {
        assert false, "fanout trace export";
      }
    }
  }
}

spec MalformedTraceFinish observes eFrameError {
  var count: int;
  start state Init {
    on eFrameError do (error: tFrameError) {
      count = count + 1;
      if (count == 6) {
        assert false, "malformed trace export";
      }
    }
  }
}
