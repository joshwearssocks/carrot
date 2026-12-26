test tcCodecTrace [main = CodecSelfTest]:
  assert CodecTraceFinish in (union CarrotCore, CarrotUdp, { CodecSelfTest });

test tcRetryTrace [main = RetryTraceScenario]:
  assert RetryTraceFinish in (union CarrotCore, CarrotUdp, { RetryTraceScenario });

test tcFanoutTrace [main = Fanout3Test]:
  assert FanoutTraceFinish, CarrotSafety in (union CarrotCore, CarrotUdp, { Fanout3Test });

test tcMalformedTrace [main = MalformedWireTest]:
  assert MalformedTraceFinish, NoDelivery, CarrotSafety in (union CarrotCore, CarrotUdp, { MalformedWireTest });
