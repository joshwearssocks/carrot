test tcCoreUdpBatch [main = CoreUdpTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { CoreUdpTest });

test tcCoreEdge [main = CoreEdgeTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { CoreEdgeTest });

test param (pMtu in [60, 256], pDrop in [false, true], pBatch in [false, true])
  (2 wise) tcConfiguredUdp [main = ConfiguredCarrotTest]:
    assert CarrotSafety in (union CarrotCore, CarrotUdp, { ConfiguredCarrotTest });

test tcFragmentation [main = FragmentationTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { FragmentationTest });

test tcRetry [main = RetryTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { RetryTest });

test tcHybrid [main = HybridTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { HybridTest });

test tcWrap [main = WrapTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { WrapTest });

test param (pPolicy in [0, 1, 2], pSync in [false, true])
  (2 wise) tcQoS [main = QoSTest]:
    assert CarrotSafety in (union CarrotCore, CarrotUdp, { QoSTest });

test tcDiscoveryCollision [main = DiscoveryCollisionTest]:
  assert DiscoveryProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { DiscoveryCollisionTest });

test tcDiscovery [main = DiscoveryTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { DiscoveryTest });

test tcBuffer [main = BufferTest]:
  assert BufferSafety in ({ BufferPool, BufferTest });

test tcMalformedWire [main = MalformedWireTest]:
  assert NoDelivery, CarrotSafety in (union CarrotCore, CarrotUdp, { MalformedWireTest });

test tcBatchLoss [main = BatchLossTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { BatchLossTest });

test tcRxTimerMockLoss [main = RxTimerMockLossTest]:
  assert NoRetryDatagram, CarrotSafety in (union CarrotCore, CarrotUdp, { RxTimerMockLossTest });

test tcRxNackMockLoss [main = RxNackMockLossTest]:
  assert RxNackRetryProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { RxNackMockLossTest });

test tcReliableTxMockLoss [main = ReliableTxMockLossTest]:
  assert ReliableTxRetryProgress, NoRetryExhaustion, CarrotSafety in (union CarrotCore, CarrotUdp, { ReliableTxMockLossTest });

test tcReliableHybridMockLoss [main = ReliableHybridMockLossTest]:
  assert ReliableHybridRetryProgress, NoRetryExhaustion, CarrotSafety in (union CarrotCore, CarrotUdp, { ReliableHybridMockLossTest });

test tcLargeGap [main = LargeGapTest]:
  assert LargeGapProgress, NoRetryDatagram, CarrotSafety in (union CarrotCore, CarrotUdp, { LargeGapTest });

test tcNoRetryNackObservability [main = NoRetryNackObservabilityTest]:
  assert NackReportProgress, NoRetryDatagram, CarrotSafety in (union CarrotCore, CarrotUdp, { NoRetryNackObservabilityTest });

test tcAckSuppressesRetry [main = AckSuppressesRetryTest]:
  assert NoRetryDatagram, CarrotSafety in (union CarrotCore, CarrotUdp, { AckSuppressesRetryTest });

test tcPartialFlush [main = PartialFlushTest]:
  assert PartialSafety, CarrotSafety in (union CarrotCore, CarrotUdp, { PartialFlushTest });

test tcAllRecovery [main = AllRecoveryTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { AllRecoveryTest });

test tcReorderTimeout [main = ReorderTimeoutTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { ReorderTimeoutTest });

test tcBufferFull [main = BufferFullTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { BufferFullTest });

test tcFifteenFlush [main = FifteenFlushTest]:
  assert FifteenProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { FifteenFlushTest });

test tcGap300 [main = Gap300Test]:
  assert Gap300Progress, CarrotSafety in (union CarrotCore, CarrotUdp, { Gap300Test });

test tcMessageTimeout [main = MessageTimeoutTest]:
  assert NoDelivery, CarrotSafety in (union CarrotCore, CarrotUdp, { MessageTimeoutTest });

test tcReassemblyFull [main = ReassemblyFullTest]:
  assert NoDelivery, CarrotSafety in (union CarrotCore, CarrotUdp, { ReassemblyFullTest });

test tcEmptyMessage [main = EmptyMessageTest]:
  assert OneMessageProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { EmptyMessageTest });

test tcDiscoveryPeriodZero [main = DiscoveryPeriodZeroTest]:
  assert DiscoveryPeriodSafety, CarrotSafety in (union CarrotCore, CarrotUdp, { DiscoveryPeriodZeroTest });

test tcCoreTime [main = CoreTimeTest]:
  assert CoreTimeSafety, CarrotSafety in (union CarrotCore, CarrotUdp, { CoreTimeTest });

test tcSenderWrap [main = SenderWrapTest]:
  assert RolloverSafety, CarrotSafety in (union CarrotCore, CarrotUdp, { SenderWrapTest });

test tcFanout3 [main = Fanout3Test]:
  assert ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { Fanout3Test });

test tcFanout4 [main = Fanout4Test]:
  assert ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { Fanout4Test });

test tcFanoutLoss [main = FanoutLossTest]:
  assert CarrotSafety in (union CarrotCore, CarrotUdp, { FanoutLossTest });

test tcMany3 [main = Many3Test]:
  assert ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { Many3Test });

test tcMany4 [main = Many4Test]:
  assert ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { Many4Test });
