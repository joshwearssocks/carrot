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

// ---------- SPEC_REVIEW resolution scenarios (R1-R10) ----------

test tcDupAckTx [main = DupAckTxTest]:
  assert FrameAckedTwiceForSequence2, CarrotSafety in (union CarrotCore, CarrotUdp, { DupAckTxTest });

test tcDupAckHybrid [main = DupAckHybridTest]:
  assert OneCumulativeAck, CarrotSafety in (union CarrotCore, CarrotUdp, { DupAckHybridTest });

test tcDupSilentRx [main = DupSilentRxTest]:
  assert RxOnlyLossReports, ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { DupSilentRxTest });

test tcDupPendingAck [main = DupPendingAckTest]:
  assert FrameAckedOnceForSequence2, CarrotSafety in (union CarrotCore, CarrotUdp, { DupPendingAckTest });

test tcCrcDupNoAck [main = CrcDupNoAckTest]:
  assert BadFrameNeverAcked, BadFrameSeenProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { CrcDupNoAckTest });

test tcHybridF7Release [main = HybridF7ReleaseTest]:
  assert ReleaseProgress, FrameReleasedOnce, CarrotSafety in (union CarrotCore, CarrotUdp, { HybridF7ReleaseTest });

test param (pLatePolicy in [0, 1, 2])
  tcLateArrival [main = LateArrivalTest]:
    assert ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { LateArrivalTest });

test param (pBaseSeq in [0, 65436])
  tcHalfSpaceBoundary [main = HalfSpaceBoundaryTest]:
    assert ManyToManyProgress, NoSlotReset, CarrotSafety in (union CarrotCore, CarrotUdp, { HalfSpaceBoundaryTest });

test tcEpochRestart [main = EpochRestartTest]:
  assert ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { EpochRestartTest });

test tcEpochWrapIdle [main = EpochWrapIdleTest]:
  assert ManyToManyProgress, RolloverSafety, EpochBitMonotonic, CarrotSafety in (union CarrotCore, CarrotUdp, { EpochWrapIdleTest });

test tcK2Detect [main = K2DetectTest]:
  assert ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { K2DetectTest });

test tcK2Suppress [main = K2SuppressTest]:
  assert ManyToManyProgress, NoSlotReset, CarrotSafety in (union CarrotCore, CarrotUdp, { K2SuppressTest });

test tcMultiSenderRestart [main = MultiSenderRestartTest]:
  assert ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { MultiSenderRestartTest });

test tcReorderSilent [main = ReorderSilentTest]:
  assert NoGapSeen, NoSlotReset, ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { ReorderSilentTest });

test tcHoldoffCancel [main = HoldoffCancelTest]:
  assert NoNackSeen, ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { HoldoffCancelTest });

test tcHoldoffReport [main = HoldoffReportTest]:
  assert NackEventually, CarrotSafety in (union CarrotCore, CarrotUdp, { HoldoffReportTest });

test tcNackRedeclare [main = NackRedeclareTest]:
  assert RedeclareExactlyTwice, CarrotSafety in (union CarrotCore, CarrotUdp, { NackRedeclareTest });

test tcQueueStall [main = QueueStallTest]:
  assert NoRetryDatagram, CarrotSafety in (union CarrotCore, CarrotUdp, { QueueStallTest });

test tcFastRetryPacing [main = FastRetryPacingTest]:
  assert PacedRetriesExactlyTwo, CarrotSafety in (union CarrotCore, CarrotUdp, { FastRetryPacingTest });

test tcTwoReceiverRelease [main = TwoReceiverReleaseTest]:
  assert TwoReceiverRelease, FrameReleasedOnce, CarrotSafety in (union CarrotCore, CarrotUdp, { TwoReceiverReleaseTest });

test tcNonParticipantRelease [main = NonParticipantReleaseTest]:
  assert ReleaseProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { NonParticipantReleaseTest });

test tcReceiverStale [main = ReceiverStaleTest]:
  assert ReceiverStaleProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { ReceiverStaleTest });

test tcInitialSeqAccounting [main = InitialSeqAccountingTest]:
  assert ManyToManyProgress, FrameReleasedOnce, EpochBitMonotonic, CarrotSafety in (union CarrotCore, CarrotUdp, { InitialSeqAccountingTest });

test tcDiscMatrix [main = DiscMatrixTest]:
  assert DiscResponseMatrix, CarrotSafety in (union CarrotCore, CarrotUdp, { DiscMatrixTest });

test tcCandidateBackoff [main = CandidateBackoffTest]:
  assert RebindProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { CandidateBackoffTest });

test tcChangeIdReject [main = ChangeIdRejectTest]:
  assert ChangeIdReject, CarrotSafety in (union CarrotCore, CarrotUdp, { ChangeIdRejectTest });

test tcChangeIdAccept [main = ChangeIdAcceptTest]:
  assert ChangeIdAccept, CarrotSafety in (union CarrotCore, CarrotUdp, { ChangeIdAcceptTest });

test tcSameIdDataConflict [main = SameIdDataConflictTest]:
  assert SameIdConflictProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { SameIdDataConflictTest });

test tcPresenceAudit [main = PresenceAuditTest]:
  assert PresenceAudit, CarrotSafety in (union CarrotCore, CarrotUdp, { PresenceAuditTest });

test tcBatchIsolation [main = BatchIsolationTest]:
  assert BatchEntryIsolation, CarrotSafety in (union CarrotCore, CarrotUdp, { BatchIsolationTest });

// ---------- Spec 2026-07: detection reporting, REQUEST_ACK, watermark safety, flow control ----------

test tcFlowReorderHybrid [main = FlowReorderHybridTest]:
  assert NoGapSeen, DetectReportsOnce, FlowDeliverThree, CarrotSafety in (union CarrotCore, CarrotUdp, { FlowReorderHybridTest });

test tcFlowReorderRx [main = FlowReorderRxTest]:
  assert NoGapSeen, DetectReportsOnce, FlowDeliverThree, CarrotSafety in (union CarrotCore, CarrotUdp, { FlowReorderRxTest });

test tcFlowReorderTx [main = FlowReorderTxTest]:
  assert NoGapSeen, DetectReportsOnce, FlowDeliverThree, CarrotSafety in (union CarrotCore, CarrotUdp, { FlowReorderTxTest });

test tcFlowReReportBound [main = FlowReReportBoundTest]:
  assert RedeclareExactlyTwice, CarrotSafety in (union CarrotCore, CarrotUdp, { FlowReReportBoundTest });

test tcFlowReqAckHybrid [main = FlowReqAckHybridTest]:
  assert FlowReqAckHybridProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { FlowReqAckHybridTest });

test tcFlowReqAckRx [main = FlowReqAckRxTest]:
  assert FlowReqAckRxProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { FlowReqAckRxTest });

test tcFlowReliableWatermark [main = FlowReliableWatermarkTest]:
  assert WatermarkBelowHole, ReliableWatermarkRecover, CarrotSafety in (union CarrotCore, CarrotUdp, { FlowReliableWatermarkTest });

test tcFlowClamp [main = FlowClampTest]:
  assert FlowClampHonored, FlowClampBlocksProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { FlowClampTest });

test tcFlowAbsentNoClamp [main = FlowAbsentNoClampTest]:
  assert FlowNoQueueReject, FlowClampHonored, CarrotSafety in (union CarrotCore, CarrotUdp, { FlowAbsentNoClampTest });

test tcFlowNonReliableIgnores [main = FlowNonReliableIgnoresTest]:
  assert FlowNoQueueReject, CarrotSafety in (union CarrotCore, CarrotUdp, { FlowNonReliableIgnoresTest });

// Geometry scenarios for D5/D6/D7 (repair pacing, slow-start, buffer-derived
// configuration), 2026-07 kernel-TX-stuffing session.
test tcGeomSlowStart [main = GeomSlowStartTest]:
  assert WindowWithinBounds, WindowDoublesOnCleanPeriods, WindowReachesCap,
    ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { GeomSlowStartTest });

test tcGeomStallPacing [main = GeomStallPacingTest]:
  assert RepairPeriodBudget, WindowWithinBounds, NoBufferDrop,
    ManyToManyProgress, CarrotSafety in (union CarrotCore, CarrotUdp, { GeomStallPacingTest });

test tcGeomUnsafeOverflow [main = GeomUnsafeOverflowTest]:
  assert BufferDropObserved, ManyToManyProgress, RepairPeriodBudget, WindowWithinBounds,
    CarrotSafety in (union CarrotCore, CarrotUdp, { GeomUnsafeOverflowTest });

test tcGeomSafeDerived [main = GeomSafeDerivedTest]:
  assert NoBufferDrop, ManyToManyProgress, RepairPeriodBudget, WindowWithinBounds,
    CarrotSafety in (union CarrotCore, CarrotUdp, { GeomSafeDerivedTest });

test tcGeomLateBeyondWindow [main = GeomLateBeyondWindowTest]:
  assert DeclaresGap, ManyToManyProgress, CarrotSafety in
    (union CarrotCore, CarrotUdp, { GeomLateBeyondWindowTest });

