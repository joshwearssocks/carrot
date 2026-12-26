#!/usr/bin/env bash
set -euo pipefail
# P CLI, .NET SDK, Maven, and Java must be installed and available on PATH.
# Configure DOTNET_ROOT here or in the environment if required by the P CLI.
export DOTNET_CLI_TELEMETRY_OPTOUT=1
cd "$(dirname "$0")"

p compile --mode pex

run_test() {
  local testcase="$1"
  local timeout_seconds="${2:-60}"
  printf '\n===== PEx %s =====\n' "$testcase"
  p check --mode pex -tc "$testcase" --timeout "$timeout_seconds"
}

run_test tcCoreUdpBatch
run_test tcCoreEdge
run_test tcFragmentation
run_test tcRetry
run_test tcHybrid 120
run_test tcWrap
run_test tcDiscoveryCollision
run_test tcDiscovery
run_test tcBuffer
run_test tcMalformedWire
run_test tcPartialFlush
run_test tcAllRecovery
run_test tcReorderTimeout
run_test tcBufferFull
run_test tcFifteenFlush
run_test tcGap300
run_test tcMessageTimeout
run_test tcReassemblyFull
run_test tcEmptyMessage
run_test tcDiscoveryPeriodZero
run_test tcCoreTime
run_test tcSenderWrap
run_test tcCodecSelf
run_test tcCrcSelf

run_test tcConfiguredUdp___pMtu_60__pDrop_true__pBatch_true
run_test tcConfiguredUdp___pMtu_256__pDrop_true__pBatch_false
run_test tcConfiguredUdp___pMtu_256__pDrop_false__pBatch_true
run_test tcConfiguredUdp___pMtu_60__pDrop_false__pBatch_false

run_test tcQoS___pPolicy_0__pSync_false
run_test tcQoS___pPolicy_0__pSync_true
run_test tcQoS___pPolicy_1__pSync_false
run_test tcQoS___pPolicy_1__pSync_true
run_test tcQoS___pPolicy_2__pSync_false
run_test tcQoS___pPolicy_2__pSync_true

run_test tcFanout3 120
run_test tcFanout4 120
run_test tcFanoutLoss 120
run_test tcMany3 180
run_test tcMany4 300

run_test tcBatchLoss 300

run_test tcRxTimerMockLoss 60
run_test tcRxNackMockLoss 60
run_test tcReliableTxMockLoss 60
run_test tcReliableHybridMockLoss 60
run_test tcLargeGap 60
run_test tcNoRetryNackObservability 60
run_test tcAckSuppressesRetry 60

printf '\nAll bounded PEx scenarios completed without bugs.\n'
