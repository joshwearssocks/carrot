# Carrot P models and conformance

This directory contains a target-language-neutral [P](https://github.com/p-org/P) model of the [core protocol](../specifications/carrot_core.md) and [UDP multicast transport](../specifications/udp_multicast_transport.md). The model is an executable behavioral reference for specification analysis and implementation conformance; it does not embed Rust or another implementation language.

The [full verification strategy](../verification_strategy.md) describes the intended verification layers and scenario coverage. This document records the current model, its verification scope, and the language-independent conformance process.

## Model coverage

The model includes:

- Data, ACK/loss, and discovery frames with pure-P big-endian codecs and CRC-16/CCITT-FALSE.
- Core queue/flush, modular sequencing, duplicate suppression, reorder/gap handling, fragmentation/reassembly, retries, RX/TX/hybrid observability, QoS, discovery, and bounded memory state.
- RX NACK-only retry with bounded cache eviction; TX/hybrid ACK/timeout recovery; and reliable TX/hybrid retry-until-ACK with backpressure.
- UDP registered-recipient routing, dynamic MTU-aware batching, partial flush, malformed-input handling, datagram loss, and re-batching.
- Safety and liveness monitors plus finite core, transport, fault, codec, discovery, buffer-ownership, and deterministic mock-loss scenarios.
- Multi-participant fan-out and many-to-many behavior with per-sender/per-receiver duplicate checks.

P value semantics represent protocol data. Physical memory, cache behavior, and DMA are represented only by an abstract buffer-ownership model.

## Project layout

```text
CarrotModels.pproj       Main P project file
TraceModels.pproj        Trace-export P project
run_pex.sh              Reproducible bounded exhaustive PEx suite
PSrc/Common.p           Abstract protocol records, events, and helpers
PSrc/CoreNode.p         Core node state machine
PSrc/UdpTransport.p     UDP batching, routing, and loss transport
PSrc/Codec.p            Big-endian frame and batch codecs
PSrc/BufferPool.p       Abstract buffer ownership model
PSrc/*SelfTest.p        CRC and codec self-tests
PSpec/                  Safety and liveness monitors
PTst/                   Scenario drivers and test cases
Trace/                  Trace-export drivers and finish monitors
requirements.csv        Requirement-to-scenario/test mapping
trace_schema.json       Machine-readable language-neutral trace schema
TRACE_SCHEMA.md         Trace normalization and comparison rules
traces/                 Normalized P baseline fixtures and raw traces
```

Generated `PGenerated/`, `PCheckerOutput/`, and `TraceGenerated/` directories are ignored by `.gitignore`.

## Toolchain and commands

The recorded verification used P CLI 3.1.0, .NET SDK 8.0.428, Maven 3.10.3, and Java 21, with P repository commit `05038c898acb9a0e25e6c6d878df3111e883991e`. Use compatible tool versions and ensure `p`, `dotnet`, `mvn`, and `java` are available on `PATH`. Configure `DOTNET_ROOT` if required by the local P CLI installation.

From this directory:

```bash
p compile --mode pex
p check --mode pex -tc tcCoreEdge --timeout 100

# Compile and run all bounded exhaustive PEx scenarios
./run_pex.sh
```

PEx requires exact test names for parameterized tests; `run_pex.sh` contains the complete scenario list. See [`traces/README.md`](traces/README.md) for portable trace-regeneration commands.

## Recorded verification results

The recorded scripted PEx run completed **47 test cases** with:

- **0 bugs**
- **0 timeouts**
- **0 pending search tasks/choices at completion**
- `correct for any depth` within each finite scenario

The largest scenario, `tcFanout4`, completed 204,036 distinct schedules and 180,344 distinct states. The bounded `tcBatchLoss` scenario completed 3,617 distinct schedules and 2,165 distinct states. Seven deterministic mock-feedback scenarios cover the observability/retry/reliable split. The trace schema parsed successfully, and `requirements.csv` contains 17 requirement rows.

The Rust workspace currently has **69 passing tests** with:

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo check -p carrot-core --lib
```

This includes P-baseline codec, retry, malformed-wire, and fan-out conformance tests; core sequencing, recovery, discovery, QoS, and fixed-buffer tests; benchmark unit tests; and Linux multicast loopback, three-receiver fan-out, and three-sender many-to-many tests. The `cargo check` command checks the host-side `#![no_std]` library target; it is not embedded-target validation.

These results do not claim physical embedded-target or DMA/cache verification. That remains pending.

Benchmark coverage includes profile encoding and validation, metrics, reusable pools, transport adaptation, CLI behavior, core gap/loss tracking, and observability snapshots. TX/hybrid tracking, ACK/loss-report counters, retry counters, cumulative ACKs, hybrid interval ACKs, teardown flushes, and unconfirmed-frame reporting are covered in Rust and P. Empty receive polls reuse a raw buffer; sustained-traffic arena exhaustion remains a documented bounded-resource limit.

## Bounds and non-claims

This is a comprehensive **bounded abstract model**, not an unbounded proof of every deployment:

- Scenarios use small payloads, up to five nodes in fan-out and four nodes in many-to-many tests, queue depth up to 15, and bounded retry/reorder windows.
- Distributed retry scenarios use small retry budgets; retry-ordinal wraparound is checked separately at 255 to 0.
- Discovery reassignment uses a reduced choice space of 10 IDs rather than enumerating the full 14-bit ID space.
- P integers are 32-bit in the recorded toolchain. Wire timestamps use bounded values; full Unix-epoch nanosecond `u64` coverage requires implementation-level codec tests.
- PEx results apply only to modeled configurations and finite scenarios. Real UDP networks, IP fragmentation, multicast routing, hardware DMA, caches, and embedded memory placement require integration testing.
- The benchmark profile is covered by its separate specification and tests. File-transfer and chat application profiles remain unspecified and are not claimed as verified.

## Implementation conformance

P model checking verifies the abstract protocol model. Language-specific conformance requires a separate adapter and test harness for each implementation; the model must remain target-language independent.

The current Rust layout follows that separation:

```text
crates/
  carrot-core/       #![no_std] protocol core and fixed-buffer APIs
  carrot-udp/        std Linux UDP multicast transport
  carrot-conformance/ std trace parser and P-baseline conformance tests
```

`carrot-core` must not depend on P, JSON, sockets, or an operating system. `carrot-udp` owns sockets, multicast groups, ports, MTU handling, and wire batching. `carrot-conformance` owns trace parsing and baseline scenario checks and may use `std`.

### Requirements and traces

- [`requirements.csv`](requirements.csv) maps requirements to specification sections, P scenarios, normalized trace events, Rust tests, and integration tests.
- [`trace_schema.json`](trace_schema.json) is the machine-readable trace contract.
- [`TRACE_SCHEMA.md`](TRACE_SCHEMA.md) defines event normalization, timestamps, faults, delivery identity, and comparison rules.
- [`traces/`](traces) contains normalized P baseline fixtures consumed by the Rust conformance tests.
- Every implementation trace must include the scenario ID, requirement IDs, bounds, and normalized events.

### Conformance process

1. Select a requirement and its P scenario from `requirements.csv`.
2. Generate or select a bounded PEx trace, including its fault schedule when deterministic replay is required.
3. Implement a language-specific driver that feeds the same events to the core or transport.
4. Emit normalized implementation events using `trace_schema.json`.
5. Check the implementation against the P safety/liveness invariants and, for deterministic schedules, compare normalized traces.
6. For nondeterministic scenarios, compare allowed outcomes and coverage rather than requiring identical schedules.
7. Replay minimized PEx counterexamples in the implementation and classify any failure as a specification issue, model issue, or implementation bug. Review specification changes with a human before applying them.
8. Run real-socket interoperability tests with a sniffer or fault-injecting proxy where applicable.
9. Run target-specific tests for fixed buffers, memory placement, alignment, cache/DMA behavior, bindings, and other platform capabilities separately.

### Rust conformance coverage

The Rust baseline currently covers codec and CRC vectors, sequence and rollover, retry and exhaustion, fragmentation and buffer limits, malformed wire input, queue/flush and MTU-aware batching, fan-out, and many-to-many scenarios. Loss recovery and re-batching are modeled in P and exercised by core retry tests; fault-proxy integration remains pending. Target-specific memory and hardware tests are separate and remain pending where hardware is unavailable.

## Reviewed behavior decisions

1. **Observability, retry, and reliable are separate.** Observability selects feedback; retry is independent. RX retry is NACK-only with bounded cache eviction, while TX/hybrid retry uses ACK/timeout recovery. Reliable requires TX/hybrid and retry, retries until ACK without exhaustion, and applies backpressure rather than silently dropping frames. Non-reliable retry exhaustion uses `DROP_AND_NOTIFY`: stop retransmissions, remove the frame from the retry window, and notify the application with sender ID and sequence number. See [core sections 7.4–7.5](../specifications/carrot_core.md#74-retries-and-duplicates).
2. **Borrowed buffers and caller-provided pools are the API model.** Linux UDP may copy as a fallback; zero-copy custom transports are optional capabilities. Buffer lifetime covers send completion, retry-exhaustion notification, ACK release, cache eviction, or downstream DMA completion as applicable. See [core sections 10.1–10.5](../specifications/carrot_core.md#101-upstream-api).
3. **Participant ID precedence is explicit.** A static Carrot config ID overrides a transport-assigned ID. Otherwise, a stable transport-assigned ID is used before dynamic discovery. Source identity and loopback handling remain transport responsibilities. See [core section 2.2](../specifications/carrot_core.md#22-upstream-transport).
4. **Discovery period zero and timestamp fallback are precise.** An announcement period of `0` disables only periodic re-announcements; initial establishment and explicit `ANNOUNCE_REQUEST` responses remain enabled. If an application omits an origin timestamp, the core samples its clock at queue time; application-provided timestamps are preserved. See [core sections 4.1–4.2](../specifications/carrot_core.md#41-core-configuration).

NACK emission is independent of retry in every observability mode; the sender acts on a NACK only when retry is enabled. Invalid sequence distances are not converted into NACK storms. The legacy batch-loss scenario is bounded to two frames and one retry to keep its random-loss search finite.

During model development, counterexamples were classified and corrected in the model or harness where appropriate. Specification refinements require the same save/minimize/classify/regress loop as implementation counterexamples, with human review before normative changes.

## Open items for specification review

- Post-establishment dynamic ID conflict resolution remains undefined; the model retains the critical-conflict behavior rather than inventing a new policy.
- File-transfer and chat application wire formats remain undefined. The benchmark profile has its own specification.
- Full-width timestamp tests, physical DMA/cache verification, and remaining trace-comparison tradeoffs require review when those implementations are reached.
- Application-specific deadline and error policy for reliable mode remains an open core-specification decision.
