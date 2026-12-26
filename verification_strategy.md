# Formal Behavior Verification Strategy

Use the P language (https://github.com/p-org/P) to model the behavior of the spec across many edge cases and difficult conditions with fault injection.
The model should be comprehensive, and the test scenarios should cover as many edge cases and failure modes as possible.

This model should be used to refine the spec until it is robust and can scale up.

## 1. Objectives and verification claims

The verification program has four distinct goals:

1. **Find specification defects early.** Use P models to expose ambiguous state machines, impossible states, missing error handling, and underspecified interactions before implementing the Rust core.
2. **Check protocol safety properties.** Verify that invalid, duplicate, late, corrupted, or out-of-order data cannot be delivered incorrectly and that retries, acknowledgements, discovery, batching, and buffer ownership preserve their contracts.
3. **Check progress and recovery.** Under explicit fairness and fault-bound assumptions, verify that queued data is flushed, gaps are reported, retries occur, incomplete messages time out, and discovery/conflict paths terminate in defined states.
4. **Provide a language-neutral behavioral reference.** The P model can optionally be used to check any implementation. Rust, Linux, ESP32, and PyO3 conformance tests are separate downstream activities, not dependencies of the P model.

P model checking is bounded. A passing result applies only to the modeled node counts, queue depths, sequence windows, timer bounds, payload sizes, and fault bounds. It is not an unbounded proof for every deployment. Large sequence spaces, long transfers, real networks, and hardware DMA require the layered testing described below.

## 2. Verification layers

Use four layers rather than relying on one large P model:

| Layer | Purpose | Main artifacts |
| ---- | ------- | -------------- |
| Specification model | Explore core protocol behavior and find spec ambiguities | P machines, events, invariants, monitors, counterexamples |
| Transport model | Explore UDP framing, batching, MTU, queueing, and loss | P UDP/batch machines and transport scenarios |
| Implementation conformance (separate/downstream) | Check that any implementation matches the model; Rust is one example | Language-neutral scenarios/traces; implementation-specific tests |
| Integration testing | Check real sockets, multicast, MTU, embedded memory, and DMA | Linux UDP tests, sniffer tests, ESP32 tests, hardware-in-the-loop tests |

The P model is an executable, target-language-independent behavioral reference, not a replacement for implementation tests. Implementation conformance is a separate downstream layer and may use any programming language. Conversely, implementation tests alone cannot provide the same systematic exploration of interleavings and faults.

## 3. P model architecture

The P model, scenarios, invariants, and exported traces MUST be independent of Rust or any other target implementation language. Do not embed Rust types, crate APIs, or Rust-only state representations in the model. Use abstract protocol values and a language-neutral trace format.

Pin a P release and record its exact model-checking commands in `models/README.md`. Use P machine/state/event constructs and the safety, liveness, and deadlock facilities supported by that release. If a required property is not directly supported, implement a monitor machine that raises an assertion on violation.

### 3.1 Machines

Use separate machines so that state spaces remain understandable and reusable:

- **Node:** owns channel configuration, participant ID, sender state, per-origin receiver state, discovery state, metrics, and error state.
- **SenderState:** next sequence number, retry window, retry timers, queued frames, chunk assembly state, and retry counts.
- **ReceiverState:** next expected sequence per origin, reorder buffer, duplicate/gap state, message assembly, and RX ingress metrics.
- **Transport:** datagram queues, UDP batch formation, MTU calculations, frame delivery, and transport errors.
- **FaultInjector:** explicit drop, duplicate, reorder, delay, corruption, malformed-input, and send/receive failure events.
- **Clock:** discrete time, synchronization validity, timestamp offsets, and time announcements.
- **Application:** queue/flush requests, caller-provided buffer pools, buffer ownership, and application callbacks.
- **Discovery:** static/dynamic ID state, requests, announcements, conflicts, and conflict callbacks.

A deployment scenario instantiates two to four nodes initially. Additional nodes are added in separate scalability scenarios rather than making the initial model intractable.

### 3.2 Events and state

The model must include explicit events for at least:

- Payload queue, flush/`send_ready`, immediate send, and partial send completion.
- Frame transmission, datagram reception, acknowledgement/loss-report reception, and retry deadlines.
- Reorder timeout, gap declaration, message timeout, and incomplete-message reporting.
- CRC failure, malformed frame, malformed batch, buffer full, retry window full, and queue full.
- Clock synchronization changes, negative latency, and deadline expiry.
- ID request, ID established, announce request, time announcement, ID conflict, and conflict callback.
- Buffer send completion, receive completion, downstream DMA completion, and buffer release.

State variables must represent sequence numbers modulo 65536, chunk numbers, retry ordinals modulo 256, queue contents, retry windows, reorder buffers, fragment assembly, batch entries, clock validity, and buffer lifetimes. Use bounded byte arrays or symbolic buffer handles; do not model unbounded heap storage.

### 3.3 Time and nondeterminism

Model time in discrete ticks. Define the tick size and conversion/rounding rules for microsecond configuration values before writing timer handlers. Test exact deadline and retry-period boundaries as well as values one tick before and after them.

Use P nondeterministic choices for legal event interleavings and explicit fault events for faults. Random testing may supplement the model, but it must not be the only fault-injection mechanism. Record seeds for any randomized scenario tests.

### 3.4 Bounds that keep exploration tractable

Use small, explicit bounds for exhaustive P checks and separate parameterized scenarios for larger cases:

- Two to four nodes.
- Queue depths of 1, 4, 8, and 15 frames.
- Retry/reorder windows of 1, 2, and 8 frames, plus invalid window values at the 32768 boundary.
- Retry counts of 0, 1, and 3.
- Chunk counts of 1, 2, and 3, with buffer sizes exactly full and one byte short.
- Sequence values near `65535 -> 0`, rather than enumerating all 65536 values.
- Gap lengths of 1, 2, 255, 256, and greater than 255 to exercise loss-report splitting.
- Small synthetic MTUs for exhaustive batching tests and the real IPv4/IPv6 MTU calculations for integration tests.
- A bounded number of timer ticks and a recorded maximum model-checking depth.

Each run must record its bounds, P version, scenario name, and result. Unexplored states must be reported as limitations, not treated as verified behavior.

## 4. Requirements traceability

Maintain `models/requirements.csv` or an equivalent matrix before implementing the models. Every normative requirement should have a row with:

```text
requirement_id, spec_file, spec_section, P_machine_or_event,
invariant_or_scenario, rust_test, integration_test, status
```

Include core serialization, sequencing, chunking, RX/TX/hybrid observability, QoS, discovery, core APIs, UDP framing, batching, MTU, zero-copy ownership, and application-profile requirements. Mark requirements blocked by an undefined application profile or unresolved API rather than silently omitting them.

## 5. Fault-injection catalog

Faults must be injectable at transport send, transport receive, core API, timer, and buffer-ownership boundaries.

| Fault | Injection points | Required model behavior to check |
| ---- | ---------------- | --------------------------------- |
| Datagram/frame loss | UDP send, custom transport send | Sequence gaps and loss reports recover all missing data when retries are available. |
| Batched-datagram loss | UDP batch send | Every embedded frame is treated as missing; reports cover all missing per-sender ranges. |
| Duplicate frame/datagram | Receive path | Duplicate delivery is suppressed; TX/hybrid duplicate ACK behavior remains defined. |
| Reordering/delay | Receive path | Frames are buffered or handled as late according to reorder timeout and stale policy. |
| Payload corruption | Receive path | Payload CRC failure prevents delivery and prevents a successful data-frame ACK. |
| Header/batch corruption | Receive path | Invalid lengths, flags, counts, magic, versions, or trailing bytes are rejected without corrupting other state. |
| Partial send/error | Upstream send and flush | Unsent frames remain queued or are reported; sent frames enter normal retry handling. |
| Queue/buffer/window full | Application, core, sender, receiver | Backpressure or a defined error occurs; no frame is silently overwritten. |
| Clock skew/misalignment | Clock and timestamp generation | Latency is marked unavailable or `TIME_MISALIGN`; sequence operation continues. |
| ID conflict | Data/discovery receive | Conflict callback and ID-state behavior match the specification, including loopback handling. |
| Persistent versus transient faults | All injection points | Persistent faults exhaust retries/timeout in a defined way; transient faults recover. |
| Burst faults | Consecutive datagrams or batches | Recovery does not depend on original batch boundaries. |

Include single faults, pairs of interacting faults, burst faults, and bounded random combinations. Every counterexample must be saved with its injection point, event trace, configuration, and P model bounds.

## 6. Required scenario matrix

The initial scenario suite should include at least the following. Each scenario must have an expected result and a traceability row.

| ID | Scenario | Important coverage |
| ---- | -------- | ------------------ |
| S01 | Big-endian codec and ABI | Data/ACK/discovery layouts, unaligned input, reserved bits, exact lengths, CRC test vectors. |
| S02 | Payload-only checksum | CRC covers only the current payload chunk; header mutations do not change the expected CRC calculation. |
| S03 | Sequence rollover | `65535 -> 0`, rollover flag, modular comparisons, retries across wrap. |
| S04 | Retry and duplicate suppression | Same sequence/payload on retry, retry ordinal wrap, duplicates already delivered or buffered. |
| S05 | Reordering and gaps | Out-of-order arrival, reorder timeout, gap reports, late missing frames, gaps larger than 255. |
| S06 | Unfragmented messages | `chunk_number=0`, immediate completion, empty payload, maximum payload boundary. |
| S07 | Fragmented messages | Chunks 1..N, `MORE_FRAMES_IN_GROUP`, final chunk, next-message boundary. |
| S08 | Incomplete fragmentation | Lost first/middle/final chunk, skipped sequence, assembly timeout, buffer full, assemble versus stream mode. |
| S09 | RX observability and retry | Sequence metrics without positive ACKs, gap/NACK reporting regardless of retry, reorder handling, NACK-only retry, bounded cache eviction. |
| S10 | TX observability and retry | Per-frame ACKs and gap/NACK reports independent of retry, ACK loss, timer/NACK retry period/count, retry window release, duplicate ACK handling, unsuccessful-ACK rejection. |
| S11 | Hybrid observability and retry | Periodic cumulative ACKs, message-boundary/teardown ACKs, gap/NACK reports regardless of retry, fixed windows, duplicate-ACK release, reliable backpressure. |
| S24 | Reliable preset | TX/hybrid only, retry implied, retry-until-ACK without exhaustion, blocking rather than silent drop, permanent-loss non-termination assumption documented. |
| S25 | Teardown and large gaps | Duplicate STOP after wrap/reset, control-drain before core reset, coalesced gap metrics with complete NACK chunking, benchmark event-queue capacity. |
| S12 | QoS and stale policies | Deadline boundaries, late final chunk, `DROP`, `ALL`, `LATEST`, retries beyond deadline. |
| S13 | Operation without clock sync | Sequence/retry operation continues; latency is unavailable and deadline-based dropping is not fabricated. |
| S14 | Static and dynamic discovery | 14-bit IDs, requests, establishment, announce requests, random collisions, time announcements. |
| S15 | ID conflicts and loopback | Static/dynamic conflicts, post-establishment conflicts, same-ID detection versus genuine loopback. |
| S16 | UDP unbatched and batched modes | Exact datagram formats, matching mode configuration, sniffer visibility. |
| S17 | Malformed batches | Bad magic/version/flags/count/lengths/trailing data; invalid embedded frame does not block later entries. |
| S18 | MTU boundaries | Exact fit, one byte too large, IPv4/IPv6 calculations, batch overhead, no IP fragmentation assumption. |
| S19 | Queued flush and dynamic packing | Fifteen queued messages, greedy in-order packing, multiple datagrams, frames arriving after snapshot, partial flush, queue full. |
| S20 | Batch loss and re-batching | All frames in a lost batch are recovered; retries may be packed differently without changing sequence numbers. |
| S21 | Zero-copy and memory ownership | Borrowed send/receive buffers, completion lifetime, caller-provided state, alignment/cache attributes treated opaquely. |
| S22 | Metrics in every mode | RX metrics in RX, TX, and hybrid modes; valid, negative, and unavailable latency samples. |
| S23 | Application profiles | Benchmark throughput is covered by its separate profile and integration matrix; file and chat profiles remain blocked until their wire formats are defined. |

## 7. Safety, liveness, and monitor properties

Implement properties as P assertions or monitor machines. At minimum:

### Safety properties

- A data frame with a bad payload CRC is never delivered or acknowledged as successfully received.
- A duplicate sequence is never delivered as a new message.
- A retry preserves sender ID, sequence number, chunk number, payload, checksum, and origin timestamp.
- A complete fragmented message contains every required chunk in order and ends with the correct final-chunk semantics.
- A partial or gapped fragmented message is never delivered as complete.
- An acknowledgement/loss report is processed for recovery only by its origin participant, and an unsuccessful non-loss ACK never releases a retained frame.
- Reliable TX/hybrid does not exhaust retries or silently drop on a full window/pool; RX retry never retransmits solely because a timer expired. NACK emission is independent of retry; only sender recovery depends on the retry setting. A declared gap produces one coalesced metric event per range while every 255-frame NACK chunk is preserved, and the reference benchmark queue has capacity for worst-case gap/delivery/retry events.
- A queued new frame is emitted in FIFO order; retries may be reordered only as permitted by the core state machines.
- No UDP datagram exceeds the derived MTU limit, and no Carrot frame is split across datagrams.
- A batch envelope is never interpreted as a core frame, and batch metadata never changes core sequence or checksum semantics.
- A buffer is not reused before its send, receive, or downstream DMA completion.
- No hidden heap allocation or core cache-policy decision is required by the modeled fixed-buffer API.
- Without synchronized clocks, no valid end-to-end latency sample is produced.

### Liveness and termination properties

Under explicit fairness and fault-bound assumptions:

- A nonempty flush eventually submits its available frames or reports a defined error.
- A persistent gap is reported after the configured reorder conditions.
- An incomplete message eventually produces a timeout/error if it cannot complete.
- In non-reliable mode, a retry occurs when due if retry budget and window capacity remain; in reliable TX/hybrid mode it occurs until a valid ACK under the documented fairness assumption.
- A retry window eventually releases after valid acknowledgements or defined non-reliable failure handling. Reliable permanent loss may instead block indefinitely.
- Discovery reaches a defined established/conflict state in scenarios without continuing collisions.
- Error paths terminate without deadlock or unbounded queue growth.

Do not claim absolute liveness for dynamic random ID assignment under arbitrary collisions; use bounded collision scenarios and document the assumptions.

## 8. Implementation plan

### Phase 0: Baseline and traceability

1. Pin the current core and UDP specification revisions and a P release.
2. Maintain the model and implementation-conformance layout:

   ```text
   models/
     README.md
     requirements.csv
     PSrc/
     PSpec/
     PTst/
     Trace/
     traces/
   crates/
     carrot-conformance/
   ```

3. Build the requirements matrix and identify unspecified behavior.
4. Define discrete time, model bounds, fault model, and result-reporting format.
5. Record the current open items: file/chat application profiles, dynamic conflict policy, and concrete Rust API signatures.

**Exit criterion:** every normative requirement is mapped to a model element or an explicitly documented blocker.

### Phase 1: Core P model

1. Implement Node, SenderState, ReceiverState, Clock, Application, and Discovery machines.
2. Implement data/ACK/discovery codecs and bounded payload/buffer representations.
3. Implement sequence, retry, chunking, QoS, RX/TX/hybrid, and discovery state machines.
4. Add the safety and liveness monitors from section 7.
5. Start with S01-S15 and S22, using small model bounds.

**Exit criterion:** core scenarios pass within recorded bounds, and every counterexample has been classified and resolved or documented.

### Phase 2: UDP transport P model

1. Implement unbatched and batched datagram codecs.
2. Implement MTU calculations, queue snapshots, greedy batch formation, partial flush, and malformed-input handling.
3. Add batch loss, retry re-batching, multicast loopback, and sniffer models.
4. Add S16-S20 and the transport fault catalog.

**Exit criterion:** transport scenarios pass, including exact MTU boundaries and fifteen-frame queued flushes.

### Phase 3: Fault campaign and spec refinement

1. Run single, paired, burst, persistent, and bounded random fault combinations.
2. Minimize every counterexample to a reproducible trace.
3. Classify each result as a specification ambiguity, P model bug, or future implementation issue.
4. Add normative clarifications and regression scenarios to the specs and P model.
5. Rerun affected scenarios and the complete bounded suite.

**Exit criterion:** no unresolved safety counterexample remains within the declared model bounds; all limitations are documented.

### Phase 4: Implementation conformance (Rust example)

Rust is the current downstream implementation example; this phase is not part of the generic P model.

1. Implement fixed-width codecs, explicit big-endian conversion, fixed-buffer state, and caller-provided memory APIs.
2. Implement the core state machines and queued/flush API from the P model.
3. Add host-side unit tests, golden wire vectors, model-based state-machine tests, and property tests.
4. Optionally replay minimized P counterexamples through a language-neutral trace format as Rust regression tests.
5. Run tests with the standard test harness while keeping the library itself `#![no_std]`.

**Exit criterion:** the Rust implementation passes its host tests. Any P/Rust trace comparison uses the language-neutral format and is reported separately from P model verification.

### Phase 5: Linux, ESP32, and bindings

1. Maintain the Linux UDP multicast transport and benchmark reference client.
2. Test real multicast sniffing, batching, batch loss through a fault-injecting proxy, MTU behavior, and benchmark throughput. Test file transfer and chat after their profiles are defined.
3. Implement an ESP32 custom transport with caller-owned static pools and test TCM/region placement, alignment variants, cache/DMA attributes, and buffer lifetime in firmware integration tests.
4. Test zero-copy/DMA handoff on hardware when available; otherwise retain an abstract ownership model and mark hardware verification pending.
5. Add PyO3 bindings only after the core API stabilizes; test error propagation, buffer lifetimes, callback behavior, and GIL handling without changing core semantics.

**Exit criterion:** Linux integration tests pass and ESP32/binding results are recorded separately from host-only results.

### Phase 6: Scale and release gates

1. Increase node counts, queue depths, transfer lengths, and fault bounds in separate scalability scenarios.
2. Run long-running benchmark throughput tests and, after their profiles are defined, file/chat tests, plus sequence-wrap tests with near-wrap initial state.
3. Add CI jobs for P model checks, Rust tests, UDP integration, and target-specific tests.
4. Publish a verification report containing P version, bounds, scenario results, counterexample history, and untested limitations.

**Exit criterion:** all required release gates pass within their declared scope; no unbounded correctness claim is made from bounded P results.

## 9. Specification refinement loop

Every counterexample must follow this loop:

1. Save and minimize the trace.
2. Determine whether the specification, P model, or implementation is wrong.
3. If the specification is ambiguous, add a normative rule, state-machine transition, or wire requirement.
4. Add a regression scenario and, where applicable, a golden wire vector.
5. Update the requirements matrix and P model.
6. Rerun the affected tests and the full bounded suite.
7. Record the resolution and any remaining limitation.

This loop is the primary mechanism for using P to refine the specification rather than merely test an existing implementation.

## 10. Initial non-goals and blockers

The first P campaign should not attempt to verify undefined behavior. In particular:

- File-transfer and chat application wire formats are not yet defined; the benchmark profile is specified separately.
- Post-establishment dynamic ID conflict resolution still needs an application-level policy; model the current critical-callback behavior until then.
- Concrete Rust API signatures for borrowed buffers/descriptors and queued flush need to be fixed before binding-level conformance tests.
- Real DMA, cache coherence, and hardware multicast behavior require integration tests and cannot be proven by the abstract P model.

These items should be tracked as blockers or explicitly scoped follow-up phases, not silently excluded from the final verification report.
