# Carrot

Carrot is a lightweight, transport-independent communication protocol for logical channels, including many-to-many multicast. It combines maximum-latency QoS with built-in observability and recovery. Application payloads remain opaque: applications choose their own serialization and compression.

## Protocol features

- Data, acknowledgement/loss-report, and discovery frames with explicit big-endian encoding and payload CRC-16.
- 14-bit participant IDs, 16-bit sequence numbers, duplicate suppression, reordering, gap detection, and sequence rollover.
- Message fragmentation and reassembly, bounded queues and windows, queue/flush APIs, and incomplete-message timeouts.
- RX, TX, and hybrid observability. Retry is independent of observability; the reliable preset supports TX/hybrid retry-until-ACK with backpressure.
- Latency metrics, deadlines, and `DROP`, `ALL`, and `LATEST` stale-data policies. Sequence and recovery features continue without clock synchronization.
- Static or dynamic participant discovery, announcements, ID requests, and conflict reporting.
- Caller-provided buffers and pools with no operating-system or heap-allocation requirement for the fixed-buffer core API.

## Implemented transports

| Transport | Status | Implementation |
| --- | --- | --- |
| Linux IPv4 UDP multicast | Implemented | `crates/carrot-udp`; unbatched and batched datagrams, MTU-aware batching, interface selection, and configurable multicast loopback |

The core transport API supports custom borrowed-buffer, scatter-gather, and DMA designs, but no custom transport is implemented yet. CAN-FD is reserved for future work; no other transport is currently implemented.

## Rust reference implementations

The Cargo workspace contains:

| Crate | Specification | Purpose |
| --- | --- | --- |
| `carrot-core` | [Core protocol](specifications/carrot_core.md) | `#![no_std]` protocol core, wire codecs, CRC, fixed-buffer APIs, sequencing, recovery, QoS, and discovery |
| `carrot-udp` | [UDP multicast transport](specifications/udp_multicast_transport.md) | `std` Linux UDP multicast transport |
| `carrot-bench` | [Benchmark application](specifications/performance_benchmark_tool.md) | Benchmark client/server with read, echo, and broadcast modes, plus goodput, loss, latency, RTT, and retry metrics |
| `carrot-conformance` | [Core protocol](specifications/carrot_core.md), [UDP multicast transport](specifications/udp_multicast_transport.md) | Language-neutral trace reader and Rust P-baseline conformance tests |

File-transfer and chat application profiles and implementations remain future work.

## Specifications

- [Core protocol](specifications/carrot_core.md)
- [Ethernet/UDP multicast transport](specifications/udp_multicast_transport.md)
- [Performance benchmarking application](specifications/performance_benchmark_tool.md)

## Development and verification

Carrot is specification driven. Every feature starts with a comprehensive specification. Before implementing Rust or another language, the specification must be fully modeled in [P](https://github.com/p-org/P), with positive and negative simulations used to evaluate the design.

### P models, requirements, and conformance

The target-language-neutral P model is an executable behavioral reference. Its bounded PEx runs exercise safety, liveness, edge cases, and injected faults; a passing bounded run is not an unbounded proof for every deployment.

[`models/requirements.csv`](models/requirements.csv) traces requirements to specification sections, P scenarios, normalized traces, Rust tests, and integration tests. Unspecified or unresolved requirements are marked as blockers rather than omitted.

Each language implementation needs its own adapter and test harness while the P model remains implementation independent. To assess conformance:

1. Select a requirement and P scenario, then generate or select a bounded PEx trace and, when needed, its deterministic fault schedule.
2. Feed the same events to the implementation and emit normalized events using [`models/trace_schema.json`](models/trace_schema.json).
3. For deterministic schedules, compare normalized traces. For nondeterministic scenarios, compare allowed outcomes, invariants, and coverage rather than requiring identical interleavings.
4. Replay minimized counterexamples and classify failures as specification, model, or implementation issues. Any specification change requires human review.
5. Test real transports and target-specific memory behavior separately from abstract model checking.

Rust conformance uses `carrot-conformance` and the fixtures in [`models/traces`](models/traces). See the [consolidated P model and conformance guide](models/README.md) and the [full verification strategy](verification_strategy.md).

### Rust tests and integration testing

All Rust implementations require extensive unit testing. From the repository root:

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo check -p carrot-core --lib
```

Run relevant multi-node transport integration tests before considering affected changes complete. Record untested platforms and hardware limitations explicitly. Unexpected integration findings should lead to more comprehensive P simulations and regression scenarios.
