# Carrot

Carrot is a lightweight, transport-independent communication protocol for logical channels, including many-to-many multicast. It combines maximum-latency QoS with built-in observability and recovery. Application payloads remain opaque: applications choose their own serialization and compression.

## Protocol features

- **Participant discovery** — participants join a channel with static or dynamically assigned IDs, with announcements, peer discovery, and conflict detection reported to the application.
- **Always-on observability** — every mode tracks per-sender loss, duplicates, reordering, gaps, incomplete messages, and RX latency statistics. Senders can additionally collect per-frame ACKs, cumulative ACKs, or loss reports. Sequence-based observability works without clock synchronization; latency reporting degrades gracefully when clocks are unsynchronized.
- **Retries and reliability** — retransmission is independent of the observability mode: senders can act on loss reports and retry unacknowledged frames on a configurable budget, with explicit notification when a frame is exhausted. The reliable preset retries until acknowledged and applies backpressure rather than silently dropping frames.
- **Latency-aware QoS** — each channel has a maximum-latency target and a stale-data policy (`DROP`, `ALL`, or `LATEST`) that governs whether late or superseded messages are delivered.
- **Fragmentation** — messages larger than the transport's frame limit are split and reassembled transparently; partial messages are never delivered as complete, and incomplete assemblies are reported or time out.
- **Embedded-friendly core** — single-threaded, no operating system or heap allocation required; all buffers are caller-provided so the memory footprint is fixed and configurable per channel.

## Implemented transports

| Transport | Status | Implementation |
| --- | --- | --- |
| Linux IPv4 UDP multicast | Implemented | `crates/carrot-udp`; unbatched and batched datagrams, MTU-aware batching, interface selection, configurable multicast loopback, group or unicast feedback addressing, and post-bind socket buffers with requested-versus-effective reporting |
| Linux IPv4 UDP unicast | Implemented | Same `crates/carrot-udp` library and wire format as the multicast profile; `Channel::Unicast { peer }` selects point-to-point operation with kernel source filtering, interchangeable everywhere except peer addressing |

The core transport API supports custom borrowed-buffer, scatter-gather, and DMA designs, but no custom transport is implemented yet. CAN-FD is reserved for future work; no other transport is currently implemented.

## Rust reference implementations

The Cargo workspace contains:

| Crate | Specification | Purpose |
| --- | --- | --- |
| `carrot-core` | [Core protocol](specifications/carrot_core.md) | `#![no_std]` protocol core, wire codecs, CRC, fixed-buffer APIs, sequencing, recovery, QoS, and discovery |
| `carrot-udp` | [UDP multicast transport](specifications/udp_multicast_transport.md) | `std` Linux UDP multicast transport |
| `carrot-bench` | [Benchmark application](specifications/performance_benchmark_tool.md) | Benchmark client/server with read, echo, and broadcast modes, plus goodput, loss, latency, RTT, and retry metrics |
| `carrot-conformance` | [Core protocol](specifications/carrot_core.md), [UDP multicast transport](specifications/udp_multicast_transport.md) | Language-neutral trace reader and Rust P-baseline conformance tests |
| `carrot-sync` | [File transfer tool](specifications/file_transfer_tool.md) | Reliable file transfer application: `FT_*` messages over reliable DATA chunks, `.part` + SHA-256 verification + rename, per-second progress, per-frame transient-error tolerance |

## Specifications

- [Core protocol](specifications/carrot_core.md)
- [Ethernet/UDP multicast transport](specifications/udp_multicast_transport.md)
- [Performance benchmarking application](specifications/performance_benchmark_tool.md)
- [UDP unicast transport profile](specifications/udp_unicast_transport.md) (implemented in `crates/carrot-udp`)
- [File transfer tool `carrot-sync`](specifications/file_transfer_tool.md) (implemented in `crates/carrot-sync`)

## Open work

Carried forward from the specification review and adversarial audit (both
resolved in full; retained in git history under `SPEC_REVIEW.md` and
`FINDINGS.md`):

**Open protocol decisions**

- Message total-length declaration in the first chunk: enables receiver
  pre-validation of reassembly capacity and buffer-full rejection before
  assembly starts. Wire change needing its own design pass.
- Reserved frame type `3`: decide whether it is the security/authentication
  profile or the generic extension frame rather than leaving both unclaimed.

**Efficiency backlog** (non-normative performance work)

- Batch pacing in the benchmark rate limiter (per-interval burst quota) to
  raise the packets-per-second ceiling.
- `recvmmsg`/`sendmmsg` syscall batching in the transport RX/TX loops.
- `SO_TIMESTAMPING` (hardware where available) so receive-ingress timestamps
  and latency benchmarks separate clock skew from socket-queue delay.
- Retransmit coalescing: one flush/batch per retry pass across overlapping
  NACK ranges instead of per-entry events.
- Adaptive retry spacing: bounded exponential backoff per frame after
  successive failed retries.
- Faster CRC (slice-by-8 or word-wise) for high-throughput receivers.
- Publish the event-queue sizing formula
  (`1 gap event + ceil(max_gap/255) NACKs + deliveries + retry events`) and
  a reassembly-capacity note in the core spec.

**Integration paths not yet exercised**

- Sequence-wrap epoch transition on a live wire (P-verified only).
- Reliable fan-out to dissimilar links simultaneously (wired + WiFi clients
  on one sender); needs a longer-duration run than the current testbed
  provides.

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
