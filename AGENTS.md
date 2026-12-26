# Carrot protocol development process

The Carrot codebase is entirely specification driven.
Every feature must start as a comprehensive specification, which then gets a reference implementation.

ALL CHANGES TO SPECIFICATIONS REQUIRE REVIEW WITH A HUMAN.

Before implementing any Rust or other code, the specification MUST be fully modelled in P.
Create simulations in P for a reasonably comprehensive set of positive and negative scenarios.
Use these simulations to evaluate if the design is appropriate given the user-defined goals.

These P simulations are used to compare functionality with language-specific implementations to ensure implementation compliance with the spec.

## Rust reference implementation

Carrot has a Rust reference implementation with several reference applications.

1. `carrot-core`: a `#![no_std]` core library that handles protocol behavior with fixed-buffer APIs and supports resource-constrained environments.
2. `carrot-udp`: a Linux UDP multicast transport with unbatched and batched datagrams.
3. `carrot-bench`: a benchmarking client/server application with read, echo, and broadcast modes and goodput, loss, latency, RTT, and retry metrics.
4. `carrot-conformance`: language-neutral trace parsing and Rust tests using P baseline fixtures.

See the top-level `README.md` for the current protocol, transport, and implementation status.

All Rust implementations must be extensively unit tested.

## Integration testing strategy

Run relevant multi-node integration tests for affected transports before considering changes complete, and record untested platforms and hardware limitations explicitly.

Any unexpected finding in integration tests should result in more comprehensive P simulations.
