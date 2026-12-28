# UDP unicast transport profile (draft)

Status: reviewed 2026-02-08; implementation pending.

This profile is the multicast profile (`udp_multicast_transport.md`) with
nothing but the addressing changed: sections 4, 5, 9, and 10 apply verbatim,
including `BATCH_MODE` rules, batch-magic diagnostics, buffer reporting, MTU
budgets, and non-blocking semantics. It is intended for robust
point-to-point transfers — reliable unicast feedback is already the recovery
path of choice there; this profile extends the same direct addressing to the
whole channel.

**Interchangeability is normative.** The two profiles MUST be exactly
interchangeable everywhere except peer addressing configuration:

- The wire is byte-identical. A datagram captured from a unicast channel
  parses with the multicast profile's decoder and vice versa; one sniffer
  implementation handles both.
- The transport API is the same operations with the same semantics
  (non-blocking receive, frame/batch send, reported maximum Carrot frame
  size, socket buffer requested-vs-effective reporting). A layered
  application — core, benchmark, or `carrot-sync` — MUST be able to run
  over either profile without knowing which one it is on.
- CLI behavior matches flag-for-flag; the multicast-only options
  (group address, interface selection) are simply absent, and the unicast
  profile adds exactly one input: the peer `address:port`.

## 1. Association

- A unicast channel is a 4-tuple `(local address, local port, peer address,
  peer port)`. Both endpoints bind a UDP socket; neither joins a group.
- The reference bind takes a local port and a single `peer = address:port`.
  The socket MAY `connect()` to the peer so that foreign datagrams are
  dropped by the kernel; otherwise the transport MUST discard datagrams from
  addresses other than the configured peer without counting them as Carrot
  errors.
- Multiple logical participants on one host use distinct local ports; the
  core is unchanged.

## 2. Send and receive rules

- Every frame — control, DATA, ACK, NACK — is sent directly to the peer.
  The feedback map of the multicast profile is not needed: all addressing is
  inherently unicast.
- The transport reports the peer address as the origin of every received
  frame; there is no per-frame source discovery and no loopback marking
  (a peer address equals the local socket only in a self-test, which the
  transport SHOULD flag as loopback).
- `BATCH_MODE` rules are identical to the multicast profile: configured, not
  auto-detected, mismatch yields the named diagnostic.

## 3. Path MTU

`PATH_MTU` applies to the unicast path; the same 8 + 2 + frame envelope
budget and `max_carrot_frame_size` derivation apply. PMTU discovery is out
of scope for V1 (same as the multicast profile).

## 3b. Asynchronous ICMP errors

A connected UDP socket reports ICMP errors from earlier transmissions
asynchronously through `recv` (Linux: `ECONNREFUSED`, `ECONNRESET`,
`EHOSTUNREACH`, `ENETUNREACH`). These are transient: a peer that was not
yet listening when a frame left — typically a startup announcement before
the peer has bound — MUST NOT abort the receive loop or the test. The
transport swallows them as empty receives.

## 4. Liveness

The transport is connectionless. Transport-level liveness is defined by the
core: `poll(now)`, the receiver-liveness timer for reliable senders, and
application control handshakes (for example benchmark STOP or a transfer
finish). Loss of carrier is reported as `ReceiverLiveness` for a tracked
receiver, never as a transport error.

## 5. Congestion behavior

Same posture as the multicast profile: unmanaged L4S/DCTCP is out of scope;
recovery traffic is rate-shaped by the core retry state machine. Because
each channel is point-to-point, per-flow fairness is one flow per channel;
an application fanning out to N peers MUST either interleave flushes or
apply its own pacing.

## 6. Conformance checklist

Every item of the multicast profile's conformance tests (its section 9)
applies with peer addressing substituted for group addressing; the
group-visibility and feedback-fallback clauses of its item 10 are moot here
and the loopback clause of its item 11 reduces to the self-test case of
section 2. In addition:

14. A pair bound with matching ports and peer addresses exchanges batched and
    unbatched datagrams that decode identically to the multicast profile.
15. Datagrams from a non-configured address do not reach the core and do not
    increment Carrot error counters.
16. Batch-mode mismatch produces the named diagnostic.
17. Sending with no peer configured (or an unresolved peer) fails explicitly.
18. A wire capture from a unicast session parses with the multicast
    profile's frame/batch decoder without modification.
