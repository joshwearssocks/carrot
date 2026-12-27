# UDP unicast transport profile (draft)

Status: DRAFT for review. Not yet normative.

This profile carries the same datagram and Carrot frame formats as the UDP
multicast profile (`udp_multicast_transport.md` — sections 4, 5, 9, 10 apply
verbatim, including `BATCH_MODE` rules, batch-magic diagnostics, and buffer
reporting) but addresses peers directly instead of a multicast group. It is
intended for robust point-to-point transfers — reliable unicast feedback is
already the recovery path of choice there; this profile extends the same
direct addressing to the whole channel.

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

1. A pair bound with matching ports and peer addresses exchanges batched and
   unbatched datagrams that decode identically to the multicast profile.
2. Datagrams from a non-configured address do not reach the core and do not
   increment Carrot error counters.
3. `max_carrot_frame_size` and buffer reporting behave as in the multicast
   profile.
4. Batch-mode mismatch produces the named diagnostic.
5. Sending with no peer configured (or an unresolved peer) fails explicitly.
