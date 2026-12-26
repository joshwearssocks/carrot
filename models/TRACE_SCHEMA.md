# Carrot trace schema

`trace_schema.json` defines the language-neutral trace format used to compare the P model with implementation-specific drivers. The schema is versioned independently of the protocol and does not require Rust, Python, or any other target language.

## Trace envelope

A trace contains:

- `schemaVersion`: currently `0.1.0`.
- `scenarioId`: the P scenario or implementation scenario identifier.
- `requirementIds`: requirement identifiers from `requirements.csv`.
- `bounds`: the finite model bounds, including node count and maximum steps.
- `schedule` (optional): scheduling strategy, seed, and schedule identifier for deterministic replay.
- `events`: ordered observable events.

`step` values must increase monotonically within a trace. `logicalTime` is a nondecreasing model timestamp unless a trace explicitly records a clock correction. Timestamps may be JSON integers for small model values or decimal strings for full-width values; implementations must not lose precision through floating-point conversion.

## Event normalization

| P/model event | Trace event | Required normalized data |
| ---- | ---------- | ------------------------ |
| `eQueueMessage` | `QUEUE` | Sender and payload/frame data |
| `eFlush` | `FLUSH` | Sender and queued-frame snapshot |
| `eSendFrames`, `eSendAck` | `SEND` | Frames, destination/broadcast, and sender |
| `eDatagramSent`, `eWireDatagram` | `DATAGRAM` | Batch flag, MTU, frames, and optional wire bytes |
| `eFrame` | `FRAME` or `DISCOVERY` | Decoded frame; discovery frames use `DISCOVERY` |
| `eDelivered` | `DELIVER` | Sender, receiver, first/last sequence, payload, and completion |
| `eGapDetected` | `GAP` | Origin, first missing sequence, and count |
| `eAckSent` | `ACK` or `GAP` | ACK fields; loss reports use `GAP` |
| Retry transmission | `RETRY` | Original and retry sequence/ordinal/payload identity |
| `eFrameError`, `eLateDropped`, `eRetryExhausted` | `ERROR` | Origin, reason, and related message |
| `eExpectDeliveries` | `EXPECT` | Expected delivery count |
| `eLatencySample` | `METRICS` | Validity, value, and clock-synchronization state |
| Buffer lifecycle events | `BUFFER_*` | Handle and lifecycle state |

Every event has `step`, `event`, and `logicalTime`. Sender and receiver participant IDs are 14-bit values. Frame sequence numbers are 16-bit values and retry ordinals are 8-bit values. Payload bytes are integers from 0 through 255.

## Frame and datagram normalization

The `frame` object uses `kind` values `DATA`, `ACK`, and `DISCOVERY`. Include all fields applicable to that kind:

- Data: sender, sequence, chunk, `more`, retry state/ordinal, rollover, time-misalignment, payload, CRC, and origin timestamp.
- ACK: receiver, origin, sequence, OK/late/skipped/cumulative flags, timestamp-presence flag, missed count, receive timestamp, and time-misalignment flag.
- Discovery: sender, established/conflict/announce-request/ID-request/time-announce flags, retry ordinal, and origin timestamp.

A `datagram` contains `batched`, `mtu`, and the ordered `frames` array. `wireBytes` is optional and is used when byte-level interoperability is being checked. A batched datagram includes the transport envelope semantics; it does not create a new Carrot sequence number.

## Fault normalization

The `fault` field is one of:

`NONE`, `DROP`, `DUPLICATE`, `REORDER`, `DELAY`, `CORRUPT`, `PARTIAL_SEND`, `QUEUE_FULL`, `BUFFER_FULL`, `CLOCK_SKEW`, or `ID_CONFLICT`.

The fault describes the injected condition, not necessarily the resulting protocol event. For example, a dropped datagram may later produce `GAP` and `RETRY` events.

## Comparison rules

1. Deterministic regression traces may be compared event-for-event when they have the same `schedule` identifier and normalized event sequence.
2. Nondeterministic PEx traces must be compared using their invariants, allowed event sets, and scenario coverage. Different legal interleavings are not implementation failures.
3. A minimized PEx counterexample should include its scenario ID, bounds, fault schedule, and normalized events so an implementation can replay it.
4. Delivery identity is `(sender, receiver, firstSequence)`. The same message delivered to different participants is not a duplicate.
5. Implementations must preserve full-width timestamps as decimal values; JSON floating-point numbers are not acceptable for nanosecond timestamps.

## Example fragment

```json
{
  "schemaVersion": "0.1.0",
  "scenarioId": "tcFanout3",
  "requirementIds": ["REQ-MANY-001"],
  "bounds": { "nodes": 4, "maxSteps": 100 },
  "schedule": { "strategy": "pex", "seed": 123, "id": "fanout-003" },
  "events": [
    {
      "step": 0,
      "event": "EXPECT",
      "logicalTime": "0",
      "details": { "expectedDeliveries": 3 }
    },
    {
      "step": 1,
      "event": "DELIVER",
      "logicalTime": "1",
      "sender": 1,
      "receiver": 2,
      "details": { "firstSequence": 0, "lastSequence": 0, "complete": true }
    }
  ]
}
```

The example is an event fragment, not a complete fan-out trace; a complete trace includes all expected deliveries.
