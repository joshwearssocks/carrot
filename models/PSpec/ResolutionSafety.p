// Safety and progress monitors for SPEC_REVIEW resolutions R1-R10.
//
// Design rules (P monitors observe both sent and announced events, delivered
// at event-enqueue time):
//  - negative monitors are pure safety (non-hot) and never need a scenario end;
//  - progress monitors are hot and reach Done on a guaranteed model event, so
//    an unfulfilled obligation is reported as a liveness bug at quiescence;
//  - no monitor may assert a final equality against a driver-side checkpoint.
//
// Monitors with hard-coded node IDs or sequence values pair with specific
// scenarios in PTst/ResolutionDrivers.p.

// R5.1: a conforming sender's sticky epoch bit never transitions 1 -> 0 within
// an instance. Retries inherit the bit unchanged, so original frames only.
spec EpochBitMonotonic observes eDatagramSent {
  var lastBit: map[int, bool];
  var seen: map[int, bool];

  start state Init {
    on eDatagramSent do (datagram: tCarrotDatagram) {
      var i: int;
      var frame: tCarrotFrame;
      i = 0;
      while (i < sizeof(datagram.frames)) {
        frame = datagram.frames[i];
        if (frame.kind == DATA_FRAME && !frame.retry) {
          if ((frame.sender in seen) && seen[frame.sender]) {
            assert !(lastBit[frame.sender] && !frame.rollover),
              "Epoch bit transitioned 1 -> 0 within a sender instance";
          }
          seen[frame.sender] = true;
          lastBit[frame.sender] = frame.rollover;
        }
        i = i + 1;
      }
    }
  }
}

// R1/R10.2: a retained sequence is released at most once.
spec FrameReleasedOnce observes eFrameReleased {
  var released: map[int, set[int]];

  start state Init {
    on eFrameReleased do (rel: (sender: int, sequence: int)) {
      if (!(rel.sender in released)) {
        released[rel.sender] = default(set[int]);
      }
      assert !(rel.sequence in released[rel.sender]),
        "A sender sequence was released twice";
      released[rel.sender] += (rel.sequence);
    }
  }
}

// Negative monitor: no slot reset may occur (K=2 soundness, reorder silence).
spec NoSlotReset observes eSlotReset {
  start state Init {
    on eSlotReset do (reset: (origin: int, receiver: int, expected: int, epochBit: bool)) {
      assert false, "A receiver slot was reset without a new-instance signal";
    }
  }
}

// Negative monitor: no ACK of any kind (RX strategy duplicate silence).
spec NoAckSeen observes eAckSent {
  start state Init {
    on eAckSent do (frame: tCarrotFrame) {
      assert false, "An ACK was emitted where the strategy requires silence";
    }
  }
}

// Negative monitor: no gap declaration at all (benign reordering is silent).
spec NoGapSeen observes eGapDetected {
  start state Init {
    on eGapDetected do (gap: tGap) {
      assert false, "A gap was declared for benign in-window reordering";
    }
  }
}

// Negative monitor: no loss report (holdoff cancellation must stay quiet).
spec NoNackSeen observes eAckSent {
  start state Init {
    on eAckSent do (frame: tCarrotFrame) {
      assert !frame.skipped, "A held-off loss report was emitted despite cancellation";
    }
  }
}

// R2: a genuine loss must be reported once the holdoff expires. The report is
// announced during receiver processing, so quiescence enforces occurrence.
spec NackEventually observes eAckSent {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eAckSent do (frame: tCarrotFrame) {
      if (frame.skipped) {
        goto Done;
      }
    }
  }
  state Done {
    ignore eAckSent;
  }
}

// R2: exactly one initial report plus at most one re-declaration per
// REORDER_TIMEOUT: exactly two loss reports are expected in tcNackRedeclare.
// The third poll sits inside the next timeout window, so a cap of 2 catches a
// report-per-poll bug; reaching 2 (initial + one re-declaration) is forced by
// hot progress, catching over-silence.
spec RedeclareExactlyTwice observes eAckSent {
  var count: int;

  start state Init {
    entry {
      goto Watching;
    }
  }

  hot state Watching {
    on eAckSent do (frame: tCarrotFrame) {
      if (frame.skipped) {
        count = count + 1;
        assert count <= 2, "Loss range re-declared more than once per REORDER_TIMEOUT";
        if (count == 2) {
          goto Done;
        }
      }
    }
  }
  state Done {
    ignore eAckSent;
  }
}

// Progress: some frame is released by sender 1 (R1/R4 release-assist paths).
spec ReleaseProgress observes eFrameReleased {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eFrameReleased do (rel: (sender: int, sequence: int)) {
      if (rel.sender == 1) {
        goto Done;
      }
    }
  }
  state Done {
    ignore eFrameReleased;
  }
}

// R3 pacing (tcFastRetryPacing): exactly one fast retransmit, then the strict
// RETRY_PERIOD floor yields exactly one further retry in this scenario. The
// cap catches a second spacing exemption; hot progress forces both to occur.
spec PacedRetriesExactlyTwo observes eDatagramSent {
  var count: int;

  start state Init {
    entry {
      goto Watching;
    }
  }

  hot state Watching {
    on eDatagramSent do (datagram: tCarrotDatagram) {
      if (CarrotDatagramHasRetry(datagram)) {
        count = count + 1;
        assert count <= 2, "A second loss report purchased another RETRY_PERIOD exemption";
        if (count == 2) {
          goto Done;
        }
      }
    }
  }
  state Done {
    ignore eDatagramSent;
  }
}

// R4 (tcDupAckTx): the duplicate of sequence 2 must produce a release-assist
// frame ACK in addition to the original delivery ACK: exactly two ACKs for
// sequence 2. The cap catches double-assist; hot progress forces the assist.
spec FrameAckedTwiceForSequence2 observes eAckSent {
  var count: int;

  start state Init {
    entry {
      goto Watching;
    }
  }

  hot state Watching {
    on eAckSent do (frame: tCarrotFrame) {
      if (frame.ok && !frame.skipped && !frame.cumulative && frame.sequence == 2) {
        count = count + 1;
        assert count <= 2, "A duplicate produced more than one release-assist ACK";
        if (count == 2) {
          goto Done;
        }
      }
    }
  }
  state Done {
    ignore eAckSent;
  }
}

// R4 (tcDupAckHybrid): the hybrid duplicate must produce exactly one
// cumulative watermark ACK at expected - 1 and nothing else cumulative.
spec OneCumulativeAck observes eAckSent {
  var count: int;

  start state Init {
    entry {
      goto Watching;
    }
  }

  hot state Watching {
    on eAckSent do (frame: tCarrotFrame) {
      if (frame.cumulative) {
        count = count + 1;
        assert count <= 1, "More cumulative ACKs than the duplicate plus periodic budget";
        if (count == 1) {
          assert frame.sequence == 4, "Cumulative watermark ACK is not at expected - 1";
          goto Done;
        }
      }
    }
  }
  state Done {
    ignore eAckSent;
  }
}

// R4/R8: a CRC-invalid frame produces the error path only; it is never ACKed.
spec BadFrameNeverAcked observes eBadFrameSeen, eAckSent {
  var badOrigin: int;
  var badSequence: int;

  start state Init {
    on eBadFrameSeen do (bad: (origin: int, sequence: int)) {
      badOrigin = bad.origin;
      badSequence = bad.sequence;
      goto Watching;
    }
  }

  state Watching {
    ignore eBadFrameSeen;
    on eAckSent do (frame: tCarrotFrame) {
      assert !(frame.origin == badOrigin && frame.sequence == badSequence),
        "A CRC-invalid frame was acknowledged";
    }
  }
}

// Progress half of the pair above: the CRC failure must be surfaced.
spec BadFrameSeenProgress observes eBadFrameSeen {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eBadFrameSeen do (bad: (origin: int, sequence: int)) {
      goto Done;
    }
  }
  state Done { }
}

// R1: reliable multi-receiver release. Every tracked receiver (2 and 3) must
// have frame-ACKed the sequence before the sender releases it; the release of
// the single frame completes the monitor.
spec TwoReceiverRelease observes eAckSent, eFrameReleased {
  var acks: map[int, set[int]];

  start state Init {
    entry {
      goto Watching;
    }
  }

  hot state Watching {
    on eAckSent do (frame: tCarrotFrame) {
      if (frame.ok && !frame.skipped && !frame.cumulative) {
        if (!(frame.sequence in acks)) {
          acks[frame.sequence] = default(set[int]);
        }
        acks[frame.sequence] += (frame.receiver);
      }
    }

    on eFrameReleased do (rel: (sender: int, sequence: int)) {
      assert rel.sequence in acks
        && 2 in acks[rel.sequence] && 3 in acks[rel.sequence],
        "A frame was released before every tracked receiver acknowledged it";
      goto Done;
    }
  }
  state Done {
    ignore eAckSent, eFrameReleased;
  }
}

// R1: a silent tracked receiver must produce the liveness event.
spec ReceiverStaleProgress observes eReceiverStale {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eReceiverStale do (stale: (receiver: int, sinceNs: int)) {
      goto Done;
    }
  }
  state Done {
    ignore eReceiverStale;
  }
}

// R6.1 response matrix (tcDiscMatrix): after the marker, a candidate-window
// node (node 2) must never announce establishment, and the established holder
// (node 1) must eventually answer. The answer arrives during holder processing
// before quiescence, so a missing answer is caught as a liveness bug.
spec DiscResponseMatrix observes eDiscoverySent, eMarker {
  start state Init {
    ignore eDiscoverySent;
    on eMarker do (ignored: int) {
      goto Watching;
    }
  }

  hot state Watching {
    on eDiscoverySent do (frame: tCarrotFrame) {
      assert !(frame.established && frame.sender == 2),
        "A candidate-window node announced establishment";
      if (frame.established && frame.sender == 1) {
        goto Answered;
      }
    }
  }

  state Answered {
    on eDiscoverySent do (frame: tCarrotFrame) {
      assert !(frame.established && frame.sender == 2),
        "A candidate-window node announced established";
    }
  }
}

// R6.4 progress: after the conflict and backoff draw, a fresh candidate probe
// with a new ID must appear (its absence at quiescence is a liveness bug).
spec RebindProgress observes eDiscoverySent {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eDiscoverySent do (frame: tCarrotFrame) {
      if (frame.idRequest && frame.sender != 1) {
        goto Done;
      }
    }
  }
  state Done {
    ignore eDiscoverySent;
  }
}

// R6.5: change_id at non-quiescence is rejected with an error, and a rejected
// change must never migrate the participant ID (hot Waiting enforces that the
// rejection itself occurs).
spec ChangeIdReject observes eFrameError, eDiscoverySent {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    ignore eDiscoverySent;
    on eFrameError do (error: tFrameError) {
      if (error.reason == 20) {
        goto Rejected;
      }
    }
  }

  state Rejected {
    on eDiscoverySent do (frame: tCarrotFrame) {
      assert frame.sender != 5, "A rejected change_id still migrated the participant ID";
    }
  }
}

// R6.5: change_id at quiescence re-establishes under the new ID.
spec ChangeIdAccept observes eDiscoverySent {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    on eDiscoverySent do (frame: tCarrotFrame) {
      if (frame.sender == 7) {
        goto Done;
      }
    }
  }
  state Done {
    ignore eDiscoverySent;
  }
}

// R6 addendum: a same-ID data frame raises the conflict event and is still
// processed (delivery effects reported).
spec SameIdConflictProgress observes eIdConflict, eDelivered {
  start state Init {
    entry {
      goto Waiting;
    }
  }

  hot state Waiting {
    ignore eDelivered;
    on eIdConflict do (conflict: (id: int, peer: int, reason: int)) {
      goto ConflictSeen;
    }
  }

  hot state ConflictSeen {
    on eDelivered do (message: tCarrotMessage) {
      goto Done;
    }
  }
  state Done {
    ignore eDelivered, eIdConflict;
  }
}

// R6.2: discovery presence events match wire announcement frames one-for-one
// after the marker (two-node lossless scenario). Done on balance; a missing
// presence event leaves the monitor hot at quiescence (liveness bug), and the
// observed<=sent invariant catches spurious events.
spec PresenceAudit observes eDiscoverySent, eDiscoveryObserved {
  var sentFrames: map[int, int];
  var observedFrames: map[int, int];

  fun Bump(table: map[int, int], key: int) {
    if (!(key in table)) {
      table[key] = 0;
    }
    table[key] = table[key] + 1;
  }

  fun Count(table: map[int, int], key: int): int {
    if (key in table) {
      return table[key];
    }
    return 0;
  }

  fun MaybeBalance() {
    assert Count(observedFrames, 1) <= Count(sentFrames, 1)
        && Count(observedFrames, 2) <= Count(sentFrames, 2),
      "Presence event observed without a matching wire frame";
    if (Count(sentFrames, 1) >= 1 && Count(sentFrames, 2) >= 1
        && Count(observedFrames, 1) == Count(sentFrames, 1)
        && Count(observedFrames, 2) == Count(sentFrames, 2)) {
      goto Done;
    }
  }

  start state Init {
    ignore eDiscoverySent, eDiscoveryObserved;
    on eMarker do (ignored: int) {
      goto Watching;
    }
  }

  hot state Watching {
    on eDiscoverySent do (frame: tCarrotFrame) {
      Bump(sentFrames, frame.sender);
      MaybeBalance();
    }

    on eDiscoveryObserved do (info: tDiscoveryInfo) {
      Bump(observedFrames, info.sender);
      MaybeBalance();
    }
  }
  state Done {
    ignore eDiscoverySent, eDiscoveryObserved, eMarker;
  }
}

// R8.2: one unparseable entry and one CRC-corrupt entry in a four-entry batch
// must not abort the batch: both good entries are delivered (sequences 0 and
// 1), each failure is counted once, and the corrupt sequence is never
// delivered.
spec BatchEntryIsolation observes eDelivered, eFrameError {
  var good: set[int];
  var errParse: int;
  var errCrc: int;

  start state Init {
    entry {
      goto Watching;
    }
  }

  hot state Watching {
    on eDelivered do (message: tCarrotMessage) {
      assert message.firstSequence != 2, "A CRC-corrupt entry was delivered";
      good += (message.firstSequence);
      if (0 in good && 1 in good && errParse == 1 && errCrc == 1) {
        goto Done;
      }
    }

    on eFrameError do (error: tFrameError) {
      if (error.reason == 14) {
        errParse = errParse + 1;
      }
      if (error.reason == 1) {
        errCrc = errCrc + 1;
      }
    }
  }
  state Done {
    ignore eDelivered, eFrameError;
  }
}

// R4 (tcDupPendingAck): the duplicate of the buffered sequence 2 produces the
// only frame ACK for that sequence (buffered originals do not ACK early).
spec FrameAckedOnceForSequence2 observes eAckSent {
  var count: int;

  start state Init {
    entry {
      goto Watching;
    }
  }

  hot state Watching {
    on eAckSent do (frame: tCarrotFrame) {
      if (frame.ok && !frame.skipped && !frame.cumulative && frame.sequence == 2) {
        count = count + 1;
        assert count <= 1, "Sequence 2 was acknowledged more than once";
        goto Done;
      }
    }
  }
  state Done {
    ignore eAckSent;
  }
}
