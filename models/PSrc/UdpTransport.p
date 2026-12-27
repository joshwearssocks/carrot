// UDP multicast transport model with registered recipients, unified Carrot
// frame batching, MTU checks, queued-send snapshots, and optional loss.
machine UdpTransport {
  var mtu: int;
  var batchEnabled: bool;
  var dropEnabled: bool;
  var nodes: map[int, machine];
  var observer: machine;
  var expectedNodes: int;
  var readySent: bool;
  var partialEnabled: bool;
  var failAfter: int;
  var ackObserver: machine;
  var ackWatchOrigin: int;
  var ackWatching: bool;
  var ackSeenOrigin: int;

  start state Init {
    entry(config: (mtu: int, batchEnabled: bool, dropEnabled: bool)) {
      mtu = config.mtu;
      batchEnabled = config.batchEnabled;
      dropEnabled = config.dropEnabled;
      nodes = default(map[int, machine]);
      expectedNodes = 0;
      readySent = false;
      partialEnabled = false;
      failAfter = 0;
      ackWatchOrigin = -1;
      ackWatching = false;
      ackSeenOrigin = -1;
      goto Ready;
    }
  }

  state Ready {
    on eRegisterNode do (registration: (id: int, node: machine)) {
      nodes[registration.id] = registration.node;
      MaybeReady();
    }

    on eUnregisterNode do (id: int) {
      if (id in nodes) {
        nodes -= (id);
      }
    }

    on eSetObserver do (registration: (observer: machine, expected: int)) {
      observer = registration.observer;
      expectedNodes = registration.expected;
      MaybeReady();
    }

    on eSetPartial do (configuration: (enabled: bool, after: int)) {
      assert configuration.after >= 0, "Invalid partial-flush threshold";
      partialEnabled = configuration.enabled;
      failAfter = configuration.after;
    }

    on eSendFrames do (request: tSendRequest) {
      PackAndSend(request);
    }

    on eSendAck do (frame: tCarrotFrame) {
      SendAckDatagram(frame);
    }

    on eWatchAck do (registration: (observer: machine, origin: int)) {
      ackObserver = registration.observer;
      ackWatchOrigin = registration.origin;
      if (ackSeenOrigin == registration.origin) {
        // feedback was already routed before the watch was installed
        ackWatching = false;
        ackSeenOrigin = -1;
        send ackObserver, eAckRouted;
      } else {
        ackWatching = true;
      }
    }

    // Checkpoints routed through the transport are ordered after all earlier
    // datagram emissions; re-announce them for monitors.
    on eMarker do (ignored: int) { }

    on eScenarioEnd do (ignored: int) { }
  }

  fun MaybeReady() {
    if (!readySent && expectedNodes > 0 && sizeof(nodes) >= expectedNodes) {
      readySent = true;
      send observer, eTransportReady;
    }
  }

  fun PackAndSend(request: tSendRequest) {
    var accepted: seq[tCarrotFrame];
    var remaining: seq[tCarrotFrame];
    var savedRequest: tSendRequest;
    if (partialEnabled && sizeof(request.frames) > failAfter) {
      accepted = CarrotSliceFrames(request.frames, 0, failAfter);
      remaining = CarrotSliceFrames(request.frames, failAfter, sizeof(request.frames) - failAfter);
      savedRequest = request;
      savedRequest.frames = accepted;
      partialEnabled = false;
      PackFrames(savedRequest);
      partialEnabled = true;
      if (request.sender in nodes) {
        send nodes[request.sender], eSendResult, (sentCount = failAfter, remaining = remaining);
      }
      return;
    }
    PackFrames(request);
  }

  fun PackFrames(request: tSendRequest) {
    var current: seq[tCarrotFrame];
    var currentBytes: int;
    var i: int;
    var entryBytes: int;

    current = default(seq[tCarrotFrame]);
    currentBytes = 8;
    i = 0;
    while (i < sizeof(request.frames)) {
      entryBytes = 2 + CarrotFrameWireSize(request.frames[i]);
      if (!batchEnabled) {
        EmitOne(request.frames[i], request);
      } else if (currentBytes + entryBytes <= mtu) {
        current += (sizeof(current), request.frames[i]);
        currentBytes = currentBytes + entryBytes;
      } else {
        if (sizeof(current) > 0) {
          EmitBatch(current, request);
        }
        current = default(seq[tCarrotFrame]);
        currentBytes = 8;
        assert entryBytes <= mtu - 8, "A single Carrot frame exceeds the UDP MTU";
        current += (sizeof(current), request.frames[i]);
        currentBytes = currentBytes + entryBytes;
      }
      i = i + 1;
    }
    if (batchEnabled && sizeof(current) > 0) {
      EmitBatch(current, request);
    }
  }

  fun EmitOne(frame: tCarrotFrame, request: tSendRequest) {
    var datagram: tCarrotDatagram;
    datagram = (frames = CarrotSingleton(frame), batched = false, mtu = mtu);
    EmitDatagram(datagram, request);
  }

  fun EmitBatch(frames: seq[tCarrotFrame], request: tSendRequest) {
    var datagram: tCarrotDatagram;
    datagram = (frames = frames, batched = true, mtu = mtu);
    EmitDatagram(datagram, request);
  }

  fun SendAckDatagram(frame: tCarrotFrame) {
    var datagram: tCarrotDatagram;
    var request: tSendRequest;
    if (!(frame.origin in nodes)) {
      return;
    }
    datagram = (frames = CarrotSingleton(frame), batched = batchEnabled, mtu = mtu);
    request = (
      frames = CarrotSingleton(frame),
      destination = nodes[frame.origin],
      broadcast = false,
      sender = frame.receiver
    );
    EmitDatagram(datagram, request);
    // Notify only after the feedback datagram has been enqueued on the wire,
    // so a watcher's follow-up events are ordered behind it in the target
    // node's FIFO queue.
    if (ackWatching && frame.origin == ackWatchOrigin) {
      ackWatching = false;
      ackSeenOrigin = -1;
      send ackObserver, eAckRouted;
    } else if (frame.origin >= 0) {
      ackSeenOrigin = frame.origin;
    }
  }

  fun EmitDatagram(datagram: tCarrotDatagram, request: tSendRequest) {
    var identifiers: seq[int];
    var i: int;
    var id: int;
    var bytes: seq[int];
    assert CarrotDatagramWireSize(datagram) <= datagram.mtu, "UDP MTU exceeded";
    bytes = CarrotEncodeDatagram(datagram);
    assert sizeof(bytes) == CarrotDatagramWireSize(datagram), "Encoded datagram size mismatch";
    announce eDatagramSent, datagram;

    if (dropEnabled) {
      if ($) {
        return;
      }
    }

    if (!request.broadcast) {
      send request.destination, eWireDatagram, (bytes = bytes, batched = datagram.batched, mtu = datagram.mtu);
      return;
    }

    identifiers = keys(nodes);
    i = 0;
    while (i < sizeof(identifiers)) {
      id = identifiers[i];
      if (id != request.sender) {
        send nodes[id], eWireDatagram, (bytes = bytes, batched = datagram.batched, mtu = datagram.mtu);
      }
      i = i + 1;
    }
  }
}
