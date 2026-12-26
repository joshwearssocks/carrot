// Abstract buffer ownership model. It does not model physical memory, caches, or DMA hardware.
event eAllocateBuffer: (handle: int, owner: machine);
event eBufferAllocated: int;
event eBufferSendComplete: int;
event eDownstreamStarted: int;
event eDmaComplete: int;
event eBufferRelease: int;
event eBufferReleased: int;

machine BufferPool {
  var states: map[int, int];
  var owners: map[int, machine];

  start state Init {
    on eAllocateBuffer do (request: (handle: int, owner: machine)) {
      assert !(request.handle in states), "Duplicate buffer handle";
      states[request.handle] = 0;
      owners[request.handle] = request.owner;
      announce eBufferAllocated, request.handle;
    }

    on eBufferSendComplete do (handle: int) {
      assert handle in states, "Unknown buffer handle";
      assert states[handle] == 0, "Invalid send-completion state";
      states[handle] = 1;
    }

    on eDownstreamStarted do (handle: int) {
      assert handle in states, "Unknown buffer handle";
      assert states[handle] == 1, "Downstream start before send completion";
      states[handle] = 2;
    }

    on eDmaComplete do (handle: int) {
      assert handle in states, "Unknown buffer handle";
      assert states[handle] == 1 || states[handle] == 2, "Invalid DMA-completion state";
      states[handle] = 3;
    }

    on eBufferRelease do (handle: int) {
      assert handle in states, "Unknown buffer handle";
      assert states[handle] == 3, "Buffer released before completion";
      states -= (handle);
      owners -= (handle);
      announce eBufferReleased, handle;
    }
  }
}

machine BufferTest {
  start state Init {
    entry {
      var pool: BufferPool;
      pool = new BufferPool();
      send pool, eAllocateBuffer, (handle = 1, owner = this);
      send pool, eBufferSendComplete, 1;
      send pool, eDownstreamStarted, 1;
      send pool, eDmaComplete, 1;
      send pool, eBufferRelease, 1;
      goto Done;
    }
  }
  state Done {
  }
}

spec BufferSafety observes eBufferAllocated, eBufferReleased {
  var allocated: set[int];
  start state Init {
    on eBufferAllocated do (handle: int) {
      assert !(handle in allocated), "Duplicate allocated handle";
      allocated += (handle);
    }
    on eBufferReleased do (handle: int) {
      assert handle in allocated, "Release of unallocated handle";
      allocated -= (handle);
    }
  }
}
