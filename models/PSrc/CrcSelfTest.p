event eRunCrcSelf;

machine CrcSelfTest {
  start state Init {
    entry {
      send this, eRunCrcSelf;
    }
    on eRunCrcSelf do {
      var payload: seq[int];
      var empty: seq[int];
      var retryFrame: tCarrotFrame;
      var i: int;
      payload = default(seq[int]);
      empty = default(seq[int]);
      i = 0;
      while (i < 9) {
        payload += (sizeof(payload), 49 + i);
        i = i + 1;
      }
      assert CarrotCrc(payload) == 10673, "CRC-16/CCITT-FALSE check vector failed";
      assert CarrotCrc(empty) == 65535, "Empty-payload CRC failed";
      assert CarrotXor(65535, 3855) == 61680, "16-bit XOR helper failed";
      assert CarrotNextSequence(65535) == 0, "Sequence wrap failed";
      assert CarrotSequenceDistance(65535, 0) == 1, "Modular sequence distance failed";
      retryFrame = CarrotDataFrame(1, 0, 0, false, false, 255, false, false, empty, 0);
      retryFrame = CarrotMakeRetry(retryFrame);
      assert retryFrame.retryOrdinal == 0, "Retry ordinal wrap failed";
      goto Done;
    }
  }
  state Done {
  }
}

test tcCrcSelf [main = CrcSelfTest]:
  { CrcSelfTest };
