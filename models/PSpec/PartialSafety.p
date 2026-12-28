spec PartialSafety observes eSendResult {
  start state Init {
    entry {
      goto Waiting;
    }
  }
  hot state Waiting {
    on eSendResult do (result: tSendResult) {
      assert result.sentCount == 1, "Unexpected partial-flush sent count";
      assert sizeof(result.remaining) == 2, "Unexpected partial-flush remainder";
      goto Done;
    }
  }
  state Done {
    ignore eSendResult;
  }
}
