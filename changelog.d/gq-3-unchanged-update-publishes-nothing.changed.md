- An `update` that sets values the selected entities already hold, a Blob aside, stages nothing, so a
  write of only such updates publishes no commit; it still reports what it selected.
