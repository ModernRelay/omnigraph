- Managed cluster waits retry temporary status-read failures. Managed loads
  retry an upload when the server confirms it timed out before admission
  and asks the client to retry.
