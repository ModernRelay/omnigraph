- Managed cluster waits retry temporary status-read failures until the specified
  timeout. A failed session check now identifies the sign-in step. Managed
  loads retry the same bytes when the server confirms an upload timed out
  before admission and explicitly asks for a retry.
