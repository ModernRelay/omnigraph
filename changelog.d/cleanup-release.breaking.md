- Fresh v20 graphs record cleanup releases before deleting history. A fork or
  merge that needs a released commit returns HTTP 410 `snapshot_released`.
  Clients that checked `branch_start_refusal` for `not_retained` should use
  the new code. Existing roots keep their format.
  [Cleanup and recovery][cleanup-release]

[cleanup-release]: ../docs/user/operations/maintenance.md#cleanup
