- Fresh graphs use storage format v20. Cleanup records its retention decision
  before deleting history and can resume after a restart. Forking or merging
  from a released snapshot returns HTTP 410 `snapshot_released`. Clients that
  checked the `not_retained` reason under `branch_start_refusal` should check
  the new code. A missing pin on a retained commit is reported as a storage
  integrity failure. Existing graphs keep their format. [Cleanup and recovery][cleanup-release]

[cleanup-release]: ../docs/user/operations/maintenance.md#cleanup
