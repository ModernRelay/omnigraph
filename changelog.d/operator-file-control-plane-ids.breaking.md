- An operator file's `cluster_id` and `cluster_incarnation`, like `organization_id`, hold 1–128 ASCII letters, digits, `_` or `-`, the control plane's own limit; a longer one, which the control plane never issues, now refuses. Every rule of the file is the reader's, so the CLI and Studio accept the same files. See [Compatibility][operator-file-ids].

[operator-file-ids]: ../docs/user/cli/targets.md#compatibility
