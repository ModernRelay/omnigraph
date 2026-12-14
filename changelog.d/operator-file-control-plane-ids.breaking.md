- An operator file's `cluster_id` and `cluster_incarnation`, like `organization_id`, hold 1–128 ASCII letters, digits, `_` or `-`; a longer one now refuses, in any entry. Replace it with the control plane's own ID, never a truncated one, or remove the entry, then run `omnigraph config validate`. See [Compatibility][operator-file-ids].

[operator-file-ids]: ../docs/user/cli/targets.md#compatibility
