- [Require policy checks][policy-invariants] to block indirect reads or new graph and cluster grants during deployment. Rust callers constructing `PolicyConfig` must supply `invariants`, using `Vec::new()` for the existing advisory behavior.

[policy-invariants]: ../docs/user/operations/policy-changes.md#block-unwanted-changes
