- [Require policy checks][policy-invariants] to block indirect reads or new graph and cluster grants during deployment. Rust callers must supply `PolicyConfig::invariants` (empty for advisory checks), handle `InsertError::UnmanagedPolicyInvariants` in exhaustive matches and install graph grants before freezing them after serving bootstrap.

[policy-invariants]: ../docs/user/operations/policy-changes.md#block-unwanted-changes
