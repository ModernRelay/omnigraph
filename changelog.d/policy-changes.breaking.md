- [Review permission changes and access to existing forks][policy-changes] with `cluster plan`. Compare saved plans to identify forks that remain readable after access to the source is revoked. Rust callers constructing `BranchDetail` or `GraphBranchDetail` must supply `lifetime_id` and `from_lifetime_id`, using `None` for unknown identities.

[policy-changes]: ../docs/user/operations/policy-changes.md
