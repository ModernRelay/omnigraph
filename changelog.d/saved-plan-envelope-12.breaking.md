- In Rust, regenerate [saved plans and replay envelopes][saved-plan-envelope-12-plans]
  with the new binary, even for queries unaffected by integer averages or signed zeros.
  Bound plans require `bound_plan_version` 12, and replay envelopes require
  `replay_version` 2, `rules_version` 2 and `semantics_version` 8.

[saved-plan-envelope-12-plans]: ../docs/user/queries/explain.md#profile
