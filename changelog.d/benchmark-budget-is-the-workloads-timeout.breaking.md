- Benchmark budgets: a scenario's budget is its workload's `timeout_ms` alone.
  A `benchmarks.yaml` or custom config with `deadline_seconds` (in `defaults:`
  or on a scenario) is refused by the loader as an unknown field; drop the key
  and set `timeout_ms` in the workload's `--- runner` section (at most 600000).
  `suite run --deadline-seconds` is gone, and point identities carry the
  workload's budget. See [the budget][benchmark-budget].

[benchmark-budget]: ../benchmarks/README.md#the-budget
