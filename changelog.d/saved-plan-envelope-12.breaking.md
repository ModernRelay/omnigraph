- Saved query plans now use envelope version 12, which keeps each node's row estimate. Regenerate plans saved with earlier binaries; older binaries reject version 12 plans. See [saved plans][saved-plan-envelope-12-plans].

[saved-plan-envelope-12-plans]: ../docs/user/queries/explain.md#profile
