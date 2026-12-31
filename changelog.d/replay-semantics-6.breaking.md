- Replay envelopes of saved query plans now carry `semantics_version` 6, because grouping, `distinct`, `min` and `max` now tell `-0.0` from `0.0`. An envelope saved with an earlier binary is refused as a conflict, whatever its query: run the query again to replace it. Earlier binaries reject version 6 envelopes. See [saved plans][replay-semantics-6-plans].

[replay-semantics-6-plans]: ../docs/user/queries/explain.md#profile
