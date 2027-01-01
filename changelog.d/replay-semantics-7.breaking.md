- Replay envelopes of saved query plans now carry `semantics_version` 7, because integer `avg` changed what a plan returns. An envelope saved by an earlier binary is refused whatever its query, with a request to resubmit: run each query again to replace its envelope. Older binaries refuse version 7 envelopes. See [saved plans][replay-semantics-7-plans].

[replay-semantics-7-plans]: ../docs/user/queries/explain.md#profile
