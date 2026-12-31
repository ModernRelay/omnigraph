- Replay envelopes of saved query plans now carry rules version 5: a traversal end read only for its identity has no scan. Run the query again to replace an envelope saved with an earlier binary; older binaries reject version 5 envelopes. See [saved plans][plan-rules-5-plans].

[plan-rules-5-plans]: ../docs/user/queries/explain.md#profile
