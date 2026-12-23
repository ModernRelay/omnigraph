- Replay envelopes of saved query plans now use version 2: a hop's row estimate in them counts both ends of an undirected hop's edges and scales its cap with the input's rows per source. Run the query again to replace an envelope saved with an earlier binary; older binaries reject version 2 envelopes. See [saved plans][replay-envelope-2-plans].

[replay-envelope-2-plans]: ../docs/user/queries/explain.md#profile
