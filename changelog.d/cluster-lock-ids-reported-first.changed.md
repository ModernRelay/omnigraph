- Every cluster lock owner reports the lock's ID before requesting it. Recover a lock only by that ID; `cluster status` only confirms it. See [writer topology][cluster-lock-ids-topology].

[cluster-lock-ids-topology]: ../docs/user/deployment.md#writer-topology
