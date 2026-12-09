- A direct write to a cluster root refused with `effects: none`, such as a policy denial, releases the cluster lock it took, so the next writer needs no `cluster force-unlock`. See [writer topology][refused-direct-write-topology].

[refused-direct-write-topology]: ../docs/user/deployment.md#writer-topology
