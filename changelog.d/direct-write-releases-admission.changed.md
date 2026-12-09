- A direct write or maintenance run on a local or S3 cluster root releases the cluster lock once it ends and its storage settles, so the next writer needs no `cluster force-unlock`. See [writer topology][direct-write-topology].

[direct-write-topology]: ../docs/user/deployment.md#writer-topology
