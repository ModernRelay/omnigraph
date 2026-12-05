# S3 cluster roots

Pass a cluster’s `s3://` root to `cluster status` to inspect it directly.
With the server stopped, use the same root for `cluster plan`, `cluster apply`,
`cluster force-unlock` or `cluster upgrade-ledger`. The
[maintenance commands](maintenance.md) take `--graph` to select a graph. For standalone
graph reads and loads, see [inline S3 graphs](#inline-s3-graphs).

```bash
omnigraph --target s3://bucket/company-brain cluster status --json
omnigraph optimize --target s3://bucket/company-brain --graph knowledge --claim --as act-operator
```

A direct write or maintenance command on a graph with an applied policy is
judged by it, so `--as` names an actor the policy grants the command
(`maintain` for `optimize`, `reclaim` for `cleanup`). A direct write on a claimed
`main` also needs `--claim` and the actor’s `branch_claim` permission.
[Direct writes](policy.md#actor-identity)

Every direct writer on a root takes the cluster's admission lock. A
maintenance command keeps it after it finishes. A `cluster apply` releases it
after convergence and settlement. If release is unconfirmed, follow
[direct apply recovery](../clusters/index.md#bootstrap-a-cluster).
A clean server shutdown releases the S3 lock once writes have settled. A
direct writer that finds a held lock refuses immediately. To hand off a
retained lock, follow the [writer handoff procedure](../deployment.md#writer-topology).
Keep other writers and unlock attempts excluded from the lock ID check until
the unlock finishes. A replacement server can take over a silent server lease
automatically. [Restart after a failure](storage-failures.md#restart-after-a-failure)

The destination is captured once from the environment: the region from
`AWS_REGION` or `AWS_DEFAULT_REGION` (required), the endpoint from
`AWS_ENDPOINT_URL_S3`, then `AWS_ENDPOINT_URL` or `AWS_ENDPOINT`, and the
addressing style from `AWS_S3_FORCE_PATH_STYLE` or
`AWS_VIRTUAL_HOSTED_STYLE_REQUEST`. With `AWS_PROFILE` set the endpoint must be
explicit. Unprefixed aliases such as `REGION` or `ENDPOINT`, conflicting
endpoint aliases and S3 Express refuse. Other environment settings supply
authentication only. The stderr target line reports the captured provider
before any I/O. `cleanup --confirm` against an S3 root also needs `--yes`, as
for any non-local target.

## Inline S3 graphs

To read a graph or load a batch directly, give the CLI the graph’s `s3://`
URI and credentials for its bucket. Inline Azure graph URIs are unsupported.
Supported commands are `init`, `schema
apply`, `load`, `query`, `export`, `snapshot`, `diff`, `schema show`, `branch
list`, `branch diff`, `branch merge-base`, `commit list`, `commit show`,
`commit changes`, `blob get` and `blob stat`.

```bash
omnigraph init s3://bucket/evidence --schema schema.pg
omnigraph load --target s3://bucket/evidence --mode merge --data evidence.jsonl
omnigraph snapshot --target s3://bucket/evidence
omnigraph snapshot --target s3://bucket/company-brain --graph knowledge
```

Without `--graph` the address is the graph itself. The reads and `load` also
take a cluster root with `--graph`, which selects the graph under it, as for
maintenance; `init` and `schema apply` take the graph's own address only. A
`load` on a graph inside a cluster root is a direct writer on that root: it
takes the cluster's admission lock and keeps it after the command, as
maintenance does. The destination is captured from the environment as
described above. A reader
takes no lock and writes nothing. `load --mode overwrite` against an S3 graph
needs `--yes`, as for any non-local target. Every other write on cloud storage
(`mutate`, `branch create`, `branch delete`, `branch merge`, `commit publish`,
`commit drop`, `blob put`, `blob clear`, `changes`) reaches it through a
server, whose lock and policy guard a served graph; for a graph a server
serves, write through that server.
