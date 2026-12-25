# Move or restore a cluster

A cluster root that is copied whole, while nothing writes to it, opens at its
new location with every graph, branch, tag and retained snapshot. The same holds
for the root of a graph that belongs to no cluster. Use these steps to move a
root and to restore a backup at another location.

The new server reads and writes only the new root. It never uses the old one. A
missing file is an error at the new root and is not read from the old one.

Supported moves are local to local, S3 to S3 and Azure to Azure, under any path,
prefix, bucket or container. These are not supported:

- a copy taken while something writes to the root;
- a part of a root, or one graph of a cluster placed under another cluster;
- the root of a [shallow clone](shallow-clone-server.md) without its base;
- a destination that already holds other files.

## Steps

1. **Choose an empty destination.** It must not overlap a base in the applied
   `external_blobs` of any graph. With a base at `s3://b/files/`, a server at the
   root `s3://b/files/db/` does not serve that graph.
2. **Finish any outstanding deployment** at the original root. A copy with an
   outstanding deployment does not start: serving fails with
   `cluster_deployment_outstanding`, and reconciling it there with
   `deployment_root_mismatch`.
3. **Stop the server and every other writer.** On Azure only a server can list
   branches, so do step 4's branch listing first, with writes blocked. After a
   crash on Azure, settle the old root's lease with the
   [recovery procedure](../../../deploy/azure/README.md#recovering-a-stranded-infinite-lease)
   before you copy.
4. **Record what the root holds**, and keep the records outside it.
   - For each graph, the output of `omnigraph branch list --detailed --json`.
   - Every file or object under the root by relative path, including
     `__cluster/` and `graphs/`. The listing of the copy job is enough.
5. **Copy the whole root.** Check that every file in the record arrived and that
   the destination holds nothing else. A file missing from the copy does not
   always show in step 6.
6. **Compare the branches** at the destination with the record, as
   [below](#compare-the-branches). On Azure do this through the new server after
   step 9, before clients write.
7. **Issue new trust files** if the server uses `--data-token-trust` or
   `--oidc-identity-trust`. Their `canonical_root` must be the new root, or the
   server does not start. Do not reuse a `--bootstrap-handoff` receipt.
8. **Keep the original stopped.** Both copies are the same cluster, and nothing
   detects that both are running.
9. **Start the server** at the new root. The copy of a held lock is still held:

   | Backend | After a clean stop | After a crash |
   |---|---|---|
   | Local | Released | Release it with `cluster force-unlock` and its exact ID |
   | S3 | Released | The new server takes over when the lease runs out |
   | Azure | Release it with `cluster force-unlock` and its exact ID | The same |

   A lock kept by a direct command needs `cluster force-unlock` on every backend.
10. **Update `storage:`** in `cluster.yaml`, if it is set, before the next
    deployment. A deployment that names another root is refused.

## Compare the branches

Use an identity that can read every branch. Both listings must hold the same
graphs, and in each graph the same branches, including `main`. In each listing
every branch must be once in `branches` and once in `details`. If the policy
hides a branch, stop.

Each branch must be in the same state on both sides:

| State | `head` | `retirement_pending` |
|---|---|---|
| Ready | The same nonempty `head.graph_commit_id` | Absent or false |
| Unfinished create | Absent | Absent or false |
| Pending delete | Absent | True |

`main` must be ready. Any other combination is not a valid record.

An interrupted branch create or delete keeps its state through the move. Finish
or remove it at the new root with `omnigraph branch delete`.

A different head means that the copy holds another commit. Copy again into an
empty destination.
