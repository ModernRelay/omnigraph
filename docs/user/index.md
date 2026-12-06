# Omnigraph user guide

Use Omnigraph locally to query and change a graph, or connect to a cluster
to work on a graph with other people.

## Get started

- [Install the CLI](install.md).
- [Build your first graph](quickstart.md). Load data, query it, and merge a change from a branch.
- [Learn how graphs, schemas and commits fit together](concepts/index.md).

## Model and data

- [Define a schema](schema/index.md) and [store blobs](blobs.md).
- [Load or mutate data](mutations/index.md), [check a batch](mutations/load-check-and-report.md), or [apply a conditional change](mutations/conditional.md).
- [Write a query](queries/index.md), [traverse edges](queries/traversal.md), or [search](search/index.md) with text and [embeddings](search/embeddings.md).
- [Read a query plan](queries/explain.md), [inspect its cost decisions](queries/cost-decisions.md), or [explain a load](queries/explain-load.md).
- Look up [session settings](queries/settings.md), [diagnostic codes](queries/diagnostics.md), or [operators in the engine catalogue](queries/catalogue.md).
- [Choose a storage backend](concepts/storage.md).

## History and collaboration

- [Branches, commits, and snapshots](branching/index.md)
- [Commit changes, diffs, branch review, change feeds, and baselines](branching/changes.md)
- [Merging and conflicts](branching/merge.md)

## CLI and HTTP

- [CLI guide](cli/index.md)
- [CLI reference](cli/reference.md)
- [Operator profiles, targets and credentials](cli/targets.md)
- [Open Studio on a server target](cli/studio.md)
- [Managed data credentials and queries](cli/managed-data.md)
- [Sign in to a managed profile](cli/login.md)
- [Managed creation, configuration and deletion](cli/managed-lifecycle.md)
- [Managed organization members and invitations](cli/managed-team.md)
- [Managed M2M applications for unattended workloads](cli/managed-m2m-applications.md)
- [HTTP server](operations/server.md)
- [MCP](operations/mcp.md)
- [Connect Claude to Omnigraph Cloud](operations/claude.md)
- [Troubleshooting](operations/troubleshooting.md)

## Operate a deployment

- [Deploy a server](deployment.md), [operate a cluster](clusters/index.md), or look up [`cluster.yaml` settings](clusters/config.md).
- [Run on one machine](operations/one-machine.md), [use S3 for cluster storage](operations/s3-cluster-roots.md), or [serve a shallow clone](operations/shallow-clone-server.md).
- [Grant access to graphs and branches](operations/policy.md).
- [Check index status](operations/index-status.md), [run maintenance](operations/maintenance.md), or [track an optimize operation](operations/recorded-operations.md).
- [Inspect logs and traces](operations/observability.md), [recover from a storage failure](operations/storage-failures.md), or [interpret foreign versions in cleanup output](operations/cleanup-foreign-versions.md).
- [Upgrade a graph or cluster](operations/upgrade.md). For the older CLI and configuration changes, see [the 0.13 to 0.14 checklist](operations/upgrade-0.14.md).

## Releases and internals

For safer server replacement, crash recovery and the steps to move a cluster,
see the [0.18.0 highlights and upgrade steps](../releases/v0.18.0-overview.md).
The [November 20–December 4 changelog](../releases/2026-11-20-to-2026-12-04.md)
covers all four stable releases in that period. Browse the [release notes](../releases/)
for other versions.
Contributors should start with the [developer guide](../dev/index.md). Design
decisions and proposals live in [RFCs](../rfcs/).
