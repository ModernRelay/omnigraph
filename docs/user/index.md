# Omnigraph user guide

Omnigraph is a typed property-graph engine with atomic graph commits,
versioned branches, full-text and vector search, and local or object-storage
deployment.

## Get started

- [Install](install.md)
- [Quickstart](quickstart.md): schema → load → query → branch → merge
- [Core concepts](concepts/index.md)

## Model and data

- [Schema language](schema/index.md) and [schema migration codes](schema/migration-codes.md)
- [Query language](queries/index.md), [functions and operators](queries/functions.md), [session settings](queries/settings.md), [explain](queries/explain.md), [cost decisions](queries/cost-decisions.md), [explaining a load statement](queries/explain-load.md), [lint](queries/lint.md), and the [engine catalogue](queries/catalogue.md)
- [Traversal patterns and edge selections](queries/traversal.md)
- [Diagnostics](queries/diagnostics.md) and [upgrading queries](queries/upgrading-queries.md)
- [Mutations and loading](mutations/index.md), [conditional mutations](mutations/conditional.md), [node and edge types that share a name](mutations/shared-type-names.md) and [load check, skip and report](mutations/load-check-and-report.md)
- [Search](search/index.md), [fusion](search/fusion.md), [full-text analyzers](search/analyzers.md), [vector distances](search/distances.md) and [embeddings](search/embeddings.md)
- [Blob values](blobs.md)
- [Storage and durability](concepts/storage.md)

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
- [Identity trust files](operations/identity-trust-files.md): the file formats for signed data credentials and OIDC
- [MCP](operations/mcp.md)
- [Connect Claude to Omnigraph Cloud](operations/claude.md)
- [Troubleshooting](operations/troubleshooting.md)

## Operate a deployment

- [Operating a cluster](clusters/index.md)
- [`cluster.yaml` reference](clusters/config.md)
- [Deployment](deployment.md)
- [Storage failures and restart](operations/storage-failures.md)
- [Server logs and traces](operations/observability.md)
- [Authorization and actors](operations/policy.md)
- [Review permission changes](operations/policy-changes.md)
- [Delegate deployments](operations/deployment-permissions.md)
- [Maintenance](operations/maintenance.md)
- [Index status](operations/index-status.md)
- [Operate on one machine](operations/one-machine.md): memory, threads, scratch, indexes after a load, many graphs, local S3, bulk loads
- [Foreign versions](operations/cleanup-foreign-versions.md): Lance commits Omnigraph did not write, listed by `cleanup`
- [Recorded operations](operations/recorded-operations.md): optimize through the serving owner, looked up by id
- [S3 cluster roots](operations/s3-cluster-roots.md): deployment, recovery and maintenance with the server stopped
- [Move or restore a cluster](operations/move-a-root.md): a whole root at another path, bucket or container
- [Serve a graph shallow clone](operations/shallow-clone-server.md): a server on an empty root over another cluster root, with `--base`
- [Storage requirements, rebuild and cluster cutover](operations/upgrade.md)

## Releases and internals

- [Archived 0.13 to 0.14 checklist](operations/upgrade-0.14.md)

The [November 20–December 4 changelog](../releases/2026-11-20-to-2026-12-04.md)
covers all four stable releases in that period. Browse the [release notes](../releases/)
for other versions.
Contributors should start with the [developer guide](../dev/index.md).
