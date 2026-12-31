# Upgrading to the Current Release

Check `omnigraph version --json` and `omnigraph-server --version` before
switching binaries. Use the source binary to inspect the graph's
`internal_schema_version` with `snapshot --json`.

Upgrade server, CLI and SDKs together to `Omnigraph-Http-Api: 1`.
Clients on contracts `0.14` and `0.15` are refused. Always include a mode for loads
and checks. For the old `merge` behavior use `replace`, which clears
omitted nullable properties. For partial records use `upsert`. Audit stored
mutations and agent instructions. A keyed `insert` now fails on conflict.
Refresh MCP tool schemas after deployment.

## Storage formats this binary serves

The CLI reports `internal-schema 20 (serves v20 to v20)`. This build requires
graph storage v20 and schema IR v5 with `system-columns`. Cluster inspection,
deployment and serving require ledger v5. Other records, including outstanding
deployment authorizations, must also be current.

Only graphs created fresh at v20 can open. Omnigraph 0.18.1’s
`omnigraph upgrade` converted older graphs to v19. Even a successful
conversion requires an export and rebuild with separate roots for each
branch. Original commit history and shared branch ancestry stay behind.

On a format refusal, leave the source root intact. Use the release hint in
the error to locate the build that last wrote the graph. This binary has
no in-place conversion, including offline conversion.

1. Reconcile uncertain writes and deployments with the originating build.
   Stop all writers and verify a backup of the entire root.
2. Use that build to export the schema and each branch you need. Review
   constraints for `@src` and `@dst`. Check that JSONL identities are at the
   top level. Preserve any declared user property `data.id`.
3. For a standalone graph, use `init` at a fresh root, then `load --mode
   overwrite`. For a cluster, bootstrap a separate root and load through its
   server. Each imported branch starts independent history.
4. Check counts, representative queries, permissions and Blob access. Check
   `index status` on each live branch. Use [explicit full-text rebuild](commands.md#index-rebuild--explicit-analyzer-upgrade)
   when an analyzer is incompatible. Verify before directing clients to the
   new deployment.

Follow the [rebuild and cutover guide](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/upgrade.md).
Never edit version fields or mix binaries against one root.

## Stored queries the new release refuses

A server type-checks every applied stored query when it starts. One refused
query quarantines its whole graph: requests answer `503` and `GET /graphs`
reports `blocked`, while healthy graphs serve. With `--require-all-graphs`, or
with no healthy graph, the server exits and keeps the cluster lock. Check
before switching the server:

1. Run the new CLI's `omnigraph queries validate --target <cluster-root>`. It
   reads the applied queries and schemas, not source files, and needs the
   storage root, not a server target. It only reads: it takes no lock and
   writes nothing, so it can run on a root the earlier server serves. It
   exits 1 and names each refused query with its code; `--json` carries the
   diagnostic.
2. Correct the bundle. Check it with the new CLI's `cluster validate --config`.
3. Deploy the correction with a release that accepts it. Where the earlier
   release accepts it, deploy through the running server with that release's
   CLI: a required `@embed` vector assigned from a parameter (`T12`) is such a
   correction. Otherwise stop the earlier server and apply to the cluster root
   with the new CLI: a `node:` or `edge:` prefix (`T62`) is such a correction.
4. Validate again. Start the new server when no query is refused.

A new server that already runs with a graph blocked takes the corrected
bundle through `cluster apply` and needs no restart. After a failed start,
transfer the held lock by the documented ownership procedure before any apply
or start. See the
[upgrade guide](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/upgrade.md#stored-queries-a-new-release-refuses).

## Earlier changes in the 0.14 HTTP API

Regenerate SDKs from the current OpenAPI document: graph operation IDs lose
`cluster_`, path arguments become `branch_name`, `query_name` and
`deployment_id`, response types use `Output`, and string enum types omit that
suffix. Blob selectors and change results share `EntityKind`; URLs and enum
values are unchanged.

Read `actor_id` instead of `actor` from HTTP and MCP access results.
`omnigraph access --json` carries `protocol: 2` for this shape; update scripts
that expect protocol 1. For HTTP commit lists, use `listing=unpublished` or
`listing=unattached`; omit `listing` or use `listing=history` for history.
Both retired boolean keys are refused even when false or combined with
`listing`. Non-history listings still refuse `limit` and `page_token`.

After the server upgrade, reconnect MCP clients and refresh cached tool schemas
through `tools/list`. Clients with fixed response types must update them to
`actor_id` before reconnecting. The HTTP header does not fence `/mcp`, so old
MCP clients are not automatically refused; protocol negotiation is unchanged.
See the [migration note](https://github.com/ModernRelay/omnigraph/blob/main/changelog.d/http-contract-014.breaking.md)
and [MCP guide](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/mcp.md#upgrade-tool-schemas).

## Operator configuration rewrite

The operator file is `version: 1`, and the CLI refuses the 0.13 format with
no importer. Replace account targets and connections with profiles, flatten every
`auth` to one provider object, and split managed identities into separate profiles.
Change managed target `connection` to `profile` and `defaults.connection` to
`defaults.profile`; remove `default_auth` and `--auth`. Standalone identities
use separate targets; reinstall their stored tokens with `credentials set
--target NAME --stdin` rather than guessing an old named identity. Use `--profile`
instead of `--connection` and `login --create-profile NAME` for explicit setup.
Bare login uses the existing default profile.

Preserve the original operator home and journals. This CLI requires binding
version 2 and refuses adjacent `.bindings.json` files. It does not import old
lifecycle records. Resolve pending work with the CLI that recorded it under
the original identity and key before setting up a fresh operator home.
See the [operator reference](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md#upgrade-from-the-old-format).
