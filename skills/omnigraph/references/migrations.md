# Upgrading to the Current Release

The rest of this skill describes the current CLI and HTTP contract. This page
covers moving a 0.13 deployment to it and the offline conversion this binary
performs. A graph in any other storage format is rebuilt by export and load
with the binary that wrote it; the
[upgrade guide](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/upgrade.md) owns that procedure.

Upgrade server, CLI and SDKs together to `Omnigraph-Http-Api: 0.15`.
Clients on contract `0.14` are refused. Always include a mode for loads
and checks. For the old `merge` behavior use `replace`, which clears
omitted nullable properties. For partial records use `upsert`. Audit stored
mutations and agent instructions. A keyed `insert` now fails on conflict.
Refresh MCP tool schemas after deployment.

`omnigraph version` and `omnigraph-server --version` print the GQ language
version, `gq-language 3.0`
(`gq_language: "3.0"` in `--json` and in `/healthz`); a binary that reports
none is a release before 0.19.0, which speaks the older query syntax under
the same version and contract numbers.

## Storage formats this binary serves

Check `omnigraph version` and the command's `--help` before using these
instructions. This skill tracks the current CLI/server contract, including
`Omnigraph-Http-Api: 0.15`; older HTTP contracts are unsupported, and a
request across contracts is refused with `api_contract_mismatch` before any
effect. The engine
reports `internal-schema 20 (serves v14 to v20)`: the storage format of a
graph it creates, then the range it serves. A v14 or v15 branch is served as
it is and stamped v16 by its first publication; no publication stamps a
branch v17, v18 or v19. Offline storage upgrade targets v19. A fresh graph starts at v20, with durable cleanup releases. New graphs use `__id`/`__src`/`__dst` system columns; a graph
that already spells them `id`/`src`/`dst` keeps its physical columns. A
standalone v8, v9 or v13 graph is converted in place by the offline
`omnigraph upgrade`; any other format is rebuilt by export and load. See
[converting a graph](migrations.md#convert-a-v8-v9-or-v13-graph).
Read [migration guidance](migrations.md) before replacing a
deployed binary.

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

Fresh graphs use storage format 20. Cleanup records which historical roots it releases before it starts deleting files. An existing root stays at its format. To use releases with existing data, export it and load it into a fresh graph.

## Upgrade 0.13 graphs to 0.14

A graph written by released 0.13 (format 14) needs no export, rebuild or
offline upgrade: 0.14 serves formats 14 to 16, and the first ordinary
publication on a branch stamps it 16, in a cluster too. Opening the graph or
a no-op does not. Until then `as commit`, `commit publish` and `commit drop`
refuse a branch at 14, and `as unattached branch` refuses one at 14 or 15. To
stamp a standalone graph first, stop every process using it, back up the
whole root and run `omnigraph upgrade --target ./graph.omni --check --json`,
then without `--check`: the stamp-only route (`stamp-v14-to-v16` in 0.14,
`stamp-v14-to-v19` in the current binary, which stamps 19) writes one
metadata-only commit per live branch, main first, with `main`'s commit
recording every branch in the catalog and preserving its native ref; a
run that stops is finished by running it again. `upgrade` refuses cluster graphs; publish ordinarily on the
branch instead. A binary refuses a graph stamped above the formats it
serves, so upgrade every binary first.
See the [0.13 to 0.14 checklist](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/upgrade-0.14.md).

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
`config recover-operations --source DIR --profile NAME` preserves matching
folder lifecycle evidence; keep the old operator home and reconcile unresolved
operations under the original identity and key. See the primary
[operator reference](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md#upgrade-from-the-old-format).

## Convert a v8, v9 or v13 graph

The current binary serves storage formats 14 to 20 and refuses a v8 or v9
graph on open, naming `omnigraph upgrade`. Its `upgrade` converts a
standalone v8, v9 or v13 graph straight to 19 in place and keeps branches,
commit ids and commit history; no table row is rewritten. Each branch moves
from its ref file into `main`'s catalog: `main`'s commit records a row for
every branch and one for each retired ref (a deleted branch whose commits are
kept, or a 0.11.x schema-apply lock that a finished apply or the upgrade
retired), so `work.rows_written` can be larger than the branch count. The
native refs under `_refs/branches/` continue to address those trees. `--to-format`
accepts 19 for an in-place conversion. The same command is the only way a v14 to v18 graph
reaches 19: no publication stamps a branch 17, 18 or 19, and a graph the current
binary creates starts at 20. The upgrade is offline and cannot verify that itself: stop
every server, reader, writer and maintenance process, take and verify a
backup of the whole graph root (rollback is restoring that backup), then
with the current binary:

If a retired tree has an archive and no native ref, the offline upgrade reports
`unsupported_source`. Use the originating binary to clean the stopped graph
and retry, or export if the tree is still retained.

```bash
omnigraph upgrade --target ./graph.omni --check --json
omnigraph upgrade --target ./graph.omni --json
omnigraph commit list --target ./graph.omni --json
```

`--check` writes nothing. A run without `--check` marks the graph as pending,
which every normal open refuses, and a run that stops is resumed by the same
command with the same executable. Never delete the marker or anything under
`__history/`. The result is stamped 19, which binaries serving only up to 18
refuse: upgrade every binary first. The refusal message on open still shows
positional `<graph>` examples; pass the graph with `--target`. A v8 or v9
source brings these with it:

- Its schema is read from `_schema.pg`, `_schema.ir.json` and
  `__schema_state.json` at the graph root, which must be present, consistent
  and match the tables' columns. The upgrade leaves them in place; formats 14
  to 19 never read them, and they go stale at the next schema apply. Every
  pre-upgrade commit is recorded under the one schema live at the upgrade,
  since that format kept only the latest schema.
- A `.staging` schema object or a recovery file is refused until a
  read-write open with the binary that wrote the graph resolves it. A leftover
  `__schema_apply_lock__` branch is handled by the upgrade.
- Where an earlier `cleanup` ran on the source, a commit can outlive the
  table versions it names: it stays listed, a read at it is refused, and a
  `cleanup` whose policy retains it refuses its tables
  (`is absent from the listing`) and still exits 0.
  `cleanup --keep 1 --confirm` passes unless a branch base, merge base or tag
  is such a commit; deleting that branch or tag releases it.
- A v8 graph keeps its legacy `id`/`src`/`dst` system columns through the
  upgrade. `schema upgrade-system-columns --target ./graph.omni [--check] [--json]`
  then respells it to `__id`/`__src`/`__dst` in one graph commit without
  changing the storage format. It still needs only `main` and no property
  beginning with `_`, refuses a cluster-managed graph and has no reverse; a
  run interrupted before it publishes changes nothing and is rerun.
- A cluster-managed graph is not converted: export with the build that wrote
  it, then `init` and `load --mode overwrite` with the current binary.
- The conversion does not rebuild full-text indexes, and no search needs it:
  every `match_terms` and `bm25` is answered by the exact scan, which reads no
  index. `omnigraph index rebuild --kind full-text --target ./graph.omni
  --branch <branch>` keeps a branch's built indexes current.

The [upgrade guide](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/upgrade.md#storage-upgrade)
owns the findings table, the limits and the recovery actions. Upgrade the CLI,
server and HTTP integrations together: every protected request needs the
`Omnigraph-Http-Api: 0.14` header described at the top of this page.

## Roll back to an earlier binary

Once the current binary has built or rebuilt an index (`index build`,
`index rebuild`, `optimize`, a schema apply, or a write that declares a
column's first full-text index), rolling back in place is not supported. An
earlier binary refuses full-text search on such an index, because its
certificate records the field's analyzer profile (`english_v1` where none is
declared), and returns no rows. It reads the BITMAP, LABEL_LIST and NGRAM
indexes `@index` now builds, but rebuilds a lagging one as a BTREE or fails.
To roll back, restore the whole-root backup taken before the upgrade, or
rebuild the indexes with the earlier binary on each live branch: after the
current `index rebuild --kind full-text`, the earlier binary's own
`index rebuild --kind full-text` restores its full-text reads. `index build`
and `optimize` never recommend that rebuild, since no query reads a full-text
index. A schema apply that stored a one-way construct
([schema.md](schema.md#evolution-schema-planapply)) has no in-place rollback:
the earlier binary refuses the whole graph until the backup is restored. Do
not edit certificates or index metadata to make the earlier binary accept them.
