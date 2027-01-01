# Commits, Change Feeds, and Baselines

Use exact positions rather than time-based polling when a consumer must process
graph changes durably.

## Read and write positions

Read query JSON includes the `graph_commit_id` pinned with the returned rows
when the read snapshot has an effective graph head; a fresh pre-commit graph can
omit it. A conditional mutation requires an ID returned by the read.
An effectful data `mutate --json` or `load --json` returns `commit` with the exact
commit published by that attempt; a no-op mutation returns `"commit": null`.

Protect a mutation derived from a read with `--if-commit <graph_commit_id>`.
Any intervening branch commit makes the mutation fail and write nothing (HTTP
`412`; CLI exit `4`, through a server or a direct `--target` open). Its
`precondition_failure` names the `branch` whose head was compared.
Re-read that branch and decide again rather than retrying the stale mutation.

## A branch created by its first write

`mutate` writes to a branch that exists; a missing branch is refused as not
found. Add `--from <base>` (HTTP and MCP: `from`) to let the mutation create
the branch first:

```bash
omnigraph mutate add_person --query queries.gq --target ./graph.omni \
  --params '{"name":"Ada"}' \
  --branch review --from main --if-commit <graph_commit_id> --json
```

- With `--if-commit`, a missing branch is created only while the head of
  `--from` is that commit, and it starts there. A base that moved refuses the
  write (exit `4`, `precondition_failure.branch` is the base) and creates
  nothing: read the base again.
- A branch that exists is written as it is; `--if-commit` then compares the
  branch's own head. So one request shape serves every write: the first names
  the commit read on the base, each later one names the commit the write
  before it returned.
- If another writer creates the branch first, the mutation can use it
  subject to the same head checks. The answer carries `base_branch` and
  `branch_created`.
- When `mutate --from` or `load --from` creates a branch, the command can
  write only to that branch. A replacement at the same commit still counts
  as a different branch. A typed refusal after creation gives CLI exit `2`
  and `effects: partial` even if the branch is gone. An uncertain outcome
  gives `effects: unknown`. Inspect the target before retrying.
- Without `--if-commit`, a retry can repeat a mutation. Name the head on
  every mutation that names a base.
- Under a policy, a mutation naming a base needs `branch_create` from the
  base to the branch, whether or not the branch exists.
- `--from` is refused on a statement, on a read query, on a mutation declared
  `as commit` or `as unattached branch`, on a stored read, and when it names
  its own branch. Beside `--branch main` it is ignored.

## Branch statements

Canonical `POST /mutate` also accepts a single GQ `branch create`, `branch
delete`, or `branch merge` statement without `name`, `params`, or a request
`branch`. Its `outcome.kind` is `created`, `deleted`, or `merged`; a merged
outcome carries `merge` (`already_up_to_date`, `fast_forward`, or `merged`).
Affected entity counts are zero because these are branch controls.

Creation and deletion return `commit: null` despite changing branch state; a
created outcome's `from_commit_id` names the commit the new branch starts at. A
`fast_forward` or `merged` result returns `commit`, the exact commit that merge
published, even when another writer has since advanced the target; an
`already_up_to_date` merge publishes nothing and returns `commit: null`.
`branch list`
goes to canonical `POST /query` and returns sorted `name` rows; branch statements
are refused on the conditional-write route.

## Inspect one commit

```bash
omnigraph commit changes <commit-id> --target ./graph.omni --json
```

The commit is compared with its first parent. Inserts contain `after`, updates
contain `before` and `after`, and deletes contain `before`; edge images also
carry endpoints. Filter with repeatable `--kind`, `--type`, and `--op`.

Images retain null-valued property keys: `null` means a null cell, while absence
means that property was outside the commit's schema. Dates and floats use
current JSON spelling. A changed user schema causes a schema-boundary
diff refusal.

Large results use `next_page_token`. The CLI normally follows every page;
`--page-token` fetches exactly one. A page token continues one commit result and
is not a feed cursor. Parentless commits and unsupported schema-boundary diffs return `409`;
capture a baseline instead of treating them as empty changes.

For `commit changes`, `diff`, `branch diff` and `changes poll`, one
update can carry both full Blob images. Allow temporary disk for
the encoded bytes. The CLI checks a complete page before printing
that page. Earlier pages may have printed if a later page fails.
Keep only a position saved with its effects. Use `--max-spool-bytes N`
for the local temporary file. It defaults to 89,478,488 bytes per page.
Zero prevents payload writes to disk. The CLI opens the file only for
encoded bytes that fit the budget. On managed targets the CLI allows
300 seconds per page request including download and limits the rest of the
page to 8 MiB. When comparing branches with large images, use the
`branch diff` command. The GQ `branch diff` statement keeps the default
30 seconds and 8 MiB for the whole response.
Lowering `--limit` cannot split one change.
A first-page `--json` refusal returns an error document on
stdout. Check the exit status before using any position. A scratch
refusal reports `resource_limit` and needs a changed allowance.
For a busy response stream (`429 too_many_requests`), honor
`Retry-After` and retry from the same position.

## Compare two points or review a branch

```bash
omnigraph diff --from <commit-id> --to main --target ./graph.omni --json
omnigraph branch diff feature --into main --target ./graph.omni --json
omnigraph branch merge-base feature --into main --target ./graph.omni --json
```

`diff` reports the net change from `from` to `to` (each a branch head or a
commit id) in the `commit changes` shape, with `from_commit_id`/`to_commit_id`
and no `cause`; an update later reverted, or a delete followed by an equal
reinsert, produces nothing. Comparing two branch heads also shows what the
target changed since they diverged, reversed, so review a branch with
`branch diff`: what `feature` changed since its merge base with `--into`
(default `main`), naming `base_commit_id`. `merge-base` prints that commit.
Both diffs take `--limit`/`--page-token`. A schema change between the sides is
`409` `schema_boundary`, a side with reclaimed history `410`
`change_feed_gap`. HTTP: `GET /graphs/{graph_id}/diff?from=&to=`,
`GET /graphs/{graph_id}/branches/diff?source=&target=` and
`/branches/merge-base?source=&target=`. To see whether a merge would succeed,
use `branch merge --dry-run`.

## Follow a branch

```bash
omnigraph changes poll --start now --target ./graph.omni --json
omnigraph changes poll --start beginning --target ./graph.omni --json
omnigraph changes poll --start after:<commit-id> --target ./graph.omni --json
omnigraph changes poll --cursor <cursor> --target ./graph.omni --json
```

Each poll captures a fixed branch head and walks complete commits in first-parent
order. `now` is the default. A durable cursor appears only on the terminal page;
an intermediate page has only `next_page_token`. `caught_up` says whether the
terminal page reached the captured head.

Delivery is at least once. Apply each block idempotently by `graph_commit_id`,
then atomically persist the terminal cursor with the applied blocks. Cursors are
opaque and bound to graph, branch lifetime, and filter scope; the server stores
no consumer position. Reusing a cursor with a different scope, or passing a
page token as a cursor, returns `400`.

A feed that reaches a user-schema change returns the blocks completed before it
with `caught_up: false`; the next poll returns `409 change_diff_refusal`
(`reason: schema_boundary`). Capture a new baseline, as for a retention gap.

HTTP polls and the MCP `changes_poll` tool require `read` on the requested
branch and each commit's authoring branch. A fork can inherit commits from
a branch the caller cannot read. If the first commit is denied, the poll
fails with `403`. Otherwise the server returns the blocks completed before
the denial with a cursor and `caught_up: false`. The next poll from that
cursor fails with `403` while access remains denied.

For a replica, regain access and resume from the cursor or install a new
baseline for the same branch and filters. If you lack `export`, ask an
authorized operator for the snapshot and matching `resume_cursor`. To
follow only changes since the fork, use `after:<commit-id>` with the
creation receipt's `from_commit_id`.

## Recover from retention gaps

Cleanup can reclaim history needed by a cursor. A `410 change_feed_gap` cannot
be repaired by retrying the same cursor. Capture and install a new baseline:

```bash
omnigraph changes baseline --out snapshot.jsonl --target ./graph.omni --json
```

The HTTP equivalent streams snapshot entity records followed by one terminal
record containing `snapshot_commit_id` and `resume_cursor`. An interrupted
stream has no usable cursor. Install the complete snapshot durably before
saving that cursor; resumed delivery begins after the captured snapshot.
Kind/type filters scope the snapshot; an operation filter applies only to the
resumed feed.

HTTP uses `GET /graphs/{id}/changes` for polling and
`POST /graphs/{id}/changes/baseline` for the snapshot handshake. Snapshot entity
records use the export envelope with top-level `id`, separate from user `data`.

On POSIX, CLI `--out` syncs and atomically replaces the snapshot file before it
prints the handshake to JSON stdout. Baselines require Cedar `export`.
Commit changes require `read` on the branch that wrote the commit.

Canonical contracts: [change feeds](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/branching/changes.md)
and [conditional mutations](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/mutations/conditional.md).
