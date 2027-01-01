# Conditional mutations

Use `--if-commit` when a mutation should apply only to the graph state that
the caller read:

```bash
# The JSON response includes the commit pinned for these rows.
omnigraph query find_person --query queries.gq --target ./graph.omni --json

omnigraph mutate update_person --query queries.gq --target ./graph.omni \
  --params '{"name":"Ada"}' \
  --if-commit <graph_commit_id> --json
```

The condition compares the effective head of the target branch. Any
intervening commit invalidates it, including a commit that changed an unrelated
entity or type. On mismatch, the mutation writes nothing: the CLI exits with code 4,
against a server or an embedded graph such as this `--target` run, and JSON
output contains `precondition_failure` with `expected`,
optional `actual` commit ids and the `branch` whose head was compared. Re-read
that branch and decide again; do not blindly retry
the old mutation. The precondition is still checked when the mutation would
match no entities. A mutation that loses a race to another commit reports this
precondition failure, even when that commit would also make it break a
constraint such as an edge `@card` maximum.

Use the `graph_commit_id` returned with the original query rows. Fetching a
head id afterward creates a race between the read and the precondition. For the
HTTP header and dedicated conditional routes, see the
[HTTP server guide](../operations/server.md#conditional-mutations).

## Create the branch with the first write

A mutation writes to a branch that exists. To let it create the branch, name
the branch it starts from with `--from`:

```bash
omnigraph mutate add_person --query queries.gq --target ./graph.omni \
  --params '{"name":"Ada"}' \
  --branch review --from main --if-commit <graph_commit_id> --json
```

- **A branch that does not exist is created first.** With `--if-commit`, it is
  created only while the head of `--from` is that commit, and it starts there.
  The mutation then runs on the new branch under the same condition. If the
  base has moved since your read, the write is refused with
  `precondition_failure` naming the base as its `branch`, and nothing is
  created. Read the base again, or run `branch create --from-commit` and then
  the mutation.
- **A branch that exists is written as it is.** `--from` is not read, and
  `--if-commit` compares the branch's own head, as without `--from`.
  If another writer wins the race to create a missing branch, the mutation
  can use that branch. In this race, `--if-commit` checks the base first.
- **One request shape serves every write.** The first write names the commit
  read on the base. Each later write names the commit the write before it
  returned, or the commit it named when that write returned none.
- **Creation and writing are separate steps.** For both `mutate --from` and
  `load --from`, `base_branch` echoes `--from` and `branch_created` says
  whether this command created the branch. If someone deletes that new
  branch before the write publishes, the write fails even if a replacement
  has the same head. A mismatch with `--if-commit` fails first. Otherwise
  a replacement gives a `conflict` with `read_set_conflict` details. Check
  the current branch before retrying.
- **A failed write does not undo creation.** After creation the CLI exits 2
  on failure. A typed refusal reports `effects: partial` because the branch
  was created but no data was written. An uncertain outcome reports
  `effects: unknown`. A mutation can create a branch even if it matches no
  entities or fails its type check.
- **Without `--if-commit` the mutation accepts a new head.** A missing branch
  starts at the base's current head. A new request can create a deleted branch
  again or repeat a write. Name the head on every mutation that names a base.
- **Naming a base needs the grant to create.** Under a policy, the command
  needs `branch_create` from the base to the branch beside `change`, whether
  or not the branch exists. Without the grant, leave `--from` off: on a branch
  that exists, `--if-commit` alone is the same check.

Without `--from`, a missing branch is refused as not found, so a mistyped
branch name never becomes a branch. `--from` beside `--branch main` is
ignored, apart from its name: a base that is not a valid branch name is
refused, also beside a branch that exists. `--from` is refused, before any
effect, on a branch statement, a commit
statement, a `load csv` statement, a read query, a mutation declared
`as commit` or `as unattached branch`, a stored read, and when it names its
own branch other than `main`. Under `--claim`, a direct mutation that creates
its branch claims `main`, where the new branch is registered. These refusals,
a base that does not exist and a missing grant all come before the claim. A
refusal the create itself makes follows the claim, and the command exits 2:
a name that shares a path with a live branch, for example, or a base that
moved under `--if-commit`.

### Over HTTP and MCP

The four mutation routes take `from` in the body, and the MCP `mutate` tool
takes it as an argument. The rules are the ones above:

- Without `from`, a missing `branch` is a `404`. For a mutation that
  publishes to its branch, the message ends with "pass `from` to create it".
- On a conditional route, a missing branch is created only while the head of
  `from` is the header's commit. Otherwise the `412` names `from` as its
  `precondition_failure.branch`, and nothing is created.
- A mutation's answer carries `base_branch` and `branch_created`. A
  statement's answer carries neither.
- A typed refusal after creation reports `effects: partial` even if someone
  has since deleted the branch. An uncertain outcome reports `effects: unknown`.
- The server asks `change` and `branch_create` before it admits the request.
- `from` on a statement, on a read query, on a mutation declared `as commit`
  or `as unattached branch`, on a stored read, or equal to a `branch` other
  than `main` is a `400`.
