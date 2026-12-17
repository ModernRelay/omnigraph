# RFC: Exact merge receipts

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped.

## Problem

After a merge, the caller needs to know which commit it made. The answer was found
by reading the branch history again. If another writer committed in between, the
caller was given that writer's commit as its own. The engine already had the right
commit and threw it away.

## Decision

- A merge returns the commit that it published, carried from the engine to the
  caller. Nothing reads it back from the branch or from history.
- A fast-forward also publishes its own commit on the target, with the source's
  head as its merged parent. The receipt names that commit. It does not name the
  source's commit.
- A merge with nothing to do publishes nothing. Its receipt has an explicit null
  commit.
- The HTTP route, the `branch merge` statement and the CLI return the same fields,
  for a remote graph and for a local one.
- Deleting the source branch afterwards is a second step with its own permission.
  If it fails, the merge still succeeds, and the failure is reported beside the
  receipt with its error details. It is never a reason to merge again.
- A missing or contradictory receipt is a protocol error. A lost answer does not
  prove that the merge failed. The CLI sends a merge once.
- The CLI refuses an empty or padded branch name, as the engine and the server do.
  It does not trim names.

## Rejected

- **Read the head or the history after the merge.** It can return another writer's
  commit.
- **Return the source's commit for a fast-forward.** That is not the commit this
  merge made.
- **Fall back to history when the receipt is missing.** It brings back the same
  fault.
- **Trim spaces from branch names in the CLI.** This shipped first and was changed,
  because the engine and the server refuse such names.

## Left out

- An ID for a merge request, and a way to look up its result after a lost answer.
