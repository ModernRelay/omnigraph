# ADR 0063: Self-contained branch lineage

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-07, as RFC 0063
- **Outcome:** replaced by PR #863, a storage change that has no RFC of its own.
  The first step shipped in PR #682 and closed issue #639; PR #863 later removed
  it. The main step was never built.

## Context

Each branch kept its commit records in its own `__manifest`. A merge wrote one
record on the target. That record named the head of the source, but the source's
own records stayed behind.

Suppose two branches had both merged a third, and were then merged with each
other. The merge could not see that the third branch was shared history. It chose
an older common commit as its base and reported a conflict that did not exist.
Once the third branch was deleted, its records were gone, and nothing could
repair the base.

## Proposal

- **Step 1:** when a merge meets a commit it has no record for, it looks in the
  other live branches. If none has it, the merge keeps the older base and logs a
  warning.
- **Step 2:** a merge copies every record the target lacks from the source, in the
  same publication. Each branch then holds its whole ancestry.
- Every branch stores its head explicitly from the moment it is created. Until
  then the head could be computed as the record with the highest version, and a
  copied record can have a higher one.
- If the branch that wrote the base commit is deleted, the merge reads the base
  state from a fast forward of that commit. If there is none, it refuses with a
  typed error.

## Decision

### Why it was replaced

- Every publication rewrote the branch's whole `__manifest`, so a write cost more
  with each commit held there. Copied records would have added to that. A limit on
  how many records a merge copies was an open condition of the draft.
- PR #863 went the other way. A branch's `__manifest` keeps only its newest
  commits. Older ones are released into files under `__history`. All branches
  share those files, nothing rewrites them, and a commit is found there by its id.
- A merge adds the source's commits since the base to `__history` before it
  publishes. They stay readable after the source branch is deleted.
- A commit record there also names the table versions of that commit, so the base
  state does not depend on the branch that wrote it.

## Alternatives

- **Step 1 alone.** It fails once the source is deleted. The result of a merge
  would also depend on which unrelated branches still exist.
- **Copy the records and keep choosing the head by the highest version.** A copied
  commit could become the head, and the next write would have the wrong parent.
- **Refuse to delete a branch whose commits others refer to.** Deleting a branch
  after merging it is the most common flow.
- **Store only the merged parent's record in the merge commit.** It covers one
  step; that parent's own ancestors stay missing.
- **Find the commit through the source branch's name.** The name may belong to a
  new branch by then.
- **Fast-forward as Git does, by moving the target's head onto the source's
  commit.** A reader of the change feed would see the source's commits one by one
  instead of one merge. The target's head could also belong to a deleted branch.
- **Compute the head as the one commit that no other names as its parent.** Every
  cache would have to check the whole set, and damage would show only afterwards.
- **One table of commits for all branches.** Rejected as another shared registry
  to maintain. The replacement came back to shared storage, in files that never
  change.

## Consequences

### Kept by the replacement

- The head of a branch is stored, never computed from the other records.
- A commit record that should exist and does not is an error, not a shorter
  history.
