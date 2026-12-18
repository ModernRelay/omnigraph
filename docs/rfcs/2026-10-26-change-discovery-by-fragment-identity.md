# RFC: Change discovery by fragment and row identity

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. It extends RFC 0030, which owns diffs and the
change feed, and it changed no result.

## Problem

A diff, the changes of a commit and the change feed all compare two versions of a
table. There was a fast path only when the two versions were one write apart. Any
wider comparison sorted and read both tables in full. A review of a few changed
rows on a large table was slow enough to time out (issue #969).

## Decision

- Compare the fragments of the two versions first. A fragment is Lance's unit of
  stored rows, and its data files never change. One with the same files on both
  sides holds no change and is not read.
- For the other fragments, read two values that Lance keeps for each row: its
  stable row id, and a stamp of the version that last wrote it. A row with the
  same id and the same stamp on both sides did not change.
- Every other row is a candidate. The full comparison then runs over the
  candidates only, and it alone decides what was inserted, updated or deleted. So
  results, order, page tokens and errors stay the same.
- This stays cheap after `optimize`. Compaction rewrites the files but carries each
  row's id and stamp along.
- The rule applies only when the older version is a direct ancestor of the newer
  one through first parents, with no merge commit after it. Otherwise the stamps
  can mislead. Lance stamps a row with the version that was read plus one, so the
  first writes on two sibling branches get equal stamps for different data. A merge
  can bring such rows into one history.
- Any doubt, or too many candidates, leads to the full comparison.
- A setting selects the new rule, the old path, or both. With both, a page is
  refused if the two disagree. Debug builds do that by default, so the existing
  tests check the rule.
- Nothing is stored.

## Rejected

- **Compare fragments only.** This was the first draft. `optimize` rewrites every
  fragment, so a comparison across it would read every row again.
- **Follow the chain of writes between the two versions.** It reads one file per
  write, and it breaks at a compaction, at an overwrite and where `cleanup` removed
  a step.
- **Store the changed rows with each commit.** It is a format change and a second
  record that has to agree with the data.
- **Have Lance stamp rows with the published version.** It needs a Lance release.
  It would also let diverged branches use the rule.
- **Compare stamps with the version at the fork.** Both sides count on from the
  same number, so the order proves nothing.
- **Compare row ids without stamps.** An updated row keeps its id, so updates would
  be missed.
- **Larger pages, longer timeouts, or a cache between pages.** The first page would
  still read both tables.

## Left out

- A diff of two branches that have diverged, the changes of a merge commit wider
  than one write, and a comparison across an overwrite. These still read the whole
  table.
- A limit on how much work one page of the change feed does (issue #1157).
