# ADR 0024: Durable table heads

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-07-10, as RFC 0024
- **Outcome:** rejected. The design failed its own cost gate and was never
  built, and a later storage format removed the problem it was meant to solve.

## Context

`__manifest` stored a row for every table version a commit wrote, and a row for
every table that was dropped. To learn the current version of each table, a
reader scanned those rows and kept the newest per table. So the cost of every
write grew with the length of history. Compaction reduced the number of files,
not the number of rows.

ADR 0019 had argued against keeping that answer in memory as input for writes:
it would be a second answer to the same question, and the two would have to
agree after every change. This RFC took over ADR 0019's other idea, head rows.

## Proposal

- Each branch's `__manifest` holds one mutable head row per stable table
  identity. A commit updates the head rows in the same transaction as the
  history rows and the graph head, so the two cannot disagree.
- Reads of the current state use the head rows. Reads of the past use the
  history rows, which stay.
- A head is `live` or `tombstoned` and names its table's incarnation. A missing
  or duplicate head is corruption, never a reason to fall back to the scan.
- No separate dataset of heads, and no current state held in memory as an
  authority.
- An existing graph reaches the new format only by export, init and load.
- The format ships only if finding the heads is flat as history grows, in
  object reads, bytes, fragments and rows, on local disk and object storage,
  compacted or not. The candidate was a Lance BTREE index on the row key, kept
  as derived state with a bounded part not yet covered.
- Checkpoint retention was left to ADR 0025.

## Decision

### Why it was rejected

- The gate failed on 2026-07-15. Through the index, the lookup touched a
  constant number of rows, ranges and index pages. But finding the latest
  manifest and reading its byte ranges still cost more as history grew, both
  compacted and uncompacted.
- The RFC refused to ship with a narrower claim. No head format would ship
  without an access shape that passed the whole gate, and none was found.

### What replaced it

The problem itself went away. From storage format 14 (PR #863), a branch's
`__manifest` keeps the current table versions and only a small, bounded buffer
of its newest commits. Older commits move to files under `__history` that never
change, and a publication no longer rewrites the branch's whole history. Reading
the current state reads one manifest version, so there is no history to scan
and nothing for a head row to speed up. ADR 0068 lists this RFC among the
options it weighed.

## Alternatives

- **A separate dataset for the heads.** Lance commits each dataset on its own,
  so a crash could leave the heads and the history out of step, which needs
  another recovery protocol.
- **The current state in memory as the authority.** Keeping it valid becomes a
  correctness condition across processes and branch incarnations.
- **Fall back to the scan when a head is missing.** It would hide corruption.
- **Ship the index with a narrower cost claim.** That would weaken the gate the
  format was justified by.

## Consequences

- No head format, format number or production code shipped.
- The RFC kept every history row in `__manifest` and left removing them out of
  scope. Format 14 did the opposite: it moved old commits out.
- One part of its evidence passed: on local and S3 storage, a dataset's branch
  identifier, transaction id and manifest ETag together detect a dataset
  deleted and created again at the same path and version.
