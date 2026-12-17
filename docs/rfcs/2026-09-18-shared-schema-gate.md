# RFC: Shared schema gate and the write critical section

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. Schema contract in the manifest later changed
how a new schema is published; the gate stayed.

## Problem

One lock inside the process, the schema gate, was taken by every write, every
maintenance run, every branch operation and every read while it captured its view.
Work on different branches waited in one line although it did not conflict. A read
could wait for another handle's whole publication.

The lock once prevented a real failure: a write could change a table and only then
notice that a schema change was running. RFC 0067 removed that case. Nothing a
write does is visible before it publishes, and the catalog's compare-and-swap
refuses an outdated write whatever lock it held.

## Decision

- The gate has a shared side and an exclusive side.
- An operation that only reads the accepted schema takes the shared side. These
  are writes, loads, merges, index work, `optimize`, `cleanup`, branch delete and
  reads.
- An operation that can change which view is accepted takes the exclusive side.
  These are schema apply, the system-column upgrade, and opening, refreshing or
  switching a handle.
- Creating a branch is exclusive too. It checks the list of live branches and then
  adds one, and no compare-and-swap covered that check.
- Writers on one branch still take turns at the branch's own lock.
- Locks are always taken in one order: schema, branch, tables, then the handle's
  own state. No operation takes the gate twice, because it could wait for itself.
- Once a schema change is waiting, new shared requests wait behind it. A steady
  stream of writes cannot hold it off forever.
- A write captures the schema and the table versions from one catalog version, and
  checks them again under the shared side. If they are outdated, it starts again
  and never combines an old schema with new table versions.
- The gate works inside one process. Between processes, the catalog's
  compare-and-swap remains the only authority.

Measurement with one writer on each of eight branches showed that the gain comes
from publications on different branches running at the same time. Letting reads
overlap publications added no measurable throughput.

## Rejected

- **Keep one exclusive lock.** Unrelated work waits, and correctness gains nothing.
- **One schema gate per branch.** The schema belongs to the whole graph. A writer
  could run beside the change that is about to replace its schema.
- **A shared lock in storage.** It turns an optimization inside one process into a
  distributed lock, which the architecture rules forbid.
- **No schema gate for writers.** A writer could run against a schema that is
  replaced under it.
- **Write the table effects before taking the locks.** Measured and dropped. When
  several writers share a branch, most attempts lose. Each loser would leave
  garbage to collect, to save a small part of the time the locks are held.
- **Refuse an outdated attempt early, from memory.** Measured and dropped. It
  helped on slow storage, gave nothing on a local disk and made the slowest local
  writes slower. Any publication on a branch still invalidates every other attempt
  there, so it cannot raise the limit.

## Left out

- Letting writers on one branch publish together. That is group commit, a separate
  proposal.
- Reads through a handle that is itself publishing. They still waited for that
  publication.
