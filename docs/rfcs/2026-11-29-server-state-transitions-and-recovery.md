# RFC: Server state transitions and recovery

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped, for newly created clusters and graphs. Existing
ones are not converted in place.

## Problem

An object store does not check who sends a request. When one server takes over from
another, it cannot prove that the old one has stopped, or that every request it sent
has arrived. In one test a server was killed while its write was in flight. Two
later servers started and served reads. Then the old write arrived and was accepted,
because nobody had taken the version number it named.

Three other late effects were possible:

- `cleanup` decided in memory what to delete. A stalled run could later delete files
  that a new branch had started to use.
- A graph's path came from its ID alone. A graph that was removed and declared again
  reused every file name of the old one.
- A late update to the cluster's ledger, or to its record of operations, could land
  if the object had not changed since the old server read it.

## Decision

The new server does not try to prove that the old one has stopped. Instead, each
late request must lose, land where nothing reads it, or do no harm.

### Rule 1: the new owner writes first

- A claim is one publication on a branch. It takes the branch's next version and
  raises its writer epoch, a number that rises with each claim. A write the old
  owner already sent names a version that is now taken, so the store refuses it. A
  write it builds later sees the higher epoch and is refused. The takeover of a
  branch is complete when the claim exists.
- Each admission to the cluster gets a generation, a number that rises with every
  admission. A claim records it. An owner from an older generation cannot claim the
  branch back.
- The new owner writes its lock ID and generation into the ledger and the operation
  record before it serves. Every later update to them checks this stamp and names
  the version it read. The number of attempts is limited, and using them up is a
  refusal.
- The server claims `main` of each graph before the graph accepts writes.
- A direct CLI write also stamps the ledger. On a branch that another owner claimed,
  it must ask for a claim explicitly.
- `branch list --detailed` shows `held` when this server's claim is still the newest.
  It reads this from storage each time. Readiness says nothing about an earlier
  owner.

### Rule 2: a name is never used twice

- Each creation of a graph gets its own root, and the ledger records it. Declaring a
  removed ID again gives a new root. A late file from the old graph lands where
  nothing reads it.
- File names inside a graph were already unique. A file that nothing names is still
  deleted by its age, so that one step relies on a clock.

### Rule 3: a delete follows a published release

- Before `cleanup` deletes history, it publishes its decision on `main`. The
  decision, called a release, holds a floor for each branch, which is the oldest
  commit it keeps, and the exact exceptions below the floor.
- This takes two publications. The first one stops new merges from relying on what
  is about to go. `cleanup` then lists what running merges already rely on, and
  publishes the final release. Only the final release allows new deletes.
- Floors only move forward. A released commit is never protected again, even if its
  files still exist.
- A later owner can finish an interrupted `cleanup` from the release. Each run first
  checks in storage that it still has the right to write.
- A fork or a merge that needs a released commit is refused. A missing file alone
  never proves that a commit was released.

## Rejected

- **Prove that the old owner stopped and its requests settled.** No store can report
  that a dead client's request will never arrive.
- **Rely on a lease alone, or wait longer.** A paused owner can wake after any wait.
- **One handoff record for the whole server.** It would be a second source of truth
  to keep in step with every branch.
- **Check again just before each delete, without publishing.** The check is out of
  date by the time the delete is sent.
- **Let the store refuse or undo the delete.** Support differs between stores, and a
  local disk has none.
- **Put the owner's number in every file name.** Lance chooses its own file names.
- **Never allow a removed graph ID again, or leave a marker in the old root.** The
  first makes a name permanent. A late delete can remove the marker.

## Left out

- Who claims a branch other than `main` after a restart. Until something claims it,
  the takeover of that branch is not complete.
- A branch delete that the old owner had started can still finish after the new
  owner's claim.
- Late files under a removed root stay there. Nothing reports or deletes them.
- The ledger and the operation record on a local disk. It has no conditional update,
  so two owners must still be kept apart there.
- More than one writing process per cluster. One remains the supported setup.
