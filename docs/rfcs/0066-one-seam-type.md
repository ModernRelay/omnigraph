# RFC 0066: One seam type for test-time behavior substitution

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped.

## Problem

Tests have to replace parts of the engine: make a step fail, skip a step, fix the
clock and the generated ids, or wrap the storage. There were six kinds of
replacement and four ways to install one, and no list named them all.

The logic test runner could prove that a fault had fired only by finding its text
in an error. A fault that returns success, such as a write that is silently lost,
could not be tested from a logic test at all.

## Decision

- A seam is a named place in the code whose behavior a test can replace. Every
  seam has one type. It holds a slot that is empty in production, and an ordinary
  build does not even read the slot.
- Filling a slot returns a guard, and the slot is emptied when the guard goes
  away. Filling a slot that is already full stops the test.
- A slot belongs to the whole process when worker threads cross the seam. It
  belongs to one thread for the clock, the ids and the write order of a seeded
  test.
- A seam that can fail or skip declares which outcomes the code around it
  survives. Any other outcome is refused.
- A seam is declared beside the code it guards, and the compiler records where. One
  hand-kept list names every seam, and a test fails if the list and the code
  disagree.
- A seam's name says where it is, never what happens there, because one place can
  have several outcomes.
- A logic test arms a seam with a `--- seam` block. This replaced `--- fault`. The
  proof that the seam fired is a count kept by the installed behavior, not the
  text of an error.
- A fault in storage is a seam too. Places such as `storage.put` are listed beside
  the test storage, and a case selects the object by a pattern on its name. One
  step may have one storage fault at most, because two could hit the same call.
- The seam around Lance's object store is read on every call. Lance keeps a store
  for longer than one test, so wrapping it once would miss a store made earlier
  and would outlive the test.
- The `fail-parallel` library was removed.

## Rejected

- **Add a listener to the old failpoint calls.** It proves that a fault fired, but
  a place still does not declare its outcomes or its operation. A test that names
  a wrong one could not be refused before it runs.
- **Pass every replacement in through constructors.** Many seams are in free
  functions, and Lance's store registry is shared by the whole process. There is
  no object to hold the replacement.
- **One list on top of `fail-parallel`.** The separate ways to install, and the
  library, would stay.
- **Patch `fail-parallel`.** This is a private copy of a library for one feature,
  and the clock, the ids and the write order would still be outside it.
- **Generate the list of seams.** It would be a second source of truth.
- **Generate a logic test for every seam.** The kind of operation alone does not
  say how to reach a place, so each proof case is written by hand.

## Left out

- Pausing at a seam from a logic test. It needed a case that runs two steps at
  once, which did not exist then.
- Storage faults other than a write that lands under the wrong name. The others
  can be spelled, and are refused until someone builds them.
