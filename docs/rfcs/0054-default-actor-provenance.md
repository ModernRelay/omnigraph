# RFC 0054: Default graph actor provenance

> **Archived. Do not edit.** This page records what was tried and why it was
> withdrawn. It does not describe current behavior. To reopen the idea, propose a
> new RFC. The full text is in this file's Git history.

**Outcome:** rejected. It was built in PR #663 and withdrawn after a
compatibility review, with no replacement design.

## Proposal

Every new graph would get a protected, built-in `OmniActor` type. Each write
would also create a node for the actor that made it, in the same commit as the
content. Existing graphs could opt in through a migration.

## Why it was withdrawn

Recording who made a change did not justify what the feature broke:

- A graph with the feature used a new schema version, even after opting out, so
  older readers could not open it.
- New required fields and enum variants broke programs that use the Rust
  library.
- `schema show` printed commentary and no longer gave reusable `.pg` source.
- A cluster's stored state could gain a new field without the feature being
  enabled, and older readers refused that field.
- An export could contain protected rows that an ordinary load then refused.

Renaming the built-in type would have left all of these in place.

## Decision

- The graph does not create actor nodes. A commit still records its actor, and
  the server still takes that actor from the verified credential.
- A type named `Actor` or `OmniActor` in a user's schema is an ordinary type with
  no special meaning.
- A configurable name and an explicit command to record actors were deferred, not
  designed.

## Compatibility boundary

The withdrawal does not convert stored data. A graph written by the withdrawn
build has schema version 3, and it is refused before anything is changed. That
number is never reused, and the graph is never read as version 2. The actor
fields the build added to cluster configuration and cluster state are refused
too. Converting such a graph needs its own decision; none was made.

## If this comes up again

A new design has to show that a graph that does not use it stays readable by
older releases, and that exports and `schema show` keep their meaning.
