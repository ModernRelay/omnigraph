# ADR 0054: Default graph actor provenance

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-06, as RFC 0054
- **Outcome:** rejected. It was built in PR #663 and withdrawn after a
  compatibility review, with no replacement design.

## Context

A commit recorded who made it only as an attribution string. The graph had no
node for that actor, so a query could not find it and an application could not
point its own provenance edges at it. The proposal set out to give every new
graph a queryable actor node, taken from the identity the server had already
verified. The node would anchor commit attribution and application provenance,
and it would grant no access.

## Proposal

Every new graph would get a protected, built-in `OmniActor` type. Each write
would also create a node for the actor that made it, in the same commit as the
content. Existing graphs could opt in through a migration.

## Decision

- The graph does not create actor nodes. A commit still records its actor, and
  the server still takes that actor from the verified credential.
- A type named `Actor` or `OmniActor` in a user's schema is an ordinary type with
  no special meaning.
- A configurable name and an explicit command to record actors were deferred, not
  designed.

### Why it was withdrawn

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

## Alternatives

- **Create the actor node at sign-in or when a credential is issued.** Signing
  in would change arbitrary graphs, and the managed service would need
  authority over graph storage.
- **Create the node in its own write before the content.** A rejected or
  failed write would leave a record of a change that never happened.
- **Reuse a customer's own `Actor` type.** It would give system meaning to keys
  and required fields that the customer chose.
- **Build the actor table from the whole commit history on each query.** The
  work would grow without limit, and how much history is kept would decide
  which actors a query finds.

## Consequences

### Compatibility boundary

The withdrawal does not convert stored data. A graph written by the withdrawn
build has schema version 3, and it is refused before anything is changed. That
number is never reused, and the graph is never read as version 2. The actor
fields the build added to cluster configuration and cluster state are refused
too. Converting such a graph needs its own decision; none was made.

### If this comes up again

A new design has to show that a graph that does not use it stays readable by
older releases, and that exports and `schema show` keep their meaning.
