# ADR: Internal format registry

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-12-03, as an RFC
- **Outcome:** accepted and shipped. It replaced ADR 0064, Explicit storage
  upgrades.

## Context

A process that reopens a graph, recovers a deployment or resumes a local
operation must decide whether it can interpret the stored bytes. A cluster
ledger alone can contain several independently versioned objects. Separate
checks in each reader made it hard to tell which operations could use an
object. Strict body decoding could hide an unsupported version, and a writer
could silently discard fields on rewrite.

## Decision

Give every independently versioned internal encoding one registry entry.
Record its owner, location, version locator, lifetime, read and write uses
and writer evidence. Generate the developer inventory and the offline
`omnigraph formats` listing from that registry. Keep the public HTTP contract,
user inputs, graph commits, physical dataset versions and release numbers
separate.

Admit a version for a particular operation before interpreting the body or
taking a dependent action. Check an object's digest against its original
bytes. Check nested objects independently. Preserve content, feature,
authority and recovery checks. Refuse unsupported records without rewriting
them. Derived data can fall back or require a rebuild.

The decision superseded ADR 0064. Retire historical readers and offline
converters together. Finish pending work with its writer and rebuild
incompatible data in a fresh root. Retain every state that current writers
still produce. For example, three lock numbers identify states in a single
protocol. All owners must contend on the same key. A branch or retained
commit is subject to the same admission rules as the current head.

Keep existing locators fixed. For new JSON encodings store the format id
and version separately from state. For new binary files use magic bytes,
a version and a length-delimited JSON header. For Lance metadata name the
exact map and key.

Capture output from identified writers and test production readers, including
refusal with an incompatible body. Check nested stored declarations to
catch fields absent from samples. Check paths in graph and cluster journeys
and scan source for unregistered versions. Review retirement against the
lifetime of each object, including outstanding operations and retained data.

## Alternatives

- Leaving independent checks in place would perpetuate drift. A hand-written
  inventory could also diverge from executable behavior.
- A single readable set per format would give a standalone claim authority
  to settle a prepared creation.
- Migrating to Protocol Buffers would still require version admission.
  Unknown fields can be skipped and re-encoding can change a content digest.
- A universal envelope would conflate metadata and bulk binary layouts.
  Moving every control record into a Lance dataset lacked a demonstrated
  replacement for conditional writes on one lock or lease object.
- A shape hash would hide the changed fields from reviewers. Samples alone
  can omit optional fields. Neither can establish custom codec behavior.
- Versioning libraries would impose another encoding or convert older
  values on read. Feature flags suit independently varying capabilities,
  while coordinated upgrades allow a single format number elsewhere.

## Consequences

- No command upgrades a graph in place or turns it back. A rebuilt graph
  starts with no history; only the original root, or a backup of it, keeps
  that history.
- The same change retired credential binding import, old rename journals and
  lifecycle migration. New binding records no longer carry the legacy digest.
- Some refusals change their diagnostic code. A lock with a newer version and
  an unfamiliar field reports an unsupported version, not an invalid lock.
  Severity, HTTP status and exit rules stay the same.
- Every process on a graph still upgrades together. A format number does not
  name the release that wrote it. Mixed releases, a check of stored state and
  stable error codes across releases were left open.
- The check of stored declarations can ask for review after a Rust refactor
  that leaves the encoding the same. Such a change needs evidence that the
  bytes did not change.
