# ADR 0064: Explicit storage upgrades

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-09, as RFC 0064
- **Outcome:** accepted and shipped. Internal format registry later replaced it
  and removed the offline conversions.

## Context

Existing graphs had to preserve commit history, snapshots and shared branch
ancestry across incompatible manifest formats. Export and import created a new
history.

## Decision

Support named offline conversions for qualified sources, executed with writers
stopped. Each handler declared its inputs, preflight, irreversible effects,
verification and recovery. A durable intent fenced the conversion and let the
owning build resume it.

## Alternatives

- **An implicit migration when a graph opens.** It could change data during an
  ordinary read.
- **An arbitrary chain of conversions.** It could not prove intermediate
  preconditions or bound recovery.
- **A destructive rewrite.** It could lose the source history and made rollback
  depend on a backup.

## Consequences

- Internal format registry superseded this decision. The new contract limits
  admission to current encodings, including for inspection and recovery, and
  retires offline conversions.
- Operators keep old roots and their owning builds when they need that history.
