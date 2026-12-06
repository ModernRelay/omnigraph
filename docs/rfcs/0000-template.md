---
rfc: "YYYY-MM-DD-kebab-title"
title: "Short descriptive title"
track: maintainer
status: draft
implementation: not-started
authors:
  - Name or handle
created: YYYY-MM-DD
updated: YYYY-MM-DD
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Short descriptive title

Replace the prompts with the decision and its evidence. Link to developer
guides for implementation walkthroughs.

## Summary

State the decision in one or two paragraphs. Name the observable behavior
and its boundaries. Include the required `Contract:` line identifying which
statements this RFC keeps, closes, decides or changes.
[How to cite the contract](../dev/contract.md#citing)

## Motivation

Describe the concrete problem, evidence that it exists, and why solving it is
worth the long-term maintenance cost. Explain why an issue or local refactor is
not enough.

## User and operational behavior

Show the observable behavior first: commands, APIs, errors, compatibility,
failure posture, and operator responsibilities. Omit code structure unless it
changes the contract.

## Design

Specify the durable architecture, data or protocol shapes, authority boundaries,
and important sequencing. Separate inherited Lance behavior from behavior
Omnigraph adds.

## Invariants

List the affected [architectural invariants](../dev/invariants.md) and explain
why none is weakened. Call out every relevant deny-list item and any known gap
that changes.

## Compatibility and reversibility

Cover storage and wire compatibility, migration, downgrade/refusal behavior,
support boundaries, and the practical cost of reverting this decision.

## Alternatives

Record the strongest alternatives, including doing nothing, and the evidence or
liability that ruled each one out.

## Evidence and tests

Name existing test owners to extend, new evidence that is genuinely required,
fixed acceptance thresholds, and upstream interfaces or behavior you checked. Follow
[the testing map](../dev/testing.md) and, for Lance-dependent work,
[the Lance reading protocol](../dev/lance.md).

## Rollout

Give ordered, independently safe phases. State what can ship at each stop, what
remains unavailable, and how `implementation` will advance.

## Unresolved questions

List only decisions that must be settled before acceptance. Evidence gates
belong in `blocked_on`; optional future work belongs out of scope.

## Decision log

Record dated material review outcomes and later amendments here. Do not create
a separate review, final, or pre-merge copy of the RFC.
