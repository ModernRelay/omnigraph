# ADR 0038: Typed storage failures

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-16, as RFC 0038
- **Outcome:** accepted and shipped in PR #524. An earlier attempt, PR #491, was
  abandoned.

## Context

Omnigraph turned every storage error into text. A program could not tell a timeout
from a missing dataset, bad credentials, a lost race or a corrupt file unless it
searched the message for words.

A simple "retryable" label was not the answer either. It could lead a caller to
repeat an operation that was never shown to be safe to repeat. The first attempt
had this fault: it treated errors it did not recognize as temporary, and it read
every Lance conflict marked as retryable as permission to run the operation again.

## Decision

- A storage error is `OmniError::Storage`. It holds a kind and the complete message
  for the operator. The text of existing messages does not change.
- There are six kinds:

  | Kind | What was observed |
  |---|---|
  | `Transient` | A timeout, throttling, a cancelled request or a broken connection |
  | `Configuration` | Bad credentials, no permission, bad input, an unsupported operation or no space left |
  | `NotFound` | The object, dataset, version or index does not exist |
  | `Precondition` | It already exists, or the state changed. Read the state again |
  | `Permanent` | Corruption or a broken internal rule |
  | `Unknown` | The evidence is not enough to say |

- The kind says what happened. It never says whether repeating is safe, and there
  is no `should_retry`. Only the operation that knows whether its change took
  effect can decide to retry.
- `Unknown` is not a weak form of `Transient`. It implies neither a retry nor a
  permanent failure.
- Only the types of errors are used. Message text is never searched for status
  codes or phrases. The search through nested causes has a fixed limit, and it
  answers `Unknown` at the limit.
- If a library has already turned a typed error into text, the result is `Unknown`.
  At the time this included a 429 or 5xx answer from object storage after the
  client had used up its retries, because the library hid the status.
- There is no automatic conversion from a Lance, Arrow or DataFusion error to an
  Omnigraph error. Each call site has to choose: a storage failure, an error of its
  own area, or an internal fault.
- The storage crate classifies object-store and file errors. The engine classifies
  Lance errors, because the storage crate must not depend on Lance.
- Every Lance commit conflict is `Precondition`, even one that Lance calls
  retryable. The few places that already had a narrower rule keep it. One is the
  table commit, which can report a retryable conflict after it proves that nothing
  took effect.
- Failing to fetch an external file that a user refers to is not a failure of the
  graph's storage, and it keeps its own error.
- The HTTP API does not change. A storage failure is a 500 with the message, and the
  kind is not sent.

The mapping lists every Lance error by name, so each new one needs a decision when
Lance is upgraded. That extra work is intended.

## Alternatives

- **Keep strings.** Every caller would have to search text that can change at any
  time.
- **Offer `should_retry`.** The kind of failure cannot prove whether the change
  took effect, or whether doing it twice is safe.
- **Treat unknown errors as temporary.** That turns missing evidence into a promise.
  It can cause retry storms and repeat unsafe work.
- **Treat unknown errors as permanent.** That gives up on failures that could
  recover, and it also claims evidence that nobody has.
- **Send the kind over HTTP.** No client needed it, and it would have fixed the list
  of kinds as part of the HTTP API too early.

## Consequences

- It breaks the Rust API on purpose, before 1.0. `OmniError::Lance(String)` is
  removed, and code that matches every error variant, in the engine or in the
  storage crate, must handle the new ones.
- The list of kinds is closed. Adding a kind later breaks downstream code that
  matches every kind.
- Some errors move to another category: Arrow failures inside the manifest
  become internal manifest errors, and contradictions in stored Blob data
  become Blob integrity errors. Rust matching can change, and so can their
  HTTP status, which goes back to their own category's status.
- Nothing stored changes, and no data migration is needed. The change could
  be undone before 1.0, at the cost of losing the typed evidence again.
- Finer kinds wait for new typed evidence from upstream and a later RFC.
  Reading provider messages is not an accepted way to get them.
