# A second catalog writer beside the first

**Decides:** a storage change the one catalog writer cannot carry as data is built as a second `ManifestBatchPublisher` beside the first, chosen at one registered place, proven by a second corpus run, and kept out of the first's files.
**Contract:** keeps E2, E4, E7
**Code:** `crates/omnigraph-catalog/src/publisher_seam.rs`, `crates/omnigraph-catalog/src/lib.rs`, `crates/omnigraph/src/publisher_seam.rs`, `crates/omnigraph-gqt/src/dst_runner.rs`, `.github/workflows/gq-logic-tests.yml`
**Held by:** `crates/omnigraph/tests/forbidden_apis.rs`

## Context

Every change to an existing graph branch publishes through one trait,
`ManifestBatchPublisher`, with one production implementation,
`GraphNamespacePublisher`. Additive storage changes fit inside it as data. A
format that moves the commit point does not. Written inside the one writer,
each such format adds stamp conditionals to the code every commit runs
through. A second writer built beside it needs a place that chooses between
them, a corpus run through it on every pull request, and a rule that keeps
it out of the first's code.

## Decision

- **Select.** A coordinator gets its publisher from one function,
  `ManifestCoordinator::default_batch_publisher`, or from a publisher that
  function built. A structural test pins the functions that construct the
  first.
- In a build with the catalog crate's `dst` feature the select place hands
  its choice to a seam, `PUBLISHER`, whose installed value wraps it
  ([one seam type](0066-one-seam-type.md)). Without `dst`, `decorate` is the
  identity. The harness installs, never production code.
- A structural test keeps `dst`, `failpoints`, `decide` and `install` out of
  the dependency closure of the release archives.
- **Prove.** The `GQT (second)` cell of `GQ Logic Tests` runs the case
  corpus again with a second publisher installed. Which one is a runner
  input, frozen in the worker input and the report. A case cannot set it.
- The runner counts graph publications through the second publisher. A case
  whose inline seed loaded rows and that counted none fails with
  `environment_changed`. Without the count, a route past the select place
  leaves every case green on the first writer.
- A served case is refused in the second run. No count is defined for it.
- The one second publisher today is a forwarder that hands every call to
  the first. It proves the select place and the count. It is not a format.
- **Keep apart.** A registry in `forbidden_apis.rs` names each second
  module, its home file, and the exact number of times each other file names
  it. The first's files appear in no entry. A second `impl` names every
  method of the trait.
- The scope is the catalog writer alone. The coordinator's reads, table
  storage and the object store are outside it. An additive change stays in
  the one writer.

## Rejected

- **Stamp conditionals inside the one writer:** every durable method of the
  trait would branch on the stamp.
- **One design over the catalog writer, table storage and the object
  store:** the tree has no second case for two of them.
- **A public setting:** a catalog format is durable per branch, so the
  choice is a stamp and an upgrade route.
- **A hand-written switch in place of a seam:** it is a substitution outside
  the one seam type.
- **A crate boundary in place of a path test:** a second writer calls the
  first's private helpers, so it is a module of the same crate.
- **Storage chosen per graph by a recorded feature:** a writer decides what
  the commit point is, which an older binary must refuse before any open.
- **No count on the second run:** green cases would not show that the second
  writer was used.
- **No shadow, so a second writer meets the corpus only when it can decide a
  commit alone:** its first run on every case would be its flip.

## Not built

- Selection by storage stamp. The select place takes no stamp today. The
  decision is that a real graph's branch is on a second writer only when
  that branch's stamp is one it serves, that `main`'s publisher is chosen by
  `main`'s stamp, that a refresh onto another stamp selects again, and that
  each writer refuses a stamp it does not serve
  ([explicit storage upgrades](0064-explicit-storage-upgrades.md) owns the
  route).
- A shadow: a test-only writer that forwards to the first, then writes its
  own copy under `__shadow/<name>/`, with a checker that compares the copy
  with the first's rows and fails the case on drift. No answer is read from
  it, and it refuses a root given through the runner's `--store`.
- The sentence of [invariant 12](../dev/invariants.md#hard-invariants) that
  admits such a test-only copy, and the matching deny-list case.
- The ladder past the corpus job: on for a branch by its stamp, then the
  stamp a graph is born at, then removal of the first.
- Any format of its own. No second writer writes to a store.
