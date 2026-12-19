# ADR 0039: The end-to-end benchmark

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-19, as RFC 0039
- **Outcome:** accepted; the micro profile shipped as `omnigraph-bench`, with
  GQT cases, run records and a results graph. The realistic profile, the noise
  floor and the physical-layer checks were not built, nor the build proof a
  record needs to support a published claim.

## Context

Storage-call counting already had its tools: the simulation harness's cost
golden and a comparator on real backends. Nothing measured how fast Omnigraph
is, at what throughput, cost and answer quality, on a realistic workload
against a named backend. Branch merge had a live latency problem and no
before-picture.

Database and agent-memory benchmarks show the same mistakes again and again:
drivers that hide the worst latencies, untimed setup, unnamed backends, debug
builds and bare averages. Both fields agree on the fix: write the rules down
before producing numbers, so anyone can check a number against them.

## Decision

### One instrument, two profiles

- One end-to-end benchmark drives the public surface and measures both elapsed
  time and storage calls.
- A run applies a workload to a fixture under stated conditions. It fixes one
  level for every factor in five classes: Data, State, Workload, Environment
  and Protocol. State exists so that a store is not only measured fresh: aging,
  index existence and freshness, deletion history and compaction recency.
- Two profiles are named regions of that space, not two instruments. The micro
  profile is one unscheduled operation on synthetic data with per-phase timing:
  it finds which mechanism costs what. The realistic profile is a scheduled
  workload with no attribution. It reports latency percentiles, throughput,
  answer quality checked by a script, and a priced cost per query.
- The first content is branch merge under the micro profile, with baselines on
  unmodified main and an A/A pair in every session.

### Run records

- Every run writes an immutable record: the full run spec, the system under
  test, the invocation and session ids, backend and machine identity, the
  dataset builder and one raw row per repetition. Every published number cites
  one.
- A point's id is the SHA-256 of the canonical typed run spec. The repetition
  count and the physical bytes of the fixture are recorded but stay out of it.
- A record never gains repetitions. A run that fails after some verified
  repetitions publishes a censored record, which can never support a claim.
- A case is a definition, not code: versioned YAML over GQT fixture and
  workload files. The run, not the case, names the backend and the target.
- After a record is first cited, a rule change makes a new record version.

### Seven rules

1. A scheduled workload is driven open-loop and declares its on-time rule.
2. Wall-clock comes only from release builds, enforced by a guard.
3. Every cell reports repetitions and spread under one declared cache
   condition. A p95 needs 20 samples and a p99 100.
4. Every number names its backend and machine, and different ones never
   compare silently.
5. A schedule is earned by understood variance; runs are manual until then.
6. This instrument never gates CI.
7. A claimed effect beats the session's A/A noise floor by a declared margin,
   or it reads "no detected effect".

Breaking rules 1 to 4 or 7 makes a number invalid. Breaking 5 or 6 is a wrong
practice.

### Amendments

- The system under test is the product binary of one commit, run as its own
  process. The harness never measures an engine linked into itself.
- Records, frozen fixtures and binaries live in a store, a directory or an
  `s3://` prefix. A frozen fixture is keyed by its logical identity and storage
  format, not by the commit. Under the `clone` reset each repetition opens an
  empty shallow clone over it, also under a server the harness starts.
- A run against a provisioned server only reads or writes unpublished commits,
  and its records cannot support a claim.
- The records project into a graph that `omnigraph load` can load.
- The Rust branch-merge reader and the `rebuild` reset were retired; only GQT
  records are verified.

## Alternatives

- **No rules.** Then the harness decides the ranking, and every number starts
  a fight.
- **One rulebook for every measurement tool.** The counting tools already had
  theirs, and one tool should not have two.
- **Micro and realistic as two instruments.** They differ only in factor
  levels.
- **Language-model judges for answer quality.** The choice of judge alone can
  flip a ranking. Judges wait for a document with its own controls.
- **Measure an engine linked into the harness.** It ties the measured commit to
  the harness's own build.
- **Key a frozen fixture by the commit that built it.** Every commit would
  rebuild it, and no two commits would read the same bytes.
- **A scenario that names its environment.** It multiplies the catalog by the
  environments.

## Consequences

- Each run carries bookkeeping, and the rules reject numbers someone liked.
- Records from a provisioned server have no server-side counts.
- Concurrent blocks are driven closed-loop and can never support a claim.
- Branch merge first shipped as a Rust scenario and later moved to GQT cases.

### Left out

- The realistic profile: open-loop driving (#895), answer quality and the cost
  column (#1752). The dataset choice was left open.
- The A/A noise floor and comparison reports (#1752).
- Physical storage requests, their timing, the latency calibration and the
  concurrency witness that the cross-check needs (#1752).
- A proof of the effective build options, without which no record supports a
  claim (#1752).
- Scheduled runs and a real-S3 trend series, held back by rule 5, and recall
  and precision at k, left as future work.
