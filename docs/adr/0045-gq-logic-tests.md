# ADR 0045: GQ logic tests

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-29, as RFC 0045
- **Outcome:** accepted and shipped, except the parts that let a case start and
  control its own server. ADR 0066 replaced its section for injected faults, and
  ADR 0067 made its marker for known failures unnecessary.

## Context

Each test of query behavior was a Rust function, so even a small regression cost
a full Rust test. Only review asked for one, and a fix could land without it.

Many query defects need only a schema, some rows, a query and the right answer.
In issue #563, `count` returned the size of a capped search scan instead of the
number of matches. Twenty rows and one query show that.

## Decision

**The test file**

- One text file is one test. It holds a schema, seed rows and steps, and each
  step has its expected result beside it. It cannot refer to other files, so it
  can be read from top to bottom and pasted into an issue.
- These files are the default for query behavior. A Rust test needs a reason
  that the format cannot express, such as internal mechanism, scale or process
  environment.
- The model is sqllogictest, the test format of SQLite, which DuckDB and
  DataFusion extended. Writes between queries, loops and a restart were in the
  first version, because those projects depend on them.
- A step that expects rows also states the type of every column. A null cell is
  left out of the JSON row, so the rows cannot show that its type is wrong.
- An expected error must quote part of the message. "Any error" would accept the
  wrong one.
- An unknown section or header and a missing field are refused. An early version
  read a misspelled header as free text. A case meant to force one traversal
  path then ran on the default path and passed.
- A tool can rewrite the expected rows and column types in place. The diff is
  what gets reviewed.

**Where a case runs**

- Each case lists its environments: what executes it, on which storage, and with
  which seeds. There are no defaults. The command line can select fewer
  environments, never different ones. An environment that cannot run is refused,
  not skipped or replaced.
- Under deterministic simulation each seed runs twice in fresh processes, and
  the two runs must agree.
- A fault is set for one step, and the runner must see it fire. Matching error
  text is not proof.
- A case can run several sessions at once. It either names the order of their
  storage requests or leaves the order to the environment.

**Every fix carries a regression test**

- A fix adds a test at the cheapest level that catches the defect. A case for an
  issue carries its number and records how it failed before the fix. A test that
  nobody saw fail guards nothing.
- A required check reads which issues a pull request closes. Each one needs a
  new or stronger case, or Rust test, named for that issue.
- The check looks only at pull requests that change code. No such test can show
  a fix in a workflow or a document.
- The check runs from the base branch, so a pull request cannot weaken it. A
  maintainer can waive it with the `no-repro` label, because a check with no way
  out gets deleted.
- Every case runs in a required job, so a matching case is known to pass. For a
  Rust test the check proves only that a test was added or extended. Review
  judges the rest.

**Engine v1 as a reference**

- When engine v2 became the only engine, v1 moved to a crate that only these
  tests use. A query step can require that v1 returns the same rows. This adds
  to the expected rows and never replaces them.
- v1 does not use v2's planner or executor, so it gives a separate answer. Its
  source is frozen. A defect seen on v1 is fixed on v2.

## Alternatives

- **Keep Rust tests and rely on review.** The cost stays the same, and issue
  #563 shows what gets through.
- **One Rust file per issue.** It is easy to search, but each test costs as much
  as before, and the tests move away from the code that owns the behavior.
- **Use sqllogictest and its file format directly.** A case needs a graph built
  from a schema and seed rows, which that format cannot state. Setup and restart
  would still be custom code. Its rows are text split by spaces, so the match by
  column name is lost.
- **Snapshot tests.** They put the query and its expected result in different
  files and move review into a special tool.
- **A Python suite over HTTP.** It needs a second toolchain and a server start
  for each test, and end-to-end tests are flaky.
- **Start with regressions only and widen the format later.** Cases written for
  the narrow format would need rewriting.
- **Check column types against the compiler only.** A wrong rule that the
  compiler and the executor share would pass. The author states the types too.
- **Choose the environment on the command line or in CI.** A copied case would
  lose the storage and faults it needs.
- **Write endpoints and credentials in the case.** Secrets and machine addresses
  make it impossible to share.
- **Set faults once, when the file starts.** Setup can use up the fault that was
  meant for a later step.
- **List required features, or expected results per environment, separately.**
  That repeats what the steps already say, and the two can disagree.
- **Let each worker process read the case file again.** An edit during the run
  would change the experiment.
- **A check that runs the matching Rust test.** It compiles the tests of every
  crate, and the name filter for issue 563 also selects issue 5630. It was
  deferred until review finds a named regression that never ran.

## Consequences

### Left out

- A case that starts its own server, a step that names its own route, a step
  that runs the CLI, and steps that stop or restart the server process. They
  were designed here and not built.
- Running a case's own fixture on a real cloud store.
- Running each query again under a second plan. The engine had started to change
  its traversal mode during a run, so the single choice that such a check would
  fix no longer existed. An existing Rust test already compared the modes.
