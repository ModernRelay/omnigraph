# ADR: Self-contained server testing with GQT and DST

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-26, as an RFC
- **Outcome:** not adopted. None of it was built. GQT got a smaller server
  target instead, which runs cases against a server that is already running
  and checks that the server gives the same verdict as the engine.

## Context

GQT cases ran only on the engine, directly or under deterministic simulation.
The server's own behavior, such as admission, authorization, who owns a
request body, disconnects and shutdown, was tested only by Rust suites, each
with its own setup. A dropped request does not prove that the storage work it
started has stopped, and an engine-only test cannot see that.

ADR 0045 had designed a case that starts its own server, steps that name
their route or run the CLI, and steps that stop or restart the server. None
of it was built, and the design moved into this draft.

## Proposal

- GQT provisions a fresh local server for a case: the cluster configuration,
  the graph and a bearer token it makes itself. It starts the server process
  on loopback, checks readiness against the revision it wrote, and tears
  everything down. There is no profile and no URL, and a case cannot attach to
  a server that is already running.
- Each query or mutation step names the path it takes: `via engine`,
  `via http` or `via mcp`. `--- cli` is a step of its own. The route is worked
  out from the paths a file names and whether it has seeds, so the `target`
  field goes away. A step that names several server paths must get the same
  answer on each.
- The HTTP read answer must first carry the column types of the result. Until
  it does, a step that expects rows is refused under a server route.
- Steps on the real process: kill or restart the server, ask it to shut down,
  and, once it is contained, read the root directly to check what was stored.
- One supervisor owns every worker, server and helper process from the moment
  it starts, in one process group. Reaping the group is the proof of
  containment. Storage is deleted only once nothing can still write to it.
- An assertion comes from an independent check, never from another reading of
  the server's own status. A refusal test proves the harness, never product
  coverage. Tables of server scenarios named what each delivery needed.
- Server concurrency controls and running the server under deterministic
  simulation were left to separate proposals. S3 and Azure would need a
  connection profile, which was not specified.

## Decision

### Why it lost

- No decision was recorded on the draft, and none of it was built.
- The end-to-end benchmark, ADR 0039, needed a runner that executes cases
  against a server, and GQT's server target was built for it in a smaller
  form. `target: omnigraph-server` stayed an environment field.
  `--server <URL> --graph <ID>`, with `--token` when needed, runs a case
  against a server that is already running. This draft had turned that down
  as the default.
- Each step goes to the route that already serves it, and its answer is judged
  as the engine's would be. What the server has no route for is refused by
  name before any request, such as restarts, concurrent blocks, seams,
  settings, plan expectations and searches that need an index. Column types
  are not judged, because no answer over the wire carries them.
- A test runs every case that declares the server target twice, on the engine
  and against a server in the same process on a loopback socket. Both must
  pass. A CI job runs it, with one smoke test that runs a case through the GQT
  command against the real server binary.
- The draft was written against the v0.13 wire line and storage format 13,
  which later releases replaced.

## Alternatives

- **Keep only the Rust server suites.** They stay useful, but each repeats its
  setup and none gives one way to write a test.
- **Point GQT at a server started by hand.** It cannot guarantee a fresh
  configuration, a state of its own or a clean teardown.
- **Call the router only.** It skips HTTP framing, connection backpressure and
  cancellation in the protocol.
- **Replace the engine with a script by default.** A drain test can pass while
  real storage work goes on.
- **Take the returned result as proof that the work is done.** A caught panic
  can leave storage work running.
- **Rely on Rust drop guards to clean up processes.** A worker that is killed
  hard cannot run them, and a server or helper can live on.
- **A test-control endpoint in the server.** Lifecycle steps act on the
  process from outside, so no channel into the server and no special build
  were needed.

## Consequences

- GQT has no case that starts its own server, no step that names its route or
  runs the CLI, and no step that stops or restarts a server process. Server
  lifecycle, disconnects and shutdown stay with the Rust server and CLI suites.
- A served run does not check column types. The HTTP read answer carries none,
  and ADR 0051 did not build the Arrow stream answer that would.
- A declared `omnigraph-server-dst` environment is refused. Neither the server
  under deterministic simulation nor server concurrency controls was proposed.
- There is no connection profile for a server on S3 or Azure.
- A served case needs a fresh graph that already carries the case's schema,
  and its report does not replay.
