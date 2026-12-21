# ADR 0010: Explicit CLI planes

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-06-13, as RFC 0010
- **Outcome:** replaced by ADR 0011 after part of it had shipped. The check that
  refuses a wrong address and the explicit cluster address for maintenance were
  in use by then.

## Context

The CLI's commands fall into three groups, which this RFC called planes. Data
commands read and write a graph. Storage commands maintain it. Control commands
manage a cluster. The CLI did not say which group a command was in.

The same graph also had two names. A person queried it as a graph on a server
and had to compact it by its storage address. Limits such as "`optimize` needs
direct storage" were real but not stated, so people met them as confusing
errors.

## Proposal

- Every command that works on a graph accepts the same forms of address. One
  resolver turns them into a storage address or a server connection.
- One table states what each subcommand needs. A wrong address gives one clear
  and stable error.
- For maintenance, a configured target must lead to direct storage. If it leads
  to a server, the command fails and says so.
- A graph in a cluster is named by the cluster and the graph id, as an explicit
  choice.
- `init` refuses a path that a cluster manages and points at `cluster apply`,
  which records the change.
- The help text groups commands by plane.

## Decision

### Why it was replaced

- It kept `--target`, a name that could lead to storage or to a server. ADR 0011
  saw that as the real fault: the check for a target that leads to a server
  existed only to make up for it. `omnigraph.yaml`, which held those targets,
  was being removed at the same time.
- It asked users to learn the planes. ADR 0011 asks one question of each
  command: does it need a server, storage, a cluster or nothing?

## Alternatives

- **Maintenance over HTTP.** It is heavy, destructive work for one operator, and
  the server handles many callers. ADR 0011 later chose to move it to the server
  as separate jobs. The RFC Remote optimize through the serving owner designed
  it for `optimize` only, inside the serving process.
- **Look up a maintenance target in the personal configuration and then in the
  cluster configuration.** These have different owners, and the order between
  them would be invisible.
- **Declare the plane per command family.** It hides the cases that matter:
  `schema plan` needed storage while `schema show` did not.
- **Let `init` create a graph inside a cluster.** The cluster's records would
  not know about it.

## Consequences

### Kept by the replacement

- Each subcommand declares what it needs, in one place that the code checks.
- `init` refuses a path that a cluster manages.
- A graph in a cluster is named by the cluster and the graph id.
