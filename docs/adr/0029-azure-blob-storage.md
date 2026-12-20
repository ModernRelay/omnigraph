# ADR 0029: Native Azure Blob storage

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-08-05, as RFC 0029
- **Outcome:** accepted. The backend, the admission wrapper, the Azurite tests
  and the reference deployment shipped, and a live smoke test passed. The
  adversarial live-Azure tests were not run, so Azure stayed a preview
  (#1749).

## Context

Omnigraph supported local disks and S3-compatible stores. An Azure operator
could run an S3-compatible service or mount Azure Files, but neither was native
Azure Blob Storage. Both missed what Azure customers choose the platform for:
Entra roles, managed identity, conditional writes on Blob, and deployments built
with Azure's own tools.

The need was concrete: a company knowledge graph entirely on Azure, with a path
others could repeat rather than a private fork. Every object had to be in Blob:
the cluster ledger, lock, catalog and recovery records, and every graph's
manifest and datasets. Lance and Apache Arrow's `object_store` already supported
Azure, conditional writes included.

## Decision

- `az://<container>/<prefix>` roots are accepted wherever an S3 root is. Azure
  support is in the normal binaries and container image, not behind an optional
  build feature.
- There is no Azure SDK and no new storage path. Lance opens the datasets, and
  the existing storage adapter reaches control objects through `object_store`.
  Stored formats do not change.
- Choosing a backend by scheme is exhaustive. An unknown or unsupported scheme
  is a typed error, never a local path. This landed first, before Azure itself.
- A process captures its Azure location settings once, at the first open, and
  gives the same values to Lance and to the control-object client. The two
  cannot end up on different accounts. A change needs a restart.
- Conditional writes use Blob ETags. A lost condition is an ordinary lost race;
  every other failure is a loud storage error. There is no fallback that reads
  and then overwrites.
- On backends that support conditional updates, versioned reads and successful
  conditional writes must return the backend's ETag. A missing ETag is a
  storage error. A content hash cannot replace it.
- A rename on Azure is a read, a write and a delete. It is not atomic, so
  recovery must accept both names. Azure's copy operation was not used, because
  it finishes later than it answers.
- Managed identity is the production way to sign in. No credential is stored in
  graph state or logged, and the wrapper's tokens never reach its child. A root
  with a query string is refused, so a SAS token cannot become part of a
  cluster's identity.
- One writer process for the whole cluster. A separate crate,
  `omnigraph-azure-admission`, holds an infinite Blob lease on one reserved
  object per root and starts the real process as its child. The server, apply
  jobs, direct CLI writers and maintenance all enter through it. Of Omnigraph's
  crates it depends only on storage, and none depends on it.
- A stuck lease is broken only by an explicit command, after the runbook shows
  that the old process is gone.
- The lease admits a process. It is not a fence inside the engine. Blob ETags
  and replica settings are not treated as one either.
- A Container Apps reference deployment targets one replica. An extra replica
  waits behind the lease and cannot start a child.
- Production support is claimed only after an adversarial live test passes:
  forced concurrent replicas and jobs, a drain on `SIGTERM`, a killed owner
  whose lease stays stuck until the runbook breaks it, a crash that admits no
  successor, one winner among waiters, and logs without credentials. Until then
  Azure is a qualification preview.

## Alternatives

- **An S3-compatible service on Azure.** It adds a stateful service and a second
  credential model, with no managed identity to Blob.
- **Azure Files with the local backend.** Local-disk rules do not hold across
  processes, and correctness would depend on how the share is mounted.
- **An Azure SDK for storage.** It repeats sign-in, retries, conditional writes
  and listing, and could drift from Lance's client. The lease client is the one
  exception, because `object_store` has no lease operations.
- **Every Azure URI form at once.** `abfs://`, `abfss://`, HTTPS URLs and
  national clouds each need their own evidence. One form keeps identity, errors
  and tests exact.
- **One writer per graph.** The deployment chose a single lease for the whole
  cluster, which is simpler and stronger.
- **Replica settings as the guard.** Container Apps can run two replicas at once
  during a change. Only the lease is a guarantee.
- **Do nothing.** Omnigraph could not honestly claim native Azure support.

## Consequences

- Azure stayed a qualification preview, because the adversarial live tests did
  not run (#1749). Whether they are a manual release gate or
  run on a project subscription was left open.
- One process may write to an Azure cluster. Several writers, or several
  replicas that write, are not supported. Read-only scaling was not assumed
  either.
- A crashed owner leaves the lease held, and a person must break it. A restart
  is a stop and then a start: in an in-place rolling restart, the new replica
  waits behind the old one's lease and never becomes ready.
- A binary from before Azure support could read an `az://` root as a local path,
  so downgrading an Azure deployment is unsafe.
- Nothing moves a graph between backends. A move is an export and a load into a
  fresh Azure graph.

### Left out

- An Azure Files backend, Key Vault tokens, other URI forms and national
  clouds.
- `az://` as the target of an external Blob reference, a separate decision under
  ADR 0033.
