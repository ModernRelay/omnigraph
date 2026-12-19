# ADR 0061: Managed cluster lifecycle and config preparation

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-06, as RFC 0061
- **Outcome:** accepted and shipped. ADR 0059 later replaced how a command
  selects the cluster, and moved the recovery records from the configuration
  folder to the user's Omnigraph directory.

## Context

ADR 0052 let a customer operate a managed cluster that already existed. The
customer could not create one, update its configuration or delete it from the
CLI. These operations run for a long time in the service, and a response can be
lost after the service has accepted the work. Sending the request again could
then create a second cluster.

## Decision

- The CLI only sends requests. The service owns the work and decides who may do
  it. No command needs storage or Git credentials, and no refusal falls back to
  direct storage.
- Accepted does not mean ready. A new cluster is ready when the service has
  completed a normal plan, apply and serving check.
- Uploading configuration and applying it are separate steps. `push` sends only
  `cluster.yaml` and the schema, query and policy files it refers to, against
  the revision the caller expects. The caller then plans and applies that
  revision.
- `push` refuses symbolic links, special files, paths outside the folder and
  missing files before it sends anything. The number and size of files are
  limited.
- Delete names the exact incarnation of the cluster, which is one life of it.
  The service keeps the cluster for a period the caller can set. Until that
  ends, undo can reverse that exact deletion. The CLI never recreates a retired
  cluster.
- Before a create, delete or undo, the CLI saves the exact request, its
  idempotency key and who is sending it. Repeating the same request uses the
  same key. A different request, or a different person, is refused while the
  first is unresolved.
- Only a verified acceptance, or a clear refusal on the first attempt, clears
  that record. A timeout does not, and neither does a refusal on a later
  attempt, because the first attempt may have been accepted.
- The saved records hold no credentials and give no permission. The service
  stays the authority on what happened.
- Waiting has a limit, and ending the wait does not cancel the work. An
  operation can be observed later by its id.

## Alternatives

- **Provisioning scripts run by an administrator.** They are not something a
  customer can use.
- **Upload the whole folder.** It would send unrelated files and perhaps
  credentials.
- **Reuse the local delete or direct storage access.** It would bypass the
  service's permissions and cleanup.
- **Wait until the undo period ends.** The default is a day. The command returns
  once the service confirms that the cluster is withdrawn and can still be
  restored.

## Consequences

### Left out

- An extra approval or confirmation step for delete. The exact identity and the
  current permission are required instead.
- `push` on platforms other than Unix, where the safe way of reading the folder
  had not been tested.
