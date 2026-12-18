# RFC 0006: Object-storage cluster roots

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. RFC 0029 added Azure later, with its own
limits. Two later decisions changed parts of it. Server state transitions and
recovery made the ledger record each graph's path, which used to come from the
graph ID. For the CLI, RFC 0059 made `storage` in `cluster.yaml` a check against
the chosen target; it no longer selects the root.

## Problem

The cluster kept its control files on the local disk even when its graphs lived
on S3. So there were two places that each held part of the truth about a
deployment. Every host that served the cluster needed a copy of the configuration
files, and local and object storage drifted apart in behavior.

## Decision

- A cluster has one storage root. It holds the applied state, the lock, the stored
  query and policy files, the recovery records and the graphs. All of them use
  one storage backend with one configuration.
- The root can be a local path, a `file://` URI, or an object-store URI with a
  bucket or container and a prefix.
- If the configuration names no root, the root is the configuration directory, so
  existing local clusters keep working unchanged.
- The files an operator edits stay in the working tree, where they are reviewed.
  Applying them publishes the state under the root. A server starts from the root
  alone and serves only what was applied.
- A root URI holds a location and nothing else. Credentials come from the
  environment. They are never stored in a URI or in the cluster's state, and
  diagnostics hide anything that looks like a secret.
- All control files go through one storage layer. A reader sees a whole file or
  none. An update names the version it read and fails if the file has changed. A
  missing file is different from an unreadable one. Lists are sorted before
  anything acts on them.
- Object stores have no real directories and no atomic rename. Deleting a prefix
  is not atomic, so it runs only inside a step that can be repeated and recovered.
- The root is a meeting point. It does not keep two writers apart. The rule of one
  writer process per cluster still applies.
- Moving a live cluster to another root is a migration with writers stopped.
  Editing the URI is not enough.

## Rejected

- **Keep control files local while graphs are remote.** This keeps the two sources
  of truth, and a server still needs the configuration files.
- **Store the cluster's state in a different backend from its graphs.** Put off,
  because nothing needed it. It adds another set of credentials, failures and
  recovery steps.
- **Work out the cluster root from any graph URI.** A graph can stand alone. Opening
  it must not search storage for a cluster or quietly switch to another target.
