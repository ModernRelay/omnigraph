# Storage

One Omnigraph graph lives at one storage root. The root contains the graph's
schema, data, branches, and commit history. Treat it as a single unit: do not
edit files beneath it with storage-provider tools or write to its underlying
datasets directly.

## Supported graph URIs

| URI | Use |
|---|---|
| `/absolute/path/graph.omni` or `file:///absolute/path/graph.omni` | Local filesystem |
| `s3://bucket/prefix/graph.omni` | Amazon S3 or an S3-compatible service |
| `az://container/prefix/graph.omni` | Azure Blob Storage qualification preview |
| `gs://bucket/prefix/graph.omni` | Google Cloud Storage preview, embedded API only |

A local root is one directory, and every local spelling of it parses to the
same value: a path, a `file://` URI, a relative path and its absolute form.
Omnigraph hands storage the path (`/` between components on Windows) and
records a cluster's local root as its `file://` URI, percent-encoded as a URL
spells it: `file:///data/my%20cluster`, and on Windows `file:///C:/data/cluster`
or, for a share, `file://server/share/cluster`.

On Windows a root is written `C:\data\graph.omni`, `C:/data/graph.omni`,
`file:///C:/data/graph.omni` or `\\server\share\graph.omni`. Omnigraph never
keeps the `\\?\` prefix that `canonicalize` answers with: its `?` starts a URL
query to Lance. A path that only the `\\?\` form names is refused: one longer
than 260 characters, or holding a name Windows reserves (`CON`, `NUL`,
`COM1`, `CONIN$`, `COM¹`, ...), or ending in a dot or a space.

A root may not hold `?`, on any system. Lance reads a `?` in a dataset
location as the start of a URL query, so a branch would be written outside the
root. Omnigraph refuses such a root, a `file://` URI holding a query or a
fragment, and a path that is not UTF-8, before writing anything. Move the
directory to a path without `?`.

A root may hold `#`, `%`, spaces and non-ASCII characters. Every file of the
graph, its branches included, stays under the root, and a whole copy of the
root opens [at another location](../operations/move-a-root.md). Lance opens an empty directory at the percent-encoded spelling of
such a name (`h%23x` beside `h#x`); it never holds a file.

An `http://` or `https://` URL addresses an Omnigraph server; it is not a graph
storage URI. These are engine/server storage capabilities, not CLI target variants.
Operator version 1 permits only local direct targets. Register a server or managed
target to access remotely served graphs, including servers using cloud storage;
see [operator configuration](../cli/targets.md).

Azure support is a qualification preview: local Azurite validation and a live
managed-identity smoke deployment are complete, but the adversarial live-Azure
matrix is still pending. Every
mutation-capable Azure process must use the admission wrapper described in
[deployment](../deployment.md#azure-blob-preview).

## Consistency and history

Although a graph contains separate data for each node and edge type, Omnigraph
presents one graph-wide snapshot. A successful write makes all affected types
visible together. Readers never see half of a graph commit.

Renaming a type with `@rename_from` preserves its identity and history. Dropping
and later recreating a declaration starts a new lifetime, even when the public
name is reused.

`omnigraph optimize` rewrites physical layout without deleting history.
`omnigraph cleanup` is different: it permanently removes old storage versions,
which can make earlier commits unreadable. Review the retention policy and
backups before confirming it. Stop readers in other processes first. Embedded
cleanup protects active reads in the same process, including Blob readers. An unconfirmed cleanup echoes the policy but does not inspect candidates.

Cleanup reclaims table versions, not the graph's own catalog. Every graph
commit adds a version of the branch's catalog, and no command removes the
versions of a live branch, so its storage grows with the number of commits;
plan storage for it on write-heavy graphs. A deleted branch's catalog can be
collected by `cleanup` once nothing else depends on it.

## Local filesystem requirement

Local read-write graphs require filesystem hard-link support. Read-only access
can work without it, but initialization and writes fail loudly when the
filesystem cannot provide the required create-if-absent behavior. Use a native
local filesystem rather than a mount that emulates files incompletely.

## S3 configuration

Omnigraph uses the standard AWS credential chain. Common settings include:

- `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and optional
  `AWS_SESSION_TOKEN`;
- `AWS_REGION` or `AWS_DEFAULT_REGION`;
- `AWS_ENDPOINT_URL_S3` for an S3-compatible endpoint;
- `AWS_S3_FORCE_PATH_STYLE=true` when the endpoint requires path-style URLs;
- `AWS_ALLOW_HTTP=true` only for a trusted local development endpoint.

A graph's commit protocol relies on the store honouring conditional writes
(`If-None-Match` and `If-Match` on `PUT`), which the server requests on every
S3 binding. The project's S3 test suites run against RustFS; qualify any other
S3-compatible service before production. Google Cloud Storage's S3
interoperability endpoint is untested, and a store that ignores the conditions
can let two writers publish the same graph version; use a native `gs://` root
for Google Cloud Storage instead.

## Azure configuration

Azure roots use the strict form `az://<container>/<prefix>`. Credentials never
belong in the URI.

- `AZURE_STORAGE_ACCOUNT_NAME` selects the account.
- `AZURE_STORAGE_CLIENT_ID` optionally selects a user-assigned managed identity.
- `AZURE_STORAGE_ENDPOINT` selects a custom Blob endpoint.
- `AZURE_STORAGE_USE_EMULATOR=true` enables Azurite; use
  `AZURITE_BLOB_STORAGE_URL` to override its endpoint.

Azure Container Apps supplies its managed-identity endpoint variables at
runtime. Restart the process after changing storage-account, endpoint, or
identity selection.

## Google Cloud Storage configuration

Google Cloud Storage support is a preview. A `gs://` root works for a graph
opened by URI through the embedded Rust API (`Omnigraph::open`,
`Omnigraph::init`). Cluster storage roots, CLI targets and servers do not
accept `gs://` yet. CI runs `gs://` graphs against a simulated bucket that
checks writes the way Google Cloud Storage does, not against Google's service:
the real-bucket tests run only when an operator points them at a bucket, and
Lance's multipart uploads of large files have not been exercised there.

Roots use the strict form `gs://<bucket>/<prefix>`. Credentials never belong
in the URI. Omnigraph reads its Google configuration once per process from
`GOOGLE_*` environment variables and gives the same options to the client for
control objects and to Lance's client for datasets:

- `GOOGLE_SERVICE_ACCOUNT` (a key file path) or `GOOGLE_SERVICE_ACCOUNT_KEY`
  (the key itself) selects a service account.
- Otherwise `GOOGLE_APPLICATION_CREDENTIALS`, or the
  `gcloud auth application-default login` file, supplies Google's
  application-default credentials, and then the metadata server of the
  Compute Engine, GKE or Cloud Run instance.
- `GOOGLE_STORAGE_TOKEN` or `GOOGLE_BEARER_TOKEN` supplies a fixed access token.
- `GOOGLE_BASE_URL` and the `GOOGLE_`-prefixed client options (for example
  `GOOGLE_HTTP1_ONLY`) apply to both clients.

Opening a `gs://` root refuses an environment that names a Google option
without the `GOOGLE_` prefix, such as `SERVICE_ACCOUNT`, `BEARER_TOKEN`,
`BASE_URL` or `TIMEOUT`: Lance would read such a name and the control-object
client would not. It also refuses two spellings of one option with different
values. Restart the process after changing any captured variable. A workload
identity federation (`external_account`) credentials file is not supported;
use the metadata server or a service-account key.

The identity needs read, create, overwrite, delete and list on objects in the
bucket, for example `roles/storage.objectUser`. Every conditional write is
checked against the object generation (`x-goog-if-generation-match`), so
graph publication keeps the same single-winner guarantee as on S3. Google
limits writes to one object name to about one per second.

Running one writer process per graph remains the operator's responsibility.
An embedded program can fence other writers out of a branch with
`claim_branch_writer`, as on any backend; see
[writer epoch](../operations/troubleshooting.md#writer-epoch).

For deployment, server boot, and cloud-specific safety requirements, see
[Deployment](../deployment.md).

## Encryption at rest

The graph's data, history and Blob payloads are ordinary objects in the storage
root, and nothing encrypts them on the way. Encryption at rest is the storage's:
enable default bucket encryption (SSE-S3 or SSE-KMS) on S3, the service's
equivalent on other S3-compatible stores, Azure Storage service encryption, or
an encrypted volume for a local root. There is no field-level encryption; keep
secrets out of graph properties, or encrypt them before they are written.
