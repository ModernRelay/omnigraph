<p align="center">
  <img alt="OMNIGRAPH" src="assets/omnigraph-wordmark.svg#gh-light-mode-only" width="420">
  <img alt="OMNIGRAPH" src="assets/omnigraph-wordmark-dark.svg#gh-dark-mode-only" width="420">
</p>

<p align="center">
  <strong>Object-storage native graph database with branching and typed ontology.</strong><br>
  <sub>Unified retrieval engine (vector/BM25/graph) · Git-style workflows · Open data format (Lance)</sub>
</p>

<p align="center">
  <a href="docs/user/quickstart.md">Quickstart</a> &nbsp;·&nbsp;
  <a href="docs/user/index.md">Docs</a> &nbsp;·&nbsp;
  <a href="https://github.com/ModernRelay/omnigraph-cookbooks">Cookbooks</a> &nbsp;·&nbsp;
  <a href="docs/user/cli/reference.md">CLI</a> &nbsp;·&nbsp;
  <a href="https://www.omnigraph.dev/studio?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=studio">Studio</a> &nbsp;·&nbsp;
  <a href="https://www.omnigraph.dev/llms.txt">llms.txt</a>
</p>

<p align="center">
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/license-MIT-1b1b1f?style=flat-square&labelColor=1b1b1f"></a>
  <a href="rust-toolchain.toml"><img alt="Rust" src="https://img.shields.io/badge/rust-stable-1b1b1f?style=flat-square&labelColor=1b1b1f"></a>
</p>

<hr>

Omnigraph lets agents and people query the same graph and review changes on a
branch before merging them. Each commit records a version of the whole graph.

Omnigraph Cloud is in private preview. [Join the waitlist](https://www.omnigraph.dev/cloud?utm_source=github&utm_medium=readme&utm_campaign=cloud-waitlist).

## Capabilities

| Feature | What you can do |
|---|---|
| Typed schema | Declare node and edge types, keys, and constraints in a `.pg` file. Omnigraph checks writes against that schema. |
| Search and traversal | Follow edges, filter rows, and combine vector and full-text rankings in one query. |
| Branches and history | Work on a branch, inspect a previous commit, and merge changes across the graph. |
| Cluster configuration | Declare graphs, schemas, stored queries, embedding providers, and policies in `cluster.yaml`. Preview changes with `cluster plan` and deploy them with `cluster apply`. |
| Authorization | Grant access to graphs and branches with Cedar policies. The server resolves the caller from its credentials. |
| Storage | Keep a graph on local disk or in object storage. Graph data uses versioned [Lance](https://github.com/lance-format/lance) datasets. See [supported backends](docs/user/concepts/storage.md#supported-graph-uris). |

## What you can build

The [cookbooks](https://github.com/ModernRelay/omnigraph-cookbooks) include runnable graphs with seed data for company knowledge, venture capital, and industry research.

## Install

```bash
curl -fsSL https://raw.githubusercontent.com/ModernRelay/omnigraph/main/scripts/install.sh | bash
```

This installs `omnigraph` (CLI) and `omnigraph-server` into `~/.local/bin` from
published release binaries. On macOS you can also use Homebrew.

```bash
brew tap ModernRelay/tap
brew install ModernRelay/tap/omnigraph
```

## Studio

Use Omnigraph Studio to browse graph data, follow relationships, write queries,
and review a branch before merging it.

<a href="https://www.omnigraph.dev/studio?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=studio"><img alt="Omnigraph Studio showing what a branch adds, changes and removes, inline in a table" src="https://www.omnigraph.dev/studio/studio-demo-poster.jpg" width="800"></a>

Open a graph on one of your server targets in Studio:

```bash
omnigraph studio --target <server> --graph <graph>
```

[Download Studio](https://www.omnigraph.dev/studio?utm_source=github&utm_medium=readme&utm_campaign=studio) or read [its source](https://github.com/ModernRelay/omnigraph-studio).

## Set it up with an AI agent

The CLI includes the [agent skill](skills/omnigraph) for its version. To install
it for Claude Code, run the following command. For another agent, use its
skills directory.

```bash
omnigraph skill export ~/.claude/skills/omnigraph --force
```

If your CLI lacks `skill export`, install the copy from the repository with
`npx skills add ModernRelay/omnigraph@omnigraph`.

To have an agent install the CLI and build a first local graph, give it this prompt.

```text
Read https://github.com/ModernRelay/omnigraph/blob/main/skills/omnigraph/references/onboarding.md and follow it to set up Omnigraph for me.
```

## Deploy

Keep schemas, stored queries, and policies alongside your `cluster.yaml`.
For a first deployment, follow [Bootstrap a cluster](docs/user/clusters/index.md#bootstrap-a-cluster)
to transfer writer ownership and configure authentication. For containers or
object stores, see the [deployment guide](docs/user/deployment.md).

To update a running cluster, select its registered server target. This example
uses a configuration directory named `company-brain` and a target named
`production`. The caller needs `config_manage`. Changing schemas or deleting
graphs also requires `read` and `schema_apply` on the affected graphs.

```bash
omnigraph cluster validate --config ./company-brain
omnigraph cluster plan --target production --config ./company-brain
omnigraph cluster apply --target production --config ./company-brain
```

Apply prints a deployment ID. If the response is lost, check that deployment
before submitting again. [Cluster configuration and recovery](docs/user/clusters/index.md)

## Query and mutate

Define a server target with `default_graph` and set `defaults.target` once in
`~/.omnigraph/config.yaml` ([configuration](docs/user/cli/index.md)), and the
everyday commands stay short. Stored queries and mutations run **by name**:

```bash
omnigraph query  search_docs --params '{"q":"AI safety"}'
omnigraph mutate add_person  --params '{"name":"Mina"}'
```

Branch, review and merge across the whole graph, so agents write in isolation:

```bash
omnigraph branch create --from main agent/ingest-42
omnigraph branch merge  agent/ingest-42 --into main
```

An **alias** is shorter still: bind a target, graph, and stored query to one
name, then `omnigraph alias triage` runs it. Data commands use `--target NAME`
for a configured server or managed resource, plus `--graph ID` when needed.
Use `--target ./graph.omni` for a standalone local graph. Control-plane login
and organization operations use `--profile`; see [operator configuration](docs/user/cli/targets.md).

## Security & governance

Declare Cedar policies in the cluster configuration and bind them to the server
or individual graphs. Policies can restrict access to a branch. The server
gets the caller’s identity from the bearer token. Direct CLI and embedded
writes also enforce any policy installed on the graph. [Policy guide](docs/user/operations/policy.md)

## Clients & SDKs

| Client | Use it for | Where |
|---|---|---|
| **TypeScript SDK** | typed access from Node / TS | [`@modernrelay/omnigraph`](https://www.npmjs.com/package/@modernrelay/omnigraph) · [source](https://github.com/ModernRelay/omnigraph-ts) |
| **Python SDK** | async typed access from Python | [`omnigraph`](https://pypi.org/project/omnigraph/) · [source](https://github.com/ModernRelay/omnigraph-python) |
| **Built-in MCP** | connect an agent to the server's `/mcp`, directly or through `omnigraph mcp --target NAME` | [MCP guide](docs/user/operations/mcp.md) |
| **Omnigraph Studio** | browse, query and review a graph in a desktop app | [download](https://www.omnigraph.dev/studio?utm_source=github&utm_medium=readme&utm_campaign=studio) · [source](https://github.com/ModernRelay/omnigraph-studio) |
| **HTTP / OpenAPI** | use the wire contract from any language | [HTTP guide](docs/user/operations/server.md) · [OpenAPI](openapi.json) |

Match the client to the HTTP contract reported by `omnigraph-server --version`.
The [client compatibility guide](docs/user/install.md#client-compatibility) lists the npm and PyPI packages.

## Docs

- [0.18.0 highlights and upgrade steps](docs/releases/v0.18.0-overview.md) · [User guide](docs/user/index.md)
- [Cluster guide](docs/user/clusters/index.md) · [Deployment guide](docs/user/deployment.md) · [CLI reference](docs/user/cli/reference.md)
- [Schema](docs/user/schema/index.md) · [Queries](docs/user/queries/index.md) · [Search](docs/user/search/index.md) · [Policy](docs/user/operations/policy.md)

## Build and test

Install Rust stable and the Protocol Buffers compiler (`protoc`), then run
`cargo build --workspace --locked`. The [testing guide](docs/dev/testing.md)
lists the workspace, GQT, and deterministic simulation commands.
[Local builds](docs/dev/local-builds.md) covers reuse of build artifacts.

## Contributing

Open an issue before starting a substantial change. A maintainer marks accepted
work with the `accepted` label. For bug reports, documentation corrections,
and pull requests, see [Contributing](CONTRIBUTING.md).

## Community

Join the [Omnigraph Slack community](https://join.slack.com/t/omnigraphworkspace/shared_invite/zt-3wfpglyxj-lHvJGhuySPfqLtN35uJZNw)
to ask questions, share feedback, and follow development.
