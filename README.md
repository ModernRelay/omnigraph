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

Omnigraph is engineered for the new workload introduced by long-horizon agents: multiple agents sharing a typed world model to continuously retrieve and update context and coordinate work. Agents and UIs can become thin stateless consumers of durable state.

Omnigraph Cloud is in private preview: [join the waitlist](https://www.omnigraph.dev/cloud?utm_source=github&utm_medium=readme&utm_campaign=cloud-waitlist).

Join the [Omnigraph Slack community](https://join.slack.com/t/omnigraphworkspace/shared_invite/zt-3wfpglyxj-lHvJGhuySPfqLtN35uJZNw) to ask questions, share feedback, and follow development.

## Capabilities

| Capability | What it gives you |
|---|---|
| **Typed ontology** | Agents share one enforceable model of the domain. `.pg` schemas declare node and edge types, keys and constraints, and the engine enforces them on every write. |
| **Multimodal retrieval** | Agents assemble high-precision & recall context in one query: graph traversal + vector ANN + full-text + Reciprocal Rank Fusion in **one** runtime, with filtering. |
| **Branching** | Agents propose reviewable changes instead of writing to main: a branch per agent or task, three-way merge, time travel across the whole graph. |
| **Declared as code** | A `cluster.yaml` declares graphs, schemas, stored queries, embedding providers and policies. `cluster plan` previews, `cluster apply` converges, Terraform-style. |
| **Security as code** | Cedar policy enforced **server-side on every mutation**, per graph or server-wide; bearer auth, server-resolved actors, audit tracking. |
| **Object-storage native, open format** | Decoupled storage and compute. Store graphs on local disk or S3-compatible storage: RustFS / MinIO, AWS S3 / R2, or Azure preview. Graph data uses open, versioned [Lance](https://github.com/lance-format/lance), including Blob values. |

## What you can build

| Use case | What it's for |
|---|---|
| **Company brain** | Org knowledge unified into one graph every agent can query |
| **Agentic memory** | Durable, versioned memory: a branch per agent or per task, merged on review |
| **Context graph** | Decision traces and codified tribal knowledge for retrieval |
| **Dev graph** | Issues & dependency model that coding agents read and write |
| **R&D / ML data layer** | Experiments and trials written into branches, versioned for training & eval |

## Install

```bash
curl -fsSL https://raw.githubusercontent.com/ModernRelay/omnigraph/main/scripts/install.sh | bash
```

This installs `omnigraph` (CLI) and `omnigraph-server` into `~/.local/bin` from
published release binaries. Or with Homebrew:

```bash
brew tap ModernRelay/tap
brew install ModernRelay/tap/omnigraph
```

## Studio

[Omnigraph Studio](https://www.omnigraph.dev/studio?utm_source=github&utm_medium=readme&utm_campaign=studio) is the desktop app for your graphs. Browse each type as
a table, follow relationships on a canvas, write queries with the compiler's
errors as you type, and review what a branch changes before you merge it. It is
a native Rust app on GPUI, the framework behind Zed, for macOS, Windows and Linux.

<a href="https://www.omnigraph.dev/studio?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=studio"><img alt="Omnigraph Studio showing what a branch adds, changes and removes, inline in a table" src="https://www.omnigraph.dev/studio/studio-demo-poster.jpg" width="800"></a>

Open a graph of one of your server or managed targets in Studio:

```bash
omnigraph studio --target <target> --graph <graph>
```

[Download Studio](https://www.omnigraph.dev/studio?utm_source=github&utm_medium=readme&utm_campaign=studio) or read [its source](https://github.com/ModernRelay/omnigraph-studio).

## Set it up with an AI agent

Omnigraph is built to be run by coding agents. Two ways in:

**Teach your agent the playbook.** The `omnigraph` binary carries the
[**`omnigraph` agent skill**](skills/omnigraph) written for it: the operational
playbook covering cluster mode, the two config surfaces, schema evolution, query
linting, data writes, branches, Cedar policy, and the common gotchas. Export it
where your agent loads skills, so the skill always matches the installed CLI:

```bash
omnigraph skill export ~/.claude/skills/omnigraph --force
```

With an older CLI that has no `skill` command, or none installed,
`npx skills add ModernRelay/omnigraph@omnigraph` installs the copy on the
default branch instead.

**Or have an agent set it up from scratch.** Paste this into Claude Code,
Codex, or any agent that can read a URL and run a shell command:

```text
Read https://github.com/ModernRelay/omnigraph/blob/main/skills/omnigraph/references/onboarding.md and follow it to set up Omnigraph for me.
```

The agent installs the CLI, asks what the graph is for, builds and queries a
small local graph, and then points to the cookbooks, a cluster or Omnigraph
Cloud.

For ready-to-run graphs with real seed data (company brain, VC operating system,
pharma & industry intel),
[`ModernRelay/omnigraph-cookbooks`](https://github.com/ModernRelay/omnigraph-cookbooks)
is the fastest way to see Omnigraph shaped to a real domain.

## Deploy

A **cluster** declares graphs, schemas, stored queries, and policies in a
configuration bundle. `cluster plan` previews changes and `cluster apply`
submits them to the selected destination. The cluster-only HTTP server exposes
graphs at `/graphs/{id}/…` and activates applied changes without a restart.

Keep desired configuration separate from its destination:

```
company-brain/
├── cluster.yaml
├── people.pg          # schema for the "knowledge" graph
├── queries/           # stored queries: the .gq files ARE the declaration
│   └── people.gq
├── cluster.policy.yaml # deployment permissions
└── graph.policy.yaml   # graph permissions
```

```yaml
# cluster.yaml
version: 1
metadata:
  name: company-brain
graphs:
  knowledge:
    schema: people.pg
    queries: queries/                          # every `query <name>` in queries/*.gq registers
policies:
  cluster-access:
    file: cluster.policy.yaml
    applies_to: [cluster]
  graph-access:
    file: graph.policy.yaml
    applies_to: [knowledge]
```

For first boot, follow the [cluster guide](docs/user/clusters/index.md#bootstrap-a-cluster),
including writer ownership transfer and authentication. The
[deployment guide](docs/user/deployment.md) covers containers and object stores;
Azure writers require its admission wrapper.

To try a hosted server without setting up storage, a community
[Railway template](https://railway.com/deploy/omnigraph) runs the published
`omnigraph-server` image with a local cluster on a volume and a generated
bearer token for an operator actor; deploy graphs to it with `cluster apply`.

The applied cluster policy must grant the authenticated operator `config_manage`.
Schema changes also require `read` and `schema_apply` on the affected graphs.
With those grants and a server target named `production`, deploy local edits:

```bash
omnigraph cluster validate --config ./company-brain
omnigraph cluster plan --target production --config ./company-brain
omnigraph cluster apply --target production --config ./company-brain
```

`--config` names the source bundle; `--target` names the destination. Omitting
`storage` from the bundle uses the selected destination's root. If present,
`storage` must match that root; it never selects or redirects the target.
Apply prints a deployment ID. If delivery is interrupted, inspect that ID
before submitting again; see [deployment recovery](docs/user/clusters/index.md).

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

- **Engine-wide enforcement:** every write path goes through the same Cedar gate, so the HTTP server, the CLI, and the embedded SDK obey identical rules.
- **Declared in the cluster:** a policy bundle is bound to graphs (or the whole server) via `policies:` → `applies_to`.
- **Scoped:** rules apply per graph, per branch, or server-wide.
- **Static server credentials:** static bearer tokens are hashed at startup and compared in constant time.
- **Forge-proof identity:** the actor is resolved server-side from the token; clients can't set it.

See the [policy guide](docs/user/operations/policy.md).

## Clients & SDKs

| Client | Use it for | Where |
|---|---|---|
| **TypeScript SDK** | typed access from Node / TS | [`@modernrelay/omnigraph`](https://www.npmjs.com/package/@modernrelay/omnigraph) · [source](https://github.com/ModernRelay/omnigraph-ts) |
| **Python SDK** | async typed access from Python | [`omnigraph`](https://pypi.org/project/omnigraph/) · [source](https://github.com/ModernRelay/omnigraph-python) |
| **Built-in MCP** | connect an agent to the server's `/mcp`, directly or through `omnigraph mcp --target NAME` | [MCP guide](docs/user/operations/mcp.md) |
| **Omnigraph Studio** | browse, query and review a graph in a desktop app | [download](https://www.omnigraph.dev/studio?utm_source=github&utm_medium=readme&utm_campaign=studio) · [source](https://github.com/ModernRelay/omnigraph-studio) |
| **HTTP / OpenAPI** | use the wire contract from any language | [HTTP guide](docs/user/operations/server.md) · [OpenAPI](openapi.json) |

Match the client's HTTP contract to the server's. The 0.14 server requires
contract `0.14`; see [client availability](docs/user/install.md#client-compatibility)
before selecting an npm or PyPI package.

## Docs

- [0.18.0 highlights and upgrade steps](docs/releases/v0.18.0-overview.md) · [User guide](docs/user/index.md)
- [Cluster guide](docs/user/clusters/index.md) · [Deployment guide](docs/user/deployment.md) · [CLI reference](docs/user/cli/reference.md)
- [Schema](docs/user/schema/index.md) · [Queries](docs/user/queries/index.md) · [Search](docs/user/search/index.md) · [Policy](docs/user/operations/policy.md)

## Build and test

```bash
cargo build --workspace --locked
cargo test --workspace --exclude omnigraph-gqt --exclude omnigraph-gqt-served --exclude omnigraph-dst --locked \
  --features omnigraph-engine/failpoints,omnigraph-cluster/failpoints
```

Notes:

- Rust stable toolchain, edition 2024
- The GQT corpus (`cargo test -p omnigraph-gqt`) and the DST suite (`cargo test` from `crates/omnigraph-dst`, which supplies its process environment) run separately; a plain `cargo test --workspace` starts the DST binaries without that environment and they refuse. Commands and CI gates: [docs/dev/testing.md](docs/dev/testing.md)
- Full CI and some local test flows require `protobuf-compiler`
- S3 integration tests expect an S3-compatible endpoint such as RustFS

## Contributing

Please open an issue before sending large code changes — a maintainer triages
it, and the `accepted` label is the green light for a PR (see
[GOVERNANCE.md](GOVERNANCE.md)). Concrete problem statements are the fastest
way to collaborate on the roadmap.

## Community

Join the [Omnigraph Slack community](https://join.slack.com/t/omnigraphworkspace/shared_invite/zt-3wfpglyxj-lHvJGhuySPfqLtN35uJZNw)
to ask questions, share feedback, and follow development.
