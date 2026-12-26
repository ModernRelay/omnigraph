# Operator configuration

Use profiles for service/organization access and targets for resource access. This is [target and credential protocol 2](../install.md#verify), with YAML `version: 1`.
The operator file is `~/.omnigraph/config.yaml`, or `config.yaml` under
`OMNIGRAPH_HOME`. `--operator-config FILE` replaces it for one invocation;
files are never merged or discovered by searching parent directories.
`--config DIR` remains deployment source, not operator configuration.

Operator YAML and its parent may be read-only; authentication keeps mutable state in
writable `OMNIGRAPH_HOME` (normally `~/.omnigraph`). Explicit configuration edits
require writable YAML. Moving the file does not automatically transfer saved credentials.

## Configure destinations

```yaml
version: 1
profiles:
  work:
    api: https://platform.omnigraph.dev
    organization_id: org_example
    auth: {provider: omnigraph}
targets:
  production:
    kind: managed
    profile: work
    cluster_id: cluster_example
    cluster_incarnation: incarnation_example
    endpoint: https://cluster.example.com
    default_graph: knowledge
  standalone:
    kind: server
    endpoint: https://graph.example.com
    auth: {provider: token, source: {store: {}}}
  scratch:
    kind: direct
    scope: graph
    uri: file:///srv/graphs/scratch.omni
defaults:
  output: table
```

A profile requires `api`, `organization_id` and one `auth` provider object. Each profile represents one
identity; use separate profiles for different people or automation identities, even within the same
organization. A managed target references that profile and pins `cluster_id` and `cluster_incarnation`. Its
optional `endpoint` is required for data operations; without it the registration is control-only. Server
targets own `endpoint` and one `auth` provider directly. Use separate server targets
for different identities, even when their endpoints match. Direct targets have `scope: graph` or `scope: root` and an
absolute local `file://` URI without remote authority, query or fragment. A root may declare `default_graph`;
a direct graph may not.

Names match `[A-Za-z][A-Za-z0-9_.-]*` and are case-sensitive. The
[JSON Schema](operator-config.schema.json) describes the fields;
`omnigraph config validate` also checks references and cross-field constraints.
The whole document must be valid, including unselected entries. Duplicate keys, YAML tags, anchors, aliases, merge
keys and implicit null defaults refuse; on [compatibility](#compatibility), other versions and unknown fields.

Organization IDs contain 1–128 ASCII letters, digits, underscores or hyphens;
so do cluster IDs and incarnations.
Graph IDs use the server's rule: 1–64 ASCII letters, digits or hyphens, excluding
`policies`, `healthz`, `openapi` and `graphs`; a graph `cluster.yaml` declares must also start with a letter
([cluster configuration](../clusters/config.md)). Served targets additionally accept the system scope `og_catalog`;
direct-root targets do not. Validation checks these rules for defaults and alias graph selectors before any network or credential access.
There is no interpolation, include or inheritance. The input limit is 1 MiB.
Relative token and CA paths resolve beside the selected operator file.
Credential, helper and CA availability are checked only for selected operations.

## Selection and defaults

| Selection | Precedence and boundary |
|---|---|
| Account operations | `--profile NAME`, then `defaults.profile` |
| Resource operations | `--target NAME`, then `defaults.target` |
| Managed authentication | The selected profile's single `auth` provider |
| Standalone authentication | The selected server target's single `auth` provider |
| Graph | `--graph ID`, then target `default_graph`; otherwise graph-scoped operations refuse |
| Read output | Explicit `--format`, then `defaults.output`, then `table`; `--json` selects JSON where offered. `toon` encodes the same read document as `json` |

Profile and target selectors are mutually exclusive; their defaults never infer each other. Managed targets
always use their pinned `profile`; neither `defaults.profile` nor a global `--profile` can override that
binding. Every selected owner has exactly one authentication provider. There is no last-used identity or
implicit single-profile selection. A direct graph rejects a separate graph selector. Discovery never selects
the first graph. Graph IDs are exact API identifiers, not display-name lookups; cluster incarnation pinning
does not protect against recreation of a graph with the same ID.

Inline targets are local paths or `file://` URIs, such as `--target ./graph.omni`,
and an [S3 cluster root](../operations/s3-cluster-roots.md) for deployment,
recovery and maintenance commands. Bare names select registered targets. Remote endpoints
must be registered. `init ./graph.omni --schema schema.pg` keeps its local shorthand.
Defaults and aliases require registered names. Registered destinations have no environment overrides.

`defaults.output` accepts only `table`, `json`, `jsonl`, `csv`, `kv`, or `toon` and
applies to supported read-result formatting. Action receipts retain their own
contracts. Unsupported formats refuse. Diagnostics go to stderr, results to stdout.

## Authentication providers

Each profile or server target chooses one provider:

| Access method | `auth` value |
|---|---|
| Managed device login | `{provider: omnigraph}` |
| Stored token | `{provider: token, source: {store: {}}}` |
| Environment token | `{provider: token, source: {env: OG_SERVICE_TOKEN}}` |
| Mounted token | `{provider: token, source: {file: /var/run/omnigraph/token}}` |
| Credential helper | `{provider: exec, command: [/usr/local/bin/credential-helper, get], timeout: 30s}` |
| Managed OAuth client credentials | `{provider: oauth_client_credentials, token_endpoint: https://auth.example.com/oauth2/token, client_id: client_example, client_secret: {env: OG_CLIENT_SECRET}}` |
| Explicit anonymous server | `{provider: anonymous}` |

`omnigraph` and `oauth_client_credentials` are managed-only; `anonymous` is
standalone-only. Names grant no privileges, and token/exec sources do not qualify
arbitrary workload federation.

Token profiles declare exactly one source. `store` uses secure local custody;
`env` reads only the named variable; `file` reads one bounded regular-file
snapshot, allowing symlink-based atomic rotation. Missing or empty sources fail
without fallback. Environment names match `[A-Za-z_][A-Za-z0-9_]*`; there is no
shell expansion. Omnigraph never writes or removes externally owned token files.
Tokens are bounded to 64 KiB and must be valid bearer tokens. Stdin/file input
may remove one terminal LF or CRLF; environment values must contain only the
token. Installation does not verify server acceptance or establish the principal
of an opaque standalone token. A new invocation can observe source rotation.

Exec uses an absolute executable path and argv, never a shell. Timeout is `1s`–`120s`, default `30s`; stdout and
stderr are each bounded to 64 KiB. The helper receives one version-1 JSON request on stdin with purpose, endpoint,
`interactive: false` and, where they apply, `audience`, `organization_id`, `cluster_id` and `cluster_incarnation`. It must exit nonzero
on failure and must not write a credential to stderr. On success it returns one object with `version: 1`, `credential: {type: bearer, token: ...}` and optional RFC 3339 `expires_at`. Unknown fields, expired results and
unsupported types refuse.
Expiry is rechecked before authenticated dispatch, including after discovery. Renewal can precede submission but never
replay a mutation. Managed control and data credentials have independent expiry times. Without expiry the result is
not cached across invocations. Timeout terminates the helper process group; stderr is not echoed in routine errors.
Output cannot change routing or prove identity. Helpers inherit the process environment and are trusted programs, not
sandboxed plugins. Inspection and validation never execute them.

The exec adapter currently requires Unix process-group support; other platforms
refuse it rather than launch a helper without bounded cancellation.

Never put tokens, refresh tokens or private keys in YAML. Persistent login fails
if secure custody is unavailable; there is no plaintext fallback. Resource
commands never start interactive login. Managed access exchanges the selected
profile credential for a cluster-bound data credential; control and refresh
tokens never go to the graph endpoint. Service and graph policy still authorize
operations independently of credential acquisition.

For managed resource commands and managed-target credential export, env/file/exec/OAuth
profiles keep exchanged credentials in invocation memory. Human profiles, stored
tokens and existing providers' explicit `cluster token` require secure storage.
OAuth always uses invocation memory ([workload setup](managed-team.md#configure-an-unattended-workload-profile)); store failure never changes custody.

## Login and registration

```bash
omnigraph login --create-profile work
omnigraph login --api https://control.example.com --create-profile private
omnigraph login --profile work
omnigraph cluster list --profile work --json
omnigraph target add production --profile work --cluster CLUSTER_ID
omnigraph target inspect production --resolved --json
omnigraph target refresh production
```

`login --create-profile NAME` authenticates and verifies the organization before
creating a profile. Existing names refuse; routing defaults stay unchanged.
Only creation accepts `--api URL` (default `https://platform.omnigraph.dev`)
and `--organization ID`; without it, a person in several organizations [chooses one](login.md#choose-the-organization).
`login --profile NAME` signs in to an existing profile. Bare `login` uses
`defaults.profile`; without a selection it explains how to select or create one.
Neither form implicitly creates a profile or selects the only configured entry.
Login/logout require `provider: omnigraph`, directly or via a managed target's pinned
profile. Static tokens use `credentials`. A refused sign-in [names the check that failed](login.md#when-a-sign-in-is-refused).

Target registration uses authenticated discovery to save exact cluster identity
and its service-attested endpoint, if available. It creates no remote cluster.
Refresh verifies the same incarnation before changing the route pin; a missing
endpoint preserves the old pin and reports `endpoint_available: false`.
Normal requests never adopt changed endpoints or follow redirects.

`target list` shows each destination, its managed profile, and the default marker. `target list`,
`target inspect NAME [--resolved]` and `config validate` are offline, with optional `--json`. `target add NAME`
without `--cluster` reads a complete target JSON object from piped stdin (64 KiB limit); terminal or empty input
produces setup guidance. Managed add uses `--profile` or `defaults.profile`. `target remove NAME` preserves
credentials and journals; references must remain valid. Add/remove never switch defaults. Discovery-backed add and
refresh contact the service. Resolved inspection expands the profile and provider; identity is unknown and transport
availability is not checked.

Logout clears local session and derived credentials and reports whether remote
revocation was confirmed; independently valid data tokens may remain usable.
Preserve unresolved operation evidence across logout and configuration changes.

To deliberately replace a profile's principal, confirm the **new** principal ID:

```bash
omnigraph login --profile work --replace-principal PRINCIPAL_ID
```

Replacement requires an existing profile or managed target and a newly verified
principal matching the supplied ID. It refuses `--create-profile`, `--api` and
`--organization`, invalidates the credential generation and clears derived data
credentials without rerouting existing operations.

## What you may do at a target

```bash
omnigraph access --target standalone --graph knowledge --branch main --json
```

`access` reports your actor and permissions for direct, server and managed graphs.
Use `--branch` for branch permissions and `--target-branch` for create/merge
permissions. The report also says whether the graph's policy protects each
branch you name. JSON uses `protocol: 2` and `actor_id`; see
[access semantics](../operations/policy.md#learn-your-access) and [JSON protocols](../install.md#verify).

## Rename registrations and profiles

```bash
omnigraph config rename-profile work company
omnigraph config rename-target production live
# After an interrupted rename, select the same operator file:
omnigraph config recover-rename --operator-config /path/to/config.yaml
```

These local commands preserve credential binding IDs. Profile renames update managed references and the
profile default; target renames update aliases and the target default.
Destination-name or retained-custody collisions refuse. Use these commands instead
of manually renaming YAML keys, which does not move custody.

An interrupted rename blocks normal config use until `config recover-rename` finishes it. Conflicting
subsequent edits refuse recovery and preserve the journal for review. Renames and rename recovery have human
output only, with no `--json`.

## Manage credentials

```bash
printf '%s\n' "$SERVER_TOKEN" | omnigraph credentials set --target standalone --stdin
omnigraph credentials status --target standalone --json
omnigraph credentials remove --target standalone
# Pipe export directly to the intended consumer, never to a file.
omnigraph credentials export --target standalone | consumer
```

Credentials require one explicit owner selector; defaults do not apply.
Managed credentials use `--profile NAME`:

```bash
omnigraph credentials status --profile work --json
printf '%s\n' "$CONTROL_TOKEN" | omnigraph credentials set --profile automation --stdin
```

Standalone credentials use `--target NAME`; managed-target export
uses its pinned profile. Managed set/status/remove require `--profile`.
Direct targets have no HTTP credentials. Set/remove require `token` with
`source: {store: {}}`; set requires `--stdin`, plus `--replace` for existing entries.
Neither edits YAML. Remove is local and idempotent, not remote revocation.

Status performs no network request, refresh, login or helper execution. It reports source availability and
locally known metadata, never values. Secure-store availability and identity are reported as unknown without
prompting or reading secrets. File status does not read contents. Availability is not validity.

Export currently requires a Unix FIFO pipe, refusing other platforms, terminals and regular files before
acquisition. Success writes only a bearer access token and newline, ignoring
output defaults. It may refresh or invoke the selected helper but never starts
interactive login. `--profile` exports control access; a managed `--target`
exports only exchanged cluster data access. Anonymous and refresh credentials
cannot be exported. The receiving process can copy or disclose the token.

## Transport and capability boundaries

Remote endpoints require HTTPS. The only HTTP exception is an explicitly
anonymous loopback standalone server. Optional `transport` belongs independently
to a profile's API or target's data endpoint; it is not inherited.
API/endpoint URLs may include a base-path prefix, which stays inside the
credential scope. Userinfo, queries, fragments, traversal and ambiguous encoded
separators refuse. TLS verifies certificates and hostnames with system roots by default.
`tls.ca: {mode: append, file: company-ca.pem}` adds a PEM CA bundle;
`mode: replace` replaces destination roots. There is no insecure mode.

Proxy defaults to `{mode: direct}`, ignoring ambient proxy variables.
`{mode: url, url: http://proxy.example.com:8080}` selects a proxy explicitly; `{mode: environment}` opts into captured variables. HTTPS
uses `https_proxy`/`HTTPS_PROXY`; loopback HTTP uses lowercase `http_proxy` only. Conflicting spellings refuse.
`no_proxy`/`NO_PROXY` supports `*`, exact hosts/IPs and leading-dot DNS suffixes with optional ports; CIDR is
unsupported. Empty proxy values mean direct; bracket IPv6 literals in bypass entries. `ALL_PROXY` is unsupported.
Proxy URLs accept only HTTP/HTTPS and forbid credentials, non-root paths, queries and fragments. Version 1 rejects
custom destination CA plus HTTPS proxy. HTTP CONNECT proxies support custom destination CAs. Identity-provider traffic
does not inherit API transport settings.

Standalone requests stay within the selected endpoint prefix. Requests cannot
borrow credentials from, or carry the parent's token into, a more-specific
registered endpoint. Targets at the same root do not override the selected
owner. These boundaries are captured for the invocation.

Version 1 does not support other cloud-direct targets, catalogue targets, Unix sockets, mTLS, tunnels or arbitrary
private identity-provider transport. Server storage and deployment retain separate contracts. This rewrite does not
qualify BYOC private routes or workload federation. Managed and standalone targets share served graph operations
subject to capabilities and policy; maintenance, schema changes and direct-root administration keep their storage
restrictions. Remote failures never trigger direct storage fallback. The old standalone `--target og_catalog`
shorthand is not a built-in target; catalogue reads through a registered server still use `--graph og_catalog`.

## Read aliases

An alias has `target`, `query`, optional `params`, and required explicit `graph` for multi-graph targets. A direct-graph
alias must omit `graph`, but execution still refuses because the stored-query registry is served-only. Aliases never
inherit `default_graph`, contain source code or mutate data. Caller target/graph overrides refuse. Aliases use their
target's authentication; managed aliases keep the target's pinned profile. `--params` and `--params-file` must contain a
JSON object. Its fields shallowly replace defaults as typed values, never source interpolation. Arrays, scalars and null
are refused. Alias `args`/`format` fields and positional arguments are unsupported.

## Compatibility

`version` is the file's compatibility contract; the `omnigraph-config` crate is its one reader. A reader refuses a
`version` it does not read before any other rule, naming the one it reads, and ignores unknown fields at any depth. A
change an older reader must understand (a new target kind, provider or meaning) changes `version`; a field it can skip
does not. Every rule of the file is the reader's, so the CLI and Studio accept the same files: graph ids by the server's
rule (`og_catalog` too for a served target's `default_graph` or an alias's `graph`), control-plane ids
(`organization_id`, `cluster_id`, `cluster_incarnation`: 1–128 ASCII letters, digits, `_` or `-`) and a
client-credentials grant. `config validate` names each unknown field and refuses, as does every command that rewrites
the file (`target add/refresh/remove`, `login --create-profile`, `config rename-*`, M2M application profiles) before it
signs in, sends a request or changes anything, and a target piped to `target add`, which also refuses a repeated key.
Update the CLI or remove the fields. Retired fields always refuse: `operator`, `connections`, `servers`,
`target_config_version`, `defaults.connection`, a profile's or target's `default_auth`, a target's `credential` and
`connection`, an alias's `args` and `format`.

## Upgrade from the old format

**Everyone with saved version 1 credential bindings needs a fresh operator home.** Omnigraph 0.18.1
saved these on first use even for server tokens from environment variables. The CLI now requires
version 2 bindings under `$OMNIGRAPH_HOME/auth-state/`. The YAML still uses `version: 1`.
`config validate` can succeed even when credential resolution refuses the saved bindings.

Keep the original home, configuration, credentials, keys and journals together. Use the original CLI
to finish renames and verify uncertain writes with the original principal. For managed operations,
check `cluster operation ID --profile NAME` or recover the original idempotency key. If the outcome
is unclear, stop. Never discard evidence, switch homes or submit a new request to bypass uncertainty.

The current CLI does not import old folder contexts or lifecycle journals. An earlier
`config recover-operations` could leave files in the project and original operator home.

- `legacy_lifecycle_custody` blocks submissions even with an explicit key. After verifying the final
  outcome of each request, move the corresponding `.omnigraph/pending-lifecycle.json`,
  `.omnigraph/last-lifecycle.json` or `.omnigraph/pending-lifecycle.json.retired` intact to a private
  archive outside the project. A retired request can still be pending in another home. Leave
  `.omnigraph/target-custody-migrated.json` in place. It does not prove the operation finished.
- Keep `.omnigraph/last-lifecycle.json.retired` and `$OMNIGRAPH_HOME/lifecycle/<account-hash>/legacy-accepted.json`
  intact. If either is present, `cluster create`, `cluster delete` and `cluster undo-delete` require
  `--idempotency-key`. Use the original key for an exact retry and a new key only for a distinct request.

Set `OMNIGRAPH_HOME` to an unused private directory, for example `export OMNIGRAPH_HOME="$HOME/.omnigraph-current"`.
Copy only the operator YAML to `$OMNIGRAPH_HOME/config.yaml` and check its paths. Alternatively, pass
`--operator-config FILE` if that file has no adjacent `.bindings.json`. Run `omnigraph config validate`.
For managed sign-in run `omnigraph login --profile NAME`. For stored server tokens use
`omnigraph credentials set --target NAME --stdin`. Restore external token sources or helpers.
Check the target and [credential status](#manage-credentials) before issuing writes.
