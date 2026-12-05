# Install

Install the CLI to work with a local graph or connect to a server. Once
`omnigraph version` runs in your terminal, continue with the [quickstart](quickstart.md).

## macOS and Linux

```bash
curl -fsSL https://raw.githubusercontent.com/ModernRelay/omnigraph/main/scripts/install.sh | bash
```

The installer downloads a release archive, verifies its SHA-256 checksum, and
installs the binaries in `~/.local/bin`. Add that directory to your `PATH`
if your shell cannot find `omnigraph`.

Prebuilt archives support Linux x86_64 and arm64, macOS arm64, and Windows
x86_64. The Linux archives need glibc 2.39 or newer, as on Ubuntu 24.04 and
Debian 13. Build from source on other platforms, including Intel macOS.

Homebrew is also supported:

```bash
brew tap ModernRelay/tap
brew install ModernRelay/tap/omnigraph
```

### macOS signing and Keychain access

macOS release binaries use EQTR INC’s Developer ID. When you upgrade from
an older ad hoc signed build, Keychain may ask you once to allow access to an
existing credential. Source and Nix builds use their own signing identities.

Apple checks notarization online. If macOS refuses a newly released binary
downloaded in a browser, Apple's notarization of that release may still be pending.

## Nix

The repository's flake builds the three release programs from source with the
pinned Rust toolchain, the same packages and features as the release archives,
on Linux x86_64 and arm64 and macOS arm64:

```bash
nix build github:ModernRelay/omnigraph
nix run github:ModernRelay/omnigraph -- version
```

Pin a commit or a release tag that carries the flake with
`github:ModernRelay/omnigraph/<ref>`. A build of a clean
checkout reports its commit; it reports no release channel.

## Windows

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -Command "iwr -UseBasicParsing https://raw.githubusercontent.com/ModernRelay/omnigraph/main/scripts/install.ps1 | iex"
```

The installer places the binaries in `%USERPROFILE%\.local\bin`. Add that directory
to your `PATH` if PowerShell cannot find `omnigraph`.

## Release channels

Both installers default to the latest stable release. If the stable archive is
missing for your platform (HTTP 404), they announce a fallback to edge.
Other download errors stop the install.

Use edge to try changes from `main` that have passed CI. The rolling `edge` tag
advances when a newer build is published. To install it, use one of these commands.

```bash
curl -fsSL https://raw.githubusercontent.com/ModernRelay/omnigraph/main/scripts/install.sh \
  | RELEASE_CHANNEL=edge bash
```

```powershell
iwr -UseBasicParsing https://raw.githubusercontent.com/ModernRelay/omnigraph/main/scripts/install.ps1 -OutFile install.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File .\install.ps1 -ReleaseChannel edge
```

Pin a build when installing it on multiple machines. Set `VERSION` on macOS or Linux,
or pass `-Version` on Windows. Use a stable tag such as `v0.18.0` or a dated edge
tag such as `edge-20261016-9c2b367`. To choose the install directory, set
`INSTALL_DIR` or pass `-InstallDir`. On macOS and Linux, set `ARCHIVE_SHA256` to
require a specific archive digest as well as its published checksum.

Before testing edge on existing data, read the build’s release description.
Compare its storage format and HTTP contract with your stable release.
Test on a copy or take a backup before writing a graph you may need to reopen
with an older binary. The newest edge build for each older storage format stays
available so you can export a graph that requires it. [Storage upgrades](operations/upgrade.md)

The Linux x86_64 [server image](deployment.md#container) uses the same dated edge tag.
Docker Hub serves public pulls at `modernrelay/omnigraph-server`. GHCR hosts
`ghcr.io/modernrelay/omnigraph-server` and may require authentication. The
`latest` image is stable. Pin the digest from the build summary to deploy the
same image on each host. [Verify its provenance](#verify)

Check `omnigraph version` when following documentation on `main`, which can
describe changes newer than your install. [Release notes](../releases/)

## Client compatibility

Upgrade the CLI and server together. For an HTTP integration, match the client
to the server’s `http-contract` value from `omnigraph-server --version`.
Omnigraph 0.18.0 uses HTTP contract `0.14`.

| Client | Install for HTTP contract `0.14` |
|---|---|
| TypeScript | `npm install @modernrelay/omnigraph@0.14.0` |
| TypeScript MCP package | `npm install @modernrelay/omnigraph-mcp@0.14.0` |
| Python | `pip install "omnigraph>=0.14,<0.15"` |

The CLI and the server’s [built-in MCP endpoint](operations/mcp.md) work
without an SDK. Refresh cached MCP tool schemas after upgrading the client.
[TypeScript SDK release](https://github.com/ModernRelay/omnigraph-ts/releases/tag/v0.14.0)
· [Python SDK](https://pypi.org/project/omnigraph/) · [Upgrading a 0.13 client](operations/upgrade-0.14.md)

## Build from source

Install the Rust stable toolchain and the Protocol Buffers compiler (`protoc`),
then:

```bash
RUSTFLAGS= cargo build --release --locked \
  -p omnigraph-cli \
  -p omnigraph-server \
  -p omnigraph-azure-admission
```

Setting `RUSTFLAGS` to an empty value for this build omits the workspace's test flags.

Or use the source installer:

```bash
curl -fsSL https://raw.githubusercontent.com/ModernRelay/omnigraph/main/scripts/install-source.sh | bash
```

## Installed programs

| Program | Use |
|---|---|
| `omnigraph` | Work with a graph or connect to a server. |
| `omnigraph-server` | Serve a cluster over HTTP. |
| `omnigraph-azure-admission` | Inspect and manage writer admission in the Azure reference deployment. |

The admission utility's `inspect`, `break`, and help commands are available on
Windows. Its child-supervision `run` mode is supported only by the Unix
deployment images used for the Azure reference topology.

## Verify

Compare the CLI and server versions before connecting them.

```bash
omnigraph version
omnigraph-server --version
```

For scripts, run `omnigraph version --json`. The stable 0.18.0 release reports the following values.

| Field | Value | When to use it |
|---|---|---|
| `http_contract` | `"0.14"` | Match the HTTP client and server. A running server also returns this value in the `Omnigraph-Http-Api` response header. |
| `internal_schema.writes` | `20` | Format used for **new** graphs. The 0.18 offline upgrade of an existing graph stops at v19. |
| `internal_schema.serves` | `[14, 20]` | Inclusive range the binary can open. Use `omnigraph snapshot --json` to see a graph’s own `internal_schema_version`. |
| `channel`, `commit` | `"stable"`, `"e888cf7024ae97d9ae9d429ee10569954f1886bf"` | Identify the installed build. Release archives report `stable` or `edge`. Other builds report a null channel, and the commit can also be null. |

Integrations that invoke the CLI can also match individual `protocols` fields.
In 0.18, `target` and `credential` are both 2 for [profiles and credentials](cli/targets.md).
`access` is 2 for the `actor_id` field in `access --json`, and `studio` is 1
for [Studio links](cli/studio.md#the-link). To check a running server, read
`version`, `source_version`, and `internal_schema_version` from `GET /healthz`.
[HTTP contract](operations/server.md#http-contract) · [Storage upgrades](operations/upgrade.md)

Release archives from v0.14.0 on, and every `edge-<date>-<commit>` build, carry
a build provenance attestation. When the GitHub CLI (2.49 or later) is installed
and signed in, both installers verify it after the checksum and refuse an
archive that fails; otherwise they say the provenance was not checked.
`VERIFY_ATTESTATION=require` refuses to install without the check,
`VERIFY_ATTESTATION=off` skips it. An explicitly requested `VERSION` older than
v0.14.0 has no attestation and installs with a warning. To check an archive
yourself:

```bash
gh attestation verify omnigraph-linux-x86_64.tar.gz --repo ModernRelay/omnigraph
```

The [container image](deployment.md#container) carries the same stamp from
v0.14.0, and its GHCR digest carries the attestation:

```bash
docker run --rm --entrypoint /usr/local/bin/omnigraph \
  modernrelay/omnigraph-server:<tag> version
gh attestation verify oci://ghcr.io/modernrelay/omnigraph-server:<tag> \
  --repo ModernRelay/omnigraph
```

Continue with the [quickstart](quickstart.md).
