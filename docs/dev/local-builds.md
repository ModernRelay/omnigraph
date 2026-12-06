# Local builds

Use the workspace Cargo aliases for repeated test runs. On macOS, seed each
new worktree from a warm build before invoking Cargo.

## One feature set

Cargo builds a separate copy of every crate whose features differ, so
alternating `cargo test -p omnigraph-engine` with the failpoint graph rebuilds
the engine and everything above it each time. The test aliases in
`.cargo/config.toml` all build the canonical CI graph from
[test ownership](test-ownership.md#commands), with `omnigraph-engine/failpoints` and
`omnigraph-cluster/failpoints`; `cargo dev-clippy` lints the default-feature
workspace, CI's first Clippy pass:

```bash
cargo dev-build-tests                      # compile every test binary, run nothing
cargo dev-test                             # the canonical workspace graph
cargo dev-nextest -E 'package(omnigraph-engine)'           # run a subset, no rebuild
cargo dev-nextest -E 'binary(=integration) & test(/^branching::/)'
cargo dev-clippy                           # default features; the failpoints pass is in ci.md's local checks
```

Narrow a run with a nextest filterset or a libtest name filter, not with `-p`:
a package selection resolves its own features, which is the rebuild these
aliases exist to avoid. `cargo dev-test` keeps doctests, which nextest does not
run. A plain `cargo test -p <crate>` still works and is the cheaper choice when
only that crate is built in this `target/`.

## Warm worktrees

On macOS, run the following command before the first build in a new
worktree. The Claude Code session-start hook runs it automatically.

```bash
sh scripts/seed-target.sh
```

The script clones the warm build using APFS copy-on-write, so the two
worktrees share disk blocks until a file changes. It skips an existing
`target/`, a missing source, and filesystems where it cannot clone on the
same APFS volume. To select a source explicitly, run:

```bash
OMNIGRAPH_WARM_TARGET=/path/to/warm/target sh scripts/seed-target.sh
```

By default, the script selects the most recently built `target/debug` among
other worktrees with matching ancestor Cargo configurations. A nested checkout
can inherit extra rustflags and produce different build fingerprints. Seed
from a worktree with the same configuration, features and toolchain. Use
`cargo dev-build-tests` to keep a source warm.

The clone preserves timestamps so Cargo can reuse registry dependencies and
rebuild workspace crates whose sources are newer. sccache can share registry
compilations across worktrees but uses the working directory in Rust cache
keys. Workspace crates in distinct worktrees compile separately.

## Shared sccache backend (optional)

A remote sccache backend shares compilations between machines and CI runners
whose checkout path, toolchain and flags match, such as cloud dev boxes that all
check out to the same path. To configure it, create an S3 or R2 bucket and
credentials scoped to it, then set the following environment variables:

```bash
export RUSTC_WRAPPER=sccache
export SCCACHE_BUCKET=<bucket>
export SCCACHE_REGION=auto                         # R2; an AWS region for S3
export SCCACHE_ENDPOINT=https://<account>.r2.cloudflarestorage.com   # R2 only
export SCCACHE_S3_KEY_PREFIX=omnigraph/
export AWS_ACCESS_KEY_ID=<key id>                   # from a secret store, never committed
export AWS_SECRET_ACCESS_KEY=<secret>
# Give read-only credentials to untrusted machines:
# export SCCACHE_S3_NO_CREDENTIALS=true             # anonymous reads of a public bucket
```

Restart the server after changing its configuration
(`sccache --stop-server`), and read hits with `sccache --show-stats`. sccache
caches compilations, not links: test executables and proc-macro crates always
link locally. CI uses the GitHub Actions backend instead
([ci.md](ci.md#full-correctness-graphs)).

## Linker

On Linux, `.cargo/config.toml` links through `scripts/cargo-linker.sh`, which
adds `-fuse-ld=mold` when `mold` is on `PATH` (GCC 12.1 or later, or clang)
and otherwise runs `cc` unchanged. Install it with the system package manager
(`apt-get install mold`). The linker is not part of a compile fingerprint, so
installing or removing mold relinks without recompiling. CI's test and lint jobs
install it; release builds do not, and link with the default `cc`. macOS uses
the system linker.
