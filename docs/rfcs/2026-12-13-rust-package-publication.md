---
rfc: "2026-12-13-rust-package-publication"
title: "Rust package publication"
track: maintainer
status: draft
implementation: not-started
authors:
  - Codex
created: 2026-12-13
updated: 2026-12-13
discussion: null
supersedes: []
superseded_by: []
blocked_on:
  - Verify publish access to the compiler name and ownership arrangements for the config name.
  - Identify maintainers for Rust API compatibility and registry releases.
  - Make both archives independently testable outside the workspace.
---

# RFC: Rust package publication

## Summary

Keep [registry publication paused](../dev/versioning.md#registry-publication-status).
If we resume, publish only `omnigraph-compiler` and `omnigraph-config` from
a future stable release. Both have a consumer outside this workspace today.
Continue distributing the CLI and server as binaries and source. Leave the
engine and its implementation crates in the workspace.

Contract: keeps E6, E7 and the version boundary in [the contract](../dev/contract.md#boundary).
No change to graph operations, storage formats or HTTP admission.

## Motivation

[Studio](https://github.com/ModernRelay/omnigraph-studio/blob/ffd49ff4/Cargo.toml)
pins both libraries to the same Git tag. It needs local schema and query
analysis and the operator file reader. A Rust tool author should be able to
use either library without building the database. Studio already works from
Git, so we can wait until we can support both APIs.

Cargo requires every ordinary local dependency of a published crate to
[resolve on crates.io](https://doc.rust-lang.org/cargo/reference/specifying-dependencies.html#local-paths-in-published-crates).
A small public facade that depends on the engine would still require the
entire engine dependency tree.

| Entry point at [v0.18.1](https://github.com/ModernRelay/omnigraph/tree/v0.18.1) | Workspace packages required, including itself |
|---|---:|
| Compiler or config reader, separately | 1 |
| Engine | 8 |
| API types | 9 |
| Server | 14 |
| CLI | 15 |

These are transitive counts from `cargo metadata --locked --no-deps --format-version 1`.
Follow workspace path dependencies recursively, including build and optional
dependencies, excluding dev dependencies, and count each package once.
The [paused workflow](../../.github/workflows/publish-crates.yml) names 15
of 23 members. They include low-level storage and test seams that we need
to be able to change together.

## User and operational behavior

- Tool authors get the compiler and config reader at the matching stable
  release version. Pin both exactly when matching a server's language and
  operator file. Document which APIs are supported and check patch releases
  for incompatible changes. A breaking Rust API change waits for a minor
  release while the project is pre-1.0.
- Embedded users can pin a reviewed source tag. A current crates.io engine
  and a registry install of the CLI remain out of scope. Point operators to
  [supported installation channels](../user/install.md).
- Keep existing 0.8.0 versions available to their dependents. Leave
  `omnigraph-db` reserved. Do not reuse a historical package for a different
  product or backfill the intervening releases.

## Design

Use Cargo's `publish` field as the sole selection rule. Set `publish = false`
on every other member and explicitly name `["crates-io"]` for the two
libraries. Have CI reject an unspecified value or any registry candidate
with a workspace dependency outside dev dependencies. Derive the release
list from Cargo metadata. Review a future addition as a public API decision.

Replace the dormant ordered publish loop before lifting the pause. Keep the
audited tag and exact commit checks. Use a protected publishing environment
and narrowly scoped credentials. Fail on a missing credential, registry
error or unexpected existing artifact. For a partial run, verify the
checksum of each existing name and version against the original staged
archive before publishing the missing package. Announce the pair only
after both resolve in a fresh downstream build.

## Invariants

[Invariants 1, 10, 12 and 13](../dev/invariants.md) apply. Neither package
opens a graph, exposes a storage writer or changes authorization. Parsing
operator configuration grants no access. Neither depends on Lance. Package
selection lives in the Cargo manifests. Graph publication and index behavior
stay unchanged.

## Compatibility and reversibility

The [registry owner listing](https://crates.io/users/aaltshuler) associates
the historical names with an account. It does not establish usable publish
credentials. Verify access with that account and arrange a second maintainer
before release. Confirm availability of the new config name at publication.
If either gate fails, keep using Git. Stop future publication on a failed
compatibility check. A published version cannot be overwritten, so a bad
upload needs a corrected version and an assessment of affected consumers.

## Alternatives

- **Stay on Git indefinitely.** Lowest maintenance cost, and the fallback
  if no maintainer can own a stable Rust API. Consumers cannot publish a
  crates.io library that depends on those Git sources.
- **Publish only the compiler.** Enough for an editor that parses schemas.
  Studio would still need a second source for configuration.
- **Publish an embedded database or a Rust HTTP SDK.** The former commits
  us to at least eight packages. The latter could be independent but would
  need its own transport contract, tests and users. Neither serves Studio's
  two existing offline uses.

## Evidence and tests

On v0.18.1, all 502 compiler and 34 config library tests passed in the
workspace. Both crates passed `RUSTFLAGS= cargo package --locked -p NAME`
separately. A fresh external project using both unpacked archives offline
accepted a valid schema, query and operator file and rejected invalid
inputs for all three. Its dependency tree contained no engine or Lance.

The archives still have two test failures outside the repository. Reproduce
them by extracting the two `.crate` files into a fresh project's `vendor/`
directory and running `cargo test --locked` inside each extracted crate.

- The [compiler's legacy name check](../../crates/omnigraph-compiler/src/error.rs)
  walks two levels above the manifest and assumes the path starts with
  `crates/omnigraph-compiler`. It reports its own allowed alias as a
  violation and can scan unrelated source files. Move the repository scan
  to a workspace check. Keep the alias compatibility test in the crate.
- The [config schema tests](../../crates/omnigraph-config/src/schema_tests.rs)
  include the [operator schema](../user/cli/operator-config.schema.json)
  from outside the package, so the tests do not compile. Keep a single
  schema source. Check its agreement with the crate in the repository and
  test the reader against packaged fixtures in isolation.

Gate releases on both workspace and unpacked tests. Build documentation
with warnings denied. The v0.18.1 compiler has four redundant link targets
in `src/lint/mod.rs` under Rust 1.97.1. Review public API diffs, repeat the
external consumer check with no workspace configuration and check Studio
against the pair.
Test the release workflow with a missing credential, a simulated partial
upload and a mismatched checksum. Each unsafe case must stop publication.

## Rollout

1. Confirm ownership, maintainers and the supported API surface. Keep the
   Git pins and the workflow pause in place.
2. Land explicit Cargo selection, package documentation and the checks.
   Rehearse the release without uploads on an audited tag.
3. Approve the first upload separately. Verify both registry archives, docs.rs
   pages and a clean consumer before updating the installation guide and
   [registry status](../dev/versioning.md#registry-publication-status).
   Studio can switch in a separate, tested change.

## Unresolved questions

Will the maintainers commit to patch compatibility for both libraries?
If only one has a maintainer, keep the pair on Git until the scope is reviewed.

## Decision log

- 2026-12-13 — Proposed the two libraries used by Studio. Publication stays paused.
