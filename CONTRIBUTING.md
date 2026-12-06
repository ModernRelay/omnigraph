# Contributing

Start with an existing GitHub issue or use one of the forms below. Maintainers
triage reports, accept changes, and decide when a design needs an RFC.
[Governance](GOVERNANCE.md) describes those decisions.

## Start in the right place

| What you want to do | Where to start |
|---|---|
| Report incorrect results, a regression, or another bug | [Bug report](https://github.com/ModernRelay/omnigraph/issues/new?template=bug_report.yml) |
| Propose a capability, behavior change, or RFC amendment | [Feature or design proposal](https://github.com/ModernRelay/omnigraph/issues/new?template=feature_request.yml) |
| Implement a change | Open a PR against an accepted issue or accepted RFC. [Small corrections](#when-can-i-just-open-a-pr) can go straight to a PR. |
| Report a vulnerability | [Report it privately](SECURITY.md). |

If someone has already reported the problem, add your evidence to their issue.
If a maintainer marks it `needs-rfc`, use that same issue to track the design.
Implementation starts once the RFC has `status: accepted`. [RFC process](docs/rfcs/README.md)

### Bug reports

Include the actual and expected results, exact version (and commit for source
builds), execution path, and environment. Provide a minimal, complete
[GQT reproduction](crates/omnigraph-gqt/README.md) with setup and assertions.
Before filing, use `# issue: none` in the case header and a filename such as
`repro.gqt`.
If GQT cannot express the issue, explain why and provide exact alternative
steps and commands. Maintainers decide whether an exception is appropriate.
Running GQT before filing is optional because the runner requires a source
checkout. If you ran it, include the command and failure output.

### When can I just open a PR?

Open a PR directly for a small correction with no design impact, such as a
typo, documentation correction, dependency bump, or one-line CI fix. When the
impact is unclear, open an issue first. [Change sizes](GOVERNANCE.md#change-sizes)

## Development

Building requires the Rust stable toolchain and `protoc` (the Protocol Buffers
compiler — a build dependency of the storage substrate):

```bash
brew install protobuf                                  # macOS
sudo apt-get install -y protobuf-compiler libprotobuf-dev   # Debian/Ubuntu
```

Test the package you changed first. For example, to check an engine change
and run its indexed traversal tests:

```bash
cargo check -p omnigraph-engine --locked
cargo test -p omnigraph-engine --test integration traversal_indexed::
```

Before merging a substantial change, run the [workspace test gate](AGENTS.md#build-and-test).
GQT and deterministic simulations have separate commands and environments.
Use [test ownership](docs/dev/test-ownership.md#commands) to find them and the
tests for the component you changed.

### OpenAPI spec

When you change the server API, regenerate `openapi.json` from its Utoipa
annotations and commit it with the change. CI checks for drift.

```bash
OMNIGRAPH_UPDATE_OPENAPI=1 cargo test -p omnigraph-server --test integration openapi::openapi_spec_is_up_to_date
```

### Cargo features

If you change server authentication or AWS-specific code, test both the default
build and the optional AWS Secrets Manager backend.

```bash
cargo test -p omnigraph-server                  # default
cargo test -p omnigraph-server --features aws   # AWS enabled
```


## Pull Requests

- **Title the PR `type(scope)!: description`** ([Conventional
  Commits](https://www.conventionalcommits.org/en/v1.0.0/)). Every merge is a
  squash whose subject is the title, so the title is the line `git log` keeps.
  The `PR Title` check refuses anything else and re-runs when you edit the
  title:
  - `type` is one of `feat`, `fix`, `perf`, `refactor`, `docs`, `test`, `ci`,
    `build`, `revert`, `rfc`, `release`; there is no `chore`, say what kind
    of change it is.
  - `(scope)` is optional: lowercase names, commas between several
    (`refactor(blob,schema)!: …`).
  - `!` marks a breaking change; the change also carries a
    `changelog.d/<slug>.breaking.md` note.
  - a `feat`, `fix` or `perf` change adds a `changelog.d` note
    ([release notes](docs/dev/documentation.md#release-notes)); a maintainer
    adds the `skip-changelog` label when users can see nothing of it.
  - the description starts lowercase (a backtick or a digit is fine), has no
    trailing period, and the whole title stays within 100 characters.
  - an RFC PR is `rfc: <the RFC's subject>`, not `docs(rfc):`; RFC numbers
    stay out of titles (RFCs are named by date and slug). A revert is
    `revert: <what is undone>`; retitle GitHub's `Revert "…"` default.
  - examples: `feat(server): return exact merge publication receipts`,
    `fix(merge): decide fast_forward by the target's state`,
    `test(gq): cover inherited indexes after fast-forward`,
    `docs: fix a broken link in the upgrade guide`.
- **Link the backing `accepted` issue or accepted RFC** (`Closes #123`, or
  reference the RFC) — or mark the PR as trivial per the fast-lane.
- Keep changes focused; one logical change per PR.
- Include tests for behavior changes when practical.
- Update public docs when the user-facing surface changes.
- GitHub requests reviewers from `.github/CODEOWNERS` when a change touches an
  owned crate; the request is advisory, not a merge gate (see
  [docs/dev/branch-protection.md](docs/dev/branch-protection.md)).
- Merges into `main` go through the merge queue: click **Merge when ready**
  once the checks have reported (same page, Merge queue); queueing needs write
  access, so a fork author asks a maintainer to click it.

New to the codebase? Read [AGENTS.md](AGENTS.md) — the architecture map and the
always-on invariants every change is reviewed against.
