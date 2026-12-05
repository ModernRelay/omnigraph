# Governance

Maintainers decide which changes land in Omnigraph. For issue reports, test
commands, and pull request instructions, see [Contributing](CONTRIBUTING.md).

## Roles

Omnigraph is maintained by EQTR, Inc.

- **Maintainers** — triage issues, accept or decline proposals and RFCs,
  review and merge PRs, and set direction. Final decision authority.
- **Contributors** — everyone else. Report bugs, propose features, author
  RFCs, and open pull requests.

The intake gates below govern contributions. The universal gates — review,
branch protection on `main`, and CI (see
[docs/dev/branch-protection.md](docs/dev/branch-protection.md)) — apply to
everyone, maintainers included.

## One channel in

**Issues are the only inbound channel.** Use the bug form for broken existing
functionality and the feature or design proposal form for new capabilities or
changes to intended behavior or architecture. Maintainers decide whether the
same issue needs an RFC; there is no separate RFC intake form.
GitHub Discussions are not used. The one exception is
security: report vulnerabilities privately per [SECURITY.md](SECURITY.md),
never as a public issue — a public security issue is closed on sight and
re-routed.

## Change sizes

The lane is set by **blast radius and design impact**, not line count.

- **S — trivial.** Clearly broken, small blast radius, no design impact.
  Open a PR directly; no issue required.
- **M — feature or fix.** A real change, consistent with the existing
  design. Path: **issue → `accepted` → PR**.
- **L — design.** Creates or changes a design: new user-facing surface
  (query/schema/CLI/HTTP), on-disk or wire formats, a new substrate
  dependency, anything irreversible, or anything touching an accepted RFC.
  Path: **issue → `accepted` → draft RFC → RFC `accepted` → code PRs**.

When the impact of a proposed correction is unclear, use size M. If a reviewer
moves a change to a larger size, they close the PR and direct the author to
the required issue or RFC.

## Issue lifecycle

Labels are the state machine; an issue has exactly one status label.

- `needs-triage` — default on arrival. No work should start.
- `accepted` — a maintainer agreed the change should exist; a code PR may
  follow for size M. Size L still requires an accepted RFC.
- `needs-rfc` — size L, accepted with the design outstanding. It replaces
  `accepted` while the RFC is drafted and reviewed; the issue returns to
  `accepted` only when the RFC's lifecycle becomes `accepted`.
- `blocked` — accepted, but waiting on something named in the thread.
- `declined` — closed, with a reason.

`accepted` precedes implementation effort — including the effort of writing
an RFC. Its purpose is that nobody invests before a maintainer has agreed the
change should exist. An accepted issue with no assignee is open to anyone.

## RFCs

The issue tracks discussion and implementation. The RFC file records the
decision. New filenames use `YYYY-MM-DD-kebab-title.md`. The [RFC guide](docs/rfcs/README.md)
covers filenames, statuses, and the template.

- **RFC lifecycle is explicit.** A draft may merge so review and evidence have
  one durable home; merge alone is not acceptance. Code starts only after a
  maintainer changes the RFC's frontmatter to `status: accepted`.
- **An accepted RFC sanctions its implementation PRs directly**: code PRs
  reference the RFC, and the RFC's issue is the umbrella that tracks them.
- **Amending an accepted RFC is itself a size-L change**: issue → `accepted`
  → amendment PR → accepted amendment → code. Discovering mid-implementation that the
  design is wrong is normal and welcome — stop, amend, then continue. A code
  PR that rewrites an accepted RFC on the way through is rejected regardless
  of the code's quality.

## Pull requests

### Draft vs ready

Use a draft to share unfinished work. Drafts need no backing issue or passing
checks, and reviewers can wait. Mark the PR ready when you want review and
can meet the requirements below.

### A ready PR must

- reference its `accepted` issue or an accepted RFC — or be size S;
- keep to one kind of content: an RFC PR touches only `docs/rfcs/`; a
  contributor code PR does not modify RFC documents (amend first, then code);
- be green on CI (build, `fmt`, `clippy`, tests, and the repo's drift
  checks);
- describe its blast radius and what was tested beyond the happy path.

Review and merge are maintainer decisions.

## Enforcement

A PR that skips this process is closed plainly, with a link to this document
— not as a judgment of the idea, but to keep design discussion where it is
reviewable. Reclassified changes restart on the correct path rather than
being renegotiated in the thread. Low-effort PRs with no evident mental model
and no testing beyond the happy path may be closed without detailed review.

Review enforces issue linkage. CI also validates RFC location, filenames,
metadata, lifecycle values, registry entries, and documentation links with
`scripts/check-docs.py`.

## Code of conduct & security

- Conduct: [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).
- Security issues are **not** public Issues — see [SECURITY.md](SECURITY.md).

## Changing this document

Governance changes the same way code does: a pull request, reviewed by
maintainers.
