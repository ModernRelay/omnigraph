# Omnigraph RFCs

An RFC is a proposal for a change that is costly to reverse or wide enough that
implementation review alone cannot establish the right shape. This directory
holds the RFCs that are still open: drafts, and accepted RFCs that are not yet
built. All of them use one lifecycle, one metadata schema, and one number
namespace. `track` records where a proposal came from; it does not change the
review or acceptance rules.

When an RFC is decided, an [architecture decision record](../adr/README.md)
replaces it ([When an RFC is decided](#when-an-rfc-is-decided)).

The architectural invariants remain the hard boundary for every change. An RFC
explains why a particular design is worth its long-term liability and records
the evidence behind the decision; it cannot waive
[the invariants or deny-list](../dev/invariants.md).

## When an RFC is required

Write an RFC before implementing:

- a new query, schema, CLI, HTTP, or SDK contract;
- an on-disk format, wire format, recovery protocol, or compatibility change;
- a new storage substrate or dependency that constrains future architecture;
- a cross-cutting correctness, authorization, or operational boundary; or
- an exception to a deny-list item or another hard-to-reverse choice.

Routine bug fixes, narrow refactors, dependency maintenance, and documentation
corrections normally do not need an RFC. If the code can land safely and be
reverted cheaply without committing the project to a lasting contract, an
issue and implementation PR are usually enough.

## File and heading format

- Filename: `YYYY-MM-DD-kebab-title.md`. The date is the day drafting started
  and equals the `created` frontmatter field. The author chooses it alone; no
  registry, issue, or PR has to allocate anything first.
- Heading: `# RFC: Title`.
- The RFC id is the filename without `.md`. A reference is a link whose text
  is the RFC title and whose target is the canonical RFC filename.
- `0000-template.md` is reserved and is not an RFC.
- Two RFCs may share a date; their slugs differ. Two RFCs never share a slug
  on the same day. A retitled RFC keeps its filename; the decision log records
  the new title.
- Do not create `pre-merge`, `final`, `v2`, `internal`, or review-ledger copies.
  Revise the canonical file; preserve meaningful changes in its decision log.

### Numbered RFCs 0001 to 0068

RFCs 0001 to 0068 use `NNNN-kebab-title.md`, the heading
`# RFC NNNN: Title`, and the reference label `RFC NNNN`. That namespace is
closed at 0068: no new number is allocated, and `scripts/check-docs.py`
rejects any numbered filename outside the allocated and reserved numbers it
lists. Numbers reserved by PRs that were open
when the namespace closed (0047 and 0048 by PR #606, carried on by PR #791
and PR #793; 0050 by the
`rfc/0050-engine-crate-topology` branch; 0056 by PR #670; 0059 by PR #675;
0060 by PR #677; 0067 and 0068 by PR #725) may still land under their
reserved numbers. Every other gap
is historical and is never reused or backfilled.

The numbered scheme allocated an identifier only at merge, so every draft
carried a working number that went stale whenever another RFC merged first,
and the rename touched the filename, frontmatter, heading, registry row, and
every reference. A date the author owns removes the allocation step.

## Required frontmatter

Every active RFC uses exactly this schema:

```yaml
---
rfc: "2026-09-15-short-descriptive-title"
title: "Short descriptive title"
track: maintainer
status: draft
implementation: not-started
authors:
  - Name or handle
created: 2026-09-15
updated: 2026-09-15
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---
```

Field rules:

- `rfc` is the RFC id: the filename without `.md`. Numbered RFCs keep their
  four-digit string.
- `title` matches the heading text.
- `track` is `public` or `maintainer`; both follow the same lifecycle.
- `status` is one of `draft`, `accepted`, `rejected`, or `superseded`.
- `implementation` is one of `not-started`, `in-progress`, `partial`,
  `complete`, `removed`, or `n/a`.
- `authors` is a non-empty list.
- `created` and `updated` use `YYYY-MM-DD`; `created` equals the filename's
  date prefix.
- `discussion` is a durable issue/PR URL or `null`.
- `supersedes` and `superseded_by` contain RFC ids as quoted strings. Update
  both sides when the relationship applies to the whole decision.
- `blocked_on` contains concrete evidence or dependency gates. Research being
  blocked is not a lifecycle status; it is a draft with a non-empty list.

Frontmatter is the only status and date authority. Do not repeat it in a table
or a hand-written `Status`, `Date`, `Author track`, or `Implementation` field.
The body may contain a dated disposition or implementation note when it adds
context rather than restating metadata.

## Lifecycle

```text
draft ──maintainer decision──▶ accepted ──accepted replacement──▶ superseded
  ├──maintainer decision──▶ rejected
  └──maintainer-approved draft replacement────────────────────▶ superseded
```

- **Draft**: under design and review. A draft may live on the main branch so
  review and evidence have one durable home, but merge alone does not accept
  it. Product behavior must not claim authority from a draft.
- **Accepted**: maintainers approved the decision and its stated boundaries.
  Implementation status moves independently as work lands.
- **Rejected**: the decision was not adopted. Keep the record and concise
  rationale; use `removed` if an experiment shipped and was later deleted,
  otherwise `n/a` or `not-started` as appropriate.
- **Superseded**: another RFC owns the current decision or proposal. Link both directions
  and keep the old rationale intact.

A maintainer may consolidate or replace an unaccepted draft with another draft
and mark the previous draft `superseded`. This transfers the proposal's ownership,
not acceptance or implementation authority; the disposition must say that the
replacement is still a draft. Reserve `rejected` for a decision not to adopt the
proposal, rather than merely moving its continuing design into a replacement.
An accepted RFC remains authoritative until its replacement is accepted: a draft
cannot retire an accepted contract. Record reciprocal supersession metadata only
when that disposition takes effect.

Acceptance requires all invariants, compatibility consequences, operational
boundaries, and owned evidence gates to be explicit. A blocker owned by another
RFC does not block an independently reviewable decision, but hidden shared
dependencies do.

## Process

1. Copy [the template](0000-template.md) to `YYYY-MM-DD-kebab-title.md`, dated
   the day drafting starts.
2. Set every frontmatter field and open a PR in `draft` status.
3. Review the problem, user/operational behavior, invariants, substrate
   alignment, compatibility, evidence, alternatives, and rollout.
4. Record material review outcomes in the RFC's decision log. Do not maintain a
   separate review ledger. A post-merge amendment rewrites the body sentences
   it changes and its Decision-log entry names each sentence it supersedes, so
   the body alone stays current.
5. A maintainer decision changes the lifecycle to `accepted` or `rejected`.
6. Implementation PRs link the accepted RFC and update `implementation` plus
   any durable evidence or support boundary in the canonical file.
7. A later incompatible decision gets a new RFC and supersedes the old one.
8. An accepted RFC that replaces only part of an earlier RFC keeps that RFC's
   status. Its PR adds a `> **RFC NNNN disposition:**` note under the earlier
   RFC's title: what changed, `Historical:` sections, `Current:` remainder.

9. When the work is finished, or the idea is dropped, replace the RFC with its
   ADR ([When an RFC is decided](#when-an-rfc-is-decided)).

For Lance-dependent work, follow [the Lance reading protocol](../dev/lance.md)
and record the exact upstream version and surfaces reviewed. For test planning,
extend existing owners according to [the test map](../dev/testing.md).

## When an RFC is decided

An RFC that is built, rejected or replaced leaves this directory. Its
[architecture decision record](../adr/README.md) replaces it: one or two pages
in `docs/adr/`, in one template, never edited. The pull request that adds the
ADR deletes the RFC, and the full text stays in Git. The ADR guide has the
template and the rules.

An RFC that replaces a decision that already has an ADR names it in
`supersedes`. When the RFC is decided, the ADR index changes the old decision's
status, and its page stays as it is.

## Registry

This table is the human index for the active RFCs. The first column
links the canonical file; its text is the number for numbered RFCs and the
`created` date for dated ones. Rows are in creation order: numbered RFCs first,
then dated RFCs by date.

| RFC | Decision | Track | Status | Implementation |
|---|---|---|---|---|
| [0015](0015-ingest-embeddings.md) | Ingest-time `@embed` reconciliation | maintainer | draft | not-started |
| [2026-09-30](2026-09-30-schema-contract-in-manifest.md) | Schema contract in the manifest | maintainer | draft | in-progress |
| [2026-10-07](2026-10-07-polymorphic-types.md) | Polymorphic types: interfaces, unions and polymorphic edges | maintainer | draft | not-started |
| [2026-10-12](2026-10-12-distributed-sequence.md) | Distributed sequence | maintainer | draft | not-started |
| [2026-10-12](2026-10-12-integer-node-identity.md) | Integer node identity | maintainer | draft | not-started |
| [2026-10-15](2026-10-15-bulk-load-as-a-query-plan.md) | Bulk load as a query plan | maintainer | draft | partial |
| [2026-11-09](2026-11-09-writer-epoch-fence.md) | Writer epoch fence on the branch manifest | maintainer | draft | in-progress |
| [2026-11-26](2026-11-26-graph-writes-through-one-log.md) | Graph writes through one log: WAL, group commit, memtable | maintainer | draft | not-started |
| [2026-12-02](2026-12-02-infrastructure-for-specialized-storage-formats.md) | Infrastructure for specialized storage formats: the catalog writer | maintainer | draft | partial |
| [2026-12-13](2026-12-13-rust-package-publication.md) | Rust package publication | maintainer | draft | not-started |
| [2026-12-21](2026-12-21-large-managed-blobs.md) | Large managed Blobs | maintainer | draft | in-progress |
| [2026-12-23](2026-12-23-lazy-branch-creation.md) | Lazy branch creation | maintainer | draft | in-progress |
| [2026-12-23](2026-12-23-relocated-cluster-and-graph-roots.md) | Relocated cluster and graph roots | maintainer | accepted | in-progress |
