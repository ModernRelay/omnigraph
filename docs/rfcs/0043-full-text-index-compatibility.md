# RFC 0043: Full-text index compatibility and explicit rebuild

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped.

## Problem

A full-text index stores words in a reduced form, so that a search for one form
of a word finds the others. The code that reduces them is the analyzer. A new
Lance release changed its analyzer, and some common English words got a
different reduced form.

An index built by the old analyzer and read by the new one returned too few
rows, with no error. Nothing that Lance stores says which analyzer built an
index, so a good index and a bad one looked the same.

## Decision

- A full build writes a small certificate inside the new index's own directory,
  before the index is published. It names the index, the analyzer generation, and
  a digest of the index's details and file list.
- The generation names how the analyzer behaves, not the Lance release. A test
  ties it to the audited versions of Lance and its text libraries. Changing any
  of them needs an audit, which either shows that the generation still holds or
  sets a new one.
- A full-text search checks the certificate of every index segment it selects. If
  one is missing, damaged or unknown, the search is refused with an error that
  asks for a rebuild. It never returns a possibly incomplete result.
- Other reads do not check certificates. A storage failure during the check stays
  a storage failure.
- A successful check may be cached for a session. A failed one is never cached.
- One explicit command rebuilds the full-text indexes of one branch from its
  current rows, in one graph publication. It always uses the default English
  analyzer, so custom tokenizer settings are lost.
- History is not rewritten. An old snapshot keeps its old indexes and may refuse
  full-text search, and so may a branch made from one until it is rebuilt.
- `optimize` does not merge new rows into a full-text index. A merge makes a new
  index segment, and Lance gives no point at which to certify it before it is
  published. Rows the index does not cover are still found by a scan.
- Added later: when a commit would leave a declared full-text property with no
  index segment, the writer adds an empty one. It carries the analyzer and a
  certificate. Without it, Lance searches with a bare tokenizer.

The certificate is an extra index file, so the graph format does not change. It
does not protect against someone who forges it. Older binaries do not check it,
so going back to one means restoring the backup made before the upgrade.

## Rejected

- **Ship with no check.** Searches silently miss rows.
- **Mark the graph, or the newest table version, as upgraded.** A mark does not
  describe old snapshots, branches made from them, or old index segments that are
  still in use.
- **Fork Lance, or go back to the old analyzer.** A fork is far more to maintain,
  and the old analyzer had a known defect.
- **Rebuild automatically during writes, or through a migration service.** This is
  unbounded work in the foreground, or new infrastructure, where one explicit
  command is enough.
- **Certify a merged index after it is published.** A crash between the two steps
  would need its own recovery.

## Left out

- Refreshing a full-text index with only the new rows. It waits for a way to
  certify the result before publication.
