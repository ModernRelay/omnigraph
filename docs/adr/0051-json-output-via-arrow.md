# ADR 0051: JSON output via Arrow

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-04, as RFC 0051
- **Outcome:** accepted and shipped, except for one part. The Arrow stream
  response over HTTP was never built (see Left out).

## Context

Query results and exports were turned into JSON by two separate pieces of
hand-written code, and the two disagreed. A date was text in a query result and a
day count in an export. A value that could not be written became `null` or an empty
string in a query result, with no error.

Fixes had to be made twice. Issue #618 was one: a 32-bit `0.99` came back as
`0.9900000095367432`, because both encoders first copied each value into a type that
holds only 64-bit numbers. Any new narrow number type would have had the same
fault.

## Decision

- All JSON for graph data is written by `arrow-json`, the Arrow project's own
  writer, with its default options. Omnigraph has no code that decides how a value
  of some type is spelled.
- The spelling of each property type is a contract, and a test compares it with
  fixed bytes. A library upgrade that changes a spelling is an API change and needs
  a release note. It is never hidden by setting a writer option.
- These results of the defaults were accepted:
  - The key of a null value is left out of the row.
  - A computed number that is not finite is `null`. Stored data cannot hold one.
  - Integers are plain numbers at any size, and JavaScript rounds them above 2^53.
  - A `DateTime` is in UTC and has no `Z`.
- Omnigraph keeps four small pieces of its own:
  - In exports and entity reads, a Blob value is written as `base64:` text, or as
    its URI when it is external.
  - Dates are checked before writing, because the library writes an error text into
    the output when it cannot format a date.
  - The outer shape of an export line.
  - Change-feed records keep explicit nulls. There, a missing key means that the
    property was not in the schema at that commit.
- A value that cannot be written is an error. A load refuses a date that the writer
  could not format. If a store already holds one, reads of that column fail until
  the row is updated.
- A query with two result columns of the same name is refused, because the writer
  would write both keys.
- The server passes the rows through as text and does not parse them again.
- Export lines carry no version mark. The loader accepts dates in the old and the
  new spelling, and it reads a missing key as null. Files from before and after the
  change load the same way.

## Alternatives

- **Only fix issue #618.** The two encoders would remain, and the next narrow type
  would repeat the fault.
- **Share more helper code between the two encoders.** Both would still exist, so a
  fix could still reach one and miss the other.
- **Write our own byte writer.** It keeps the code that decides the spelling per
  type, which is where the faults were made.
- **Use `arrow-json` with overrides that keep every old spelling.** Each override is
  Omnigraph deciding a spelling again, for behavior that no caller depended on. The
  writer's options for date formats and explicit nulls were refused for the same
  reason.
- **Turn on `arbitrary_precision` in `serde_json`.** It changes numbers in every
  crate, allocates a string for each number, and keeps both encoders.

## Consequences

### Left out

- **The Arrow stream response over HTTP.** It was meant for clients that need exact
  types. A client would send `Accept: application/vnd.apache.arrow.stream` to the
  query routes and get the result as an Arrow stream, under the same policy check.
  The other fields of the answer would travel as response headers, and an `Accept`
  that names no supported format would get 406. None of this was built, and the
  query routes answer JSON only. The CLI can write an Arrow stream, but only for a
  query that it runs itself on direct storage.
  - A separate route for Arrow was rejected, because it would repeat the request
    format and its policy check.
  - The Arrow file format was rejected, because it needs the whole result before it
    can be finished.
