# ADR 0012: Provider-independent embedding configuration

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-06-15, as RFC 0012
- **Outcome:** accepted and shipped. A property records the model only. The
  draft also wanted to record the provider and the vector size.

## Context

An embedding turns text into a vector. `nearest` given text embeds the text and
compares the result with stored vectors. The comparison means something only if
one model made both.

Omnigraph could call one provider, Google Gemini, with a fixed model. If a user
stored vectors from another model, a text search still embedded the query with
Gemini. It ranked vectors that cannot be compared and returned a result that
looked reasonable. Nothing recorded which model had made the stored vectors, so
nothing could refuse.

## Decision

- There is one embedding client. One resolved configuration gives its provider,
  model, address and key. Text search and the offline `embed` command both use
  it.
- The providers are a small fixed set: any service with an OpenAI-compatible
  interface, Gemini directly, and a mock for tests. A gateway such as
  OpenRouter, or a self-hosted model, is the first kind with a different
  address.
- The size of a vector comes from the schema's vector property. It is not
  repeated in the provider settings.
- `@embed` can record the model that made the stored vectors. A text search
  whose model differs is refused, and the error names both models. A property
  with no recorded model is not checked.
- Changing the recorded model or the source property is not a schema migration.
  The data has to be embedded again.
- A cluster declares named provider settings, and a graph picks one. The key is
  a reference to an environment variable. No secret enters the schema, the
  cluster's records or a committed file. Without a cluster, environment
  variables configure the client.
- Every embedding call has a total time limit and is traced, so a slow provider
  cannot hang a query.

The default goes through a gateway. That adds a network hop, and the text passes
through a third party. Gemini reached that way also loses its separate treatment
of queries and documents, which can lower search quality but does not mix
models. A deployment that cannot accept this points the settings at another
address or uses Gemini directly.

## Alternatives

- **Do nothing.** The common case worked, but the first user of another provider
  would get wrong rankings with no error.
- **Only an environment variable that picks the provider.** Nothing would check
  that stored vectors and query vectors match.
- **A second client for the second provider.** A dead one already existed, with
  other defaults, and had misled people. The provider is a variant of one
  client.
- **A plug-in interface for providers.** Too much for a few built-in providers.
  The fixed set can become an interface later without changing callers.
- **Record the model in the graph's manifest, or in the metadata of the table's
  column.** The manifest is the wrong level for a fact about one property.
  Column metadata would need new code and an extra read in every search. The
  schema already holds `@embed` and is already loaded.

## Consequences

### Left out

- Embedding text during a load. `@embed` describes a property and does not fill
  it. If a load ever does this itself, the calls to the provider must finish
  before any data is staged, so that a provider failure leaves nothing behind.
  RFC 0015 proposed a separate design.
