## Omnigraph: the canonical store for our delivery operations

The graph holds who works on which engagement, for which client, and who leads
each workstream. It answers questions such as: who is on an engagement now,
who leads a workstream, which clients have live work, and who is most loaded.
Facts about people, clients, engagements and workstreams live in the graph at
`--target ./graph.omni`, not in chat, notes or this file.

- Read the schema before any query or write:
  `omnigraph schema show --target ./graph.omni`. Use only the types,
  properties and edges it declares. Queries are in `queries.gq`.
- Pull context first: when a request touches anything the graph holds,
  query it and answer from what it returns. If it returns nothing, say so
  instead of guessing.
- Suggest recording what is new: when the user mentions a fact the graph
  should hold, or you find one it lacks or contradicts, offer to add it.
  Look the entity up by its key before creating another.
- Write on a branch, never straight to main: `omnigraph branch create
  agent/<topic> --target ./graph.omni`, then `mutate` or `load` with
  `--branch agent/<topic>`. Show the user `omnigraph branch diff
  agent/<topic> --target ./graph.omni`, and merge with `omnigraph branch merge
  agent/<topic> --into main --delete-branch --target ./graph.omni` only after
  they approve.
- Load the omnigraph skill (`omnigraph skill show`) before changing the
  schema, bulk loading, or retrying a write whose outcome is unknown.
