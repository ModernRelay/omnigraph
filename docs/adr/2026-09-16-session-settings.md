# ADR: Session settings

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-09-16, as an RFC
- **Outcome:** accepted and shipped, with one exception. The `engine` setting
  was meant to choose how a merge and the change feed run as well. It does not
  affect them.

## Context

Several engine options, such as how many index partitions a vector search reads,
came from environment variables or hidden test-only overrides.

- An environment variable applies to a whole process, so a server could not use a
  different value for one request.
- A logic test could not state in GQ which options it needed.
- No function signature showed which operations read an option, and each option
  handled a bad value in its own way.
- The engine, the docs, the CLI and the server each knew a part of the list.

## Decision

- One table in the compiler crate defines every setting: its name, legal values,
  default, scope, environment variable and description. Everything else is checked
  against that table.
- A GQ file can start with `set name = value;` and `reset name;`. `show name;` and
  `show all;` read the settings back, with the source of each value. These lines
  are legal only at the start of a file, so no older file changes meaning.
- A setting applies to one file or one request. It is never stored and never
  passes to another request. A `set` line in the file wins over a value sent
  beside it.
- The values live in a `Session`: the open graph plus its settings. Operations that
  read a setting are methods of the session only, so the Rust compiler finds every
  caller. The engine reads a setting from nowhere else.
- A `request` setting can be set by any caller. A `process` setting can be set only
  by the process that runs the engine. A remote caller that sends one is refused.
- A `request` setting must not change answers. The one exception is the vector
  search limit `ann_nprobes`. It is allowed because the plan records the value, so
  the answer can be reproduced.
- An unknown name or a bad value is refused everywhere. A bad environment variable
  stops the server from starting and a CLI command from running. It is never
  replaced by the default.
- A stored query cannot contain settings lines. It runs with the process defaults.
- The `engine` setting has one value, `v2`. The draft had `v1` too, but `v2` became
  the only engine before the setting was released. The setting stays, so that a
  later engine is a new value and not a new setting.
- How a traversal runs is not a setting. No GQ line, request or environment
  variable can choose it. Tests force it through the Rust API.

## Alternatives

- **Keep the environment variables and test overrides only.** One server could
  run only one choice, and GQ could not name it.
- **Remove the environment variables.** Operators need a way to set process
  defaults, and existing deployments keep working.
- **The same values in a task-local scope.** No signature would show which
  operations read them.
- **Settings on the open graph handle.** The server shares one handle between
  requests, so one request's settings would leak into another.
- **A prefix on each query, as in Neo4j.** Merges and the change feed are not
  queries. One rule covers every statement.
- **`pragma` in place of `set`.** The word suggests a hint that can be ignored. An
  unknown setting is an error.
- **No session type, with settings as an extra argument.** Every caller would then
  carry two values. The engine does use this form internally.
- **Keep the list in the engine and send settings as a map of strings.** Nothing
  would keep the copies equal, and a wrong name would be found only at run time.
- **Define the table in the API types crate.** That crate depends on the compiler
  and the engine, so this makes a dependency cycle.
- **Generate the code from a JSON file, as DuckDB does.** A constant table in Rust
  is already data that every crate can read.
- **Let a server narrow a `request` setting to `process`.** The scope of a setting
  would then differ between deployments.

## Consequences

### Left out

- Letting a caller send settings with a stored query. It was left open, because a
  stored query is the governed path and this is a policy question first.
- The environment variables that tune query cost. They stayed as they were, as
  candidates for later settings.
