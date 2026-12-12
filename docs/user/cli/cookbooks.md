# Start from a cookbook

A cookbook is a complete example graph: a cluster source, a seed, and the
questions it answers. [ModernRelay/omnigraph-cookbooks](https://github.com/ModernRelay/omnigraph-cookbooks)
is their one source. Each CLI release reads it at one pinned commit, which
`cookbook list --json` reports as `commit`.

```bash
omnigraph cookbook list
omnigraph init --cookbook second-brain              # writes ./second-brain
omnigraph init --cookbook health-record ~/health --json
omnigraph init --cookbook ./my-cookbook ./trial     # a local cookbook folder, read as it is
```

`--cookbook` takes a name or a path. A value with a `/`, or `.` or `..`, is a
local folder; any other value names a cookbook at the pinned commit. The
pinned commit's tarball is fetched over HTTPS from `codeload.github.com` with
the CLI's HTTP client: no proxy, no redirect, the system's trusted roots.
`cookbook list` fetches it too, so the list always matches what `init` can
make. Use a local folder to work offline or on a cookbook of your own.

A cookbook folder holds this layout, checked when it is read:

- `cluster.yaml` declares exactly one graph. Its schema and query paths are
  relative and inside the folder, and it binds no `embedding_provider`.
- `seed.jsonl` is beside `cluster.yaml`.
- `site.json` gives `name`, `category` and `blurb`. Each of its `questions`
  names a read query the folder declares.

`init --cookbook <NAME|PATH> [DIR]` writes `DIR`, by default `./<NAME>`:

- the cookbook's `cluster.yaml` without its `policies` block, for one person
  on one computer;
- its schema, query files, `seed.jsonl` and `seed.md`;
- a `.gitignore` for the cluster's storage (`__cluster/`, `graphs/`);
- that storage: the graph, applied, with the seed loaded once with
  `--mode append`.

The apply and the load run in one process under one admission, which is
released when both have settled, so `omnigraph cluster status --target DIR
--json` reports `lock_id: null` and the server starts without an unlock.
`init` registers no target and starts no server. Its output, as text or with
`--json`, gives the command for each featured question, the command that
serves the graph on `127.0.0.1:8080` without authentication, and the
`omnigraph target add` and `omnigraph studio --target … --graph …` commands
that open it in [Omnigraph Studio](studio.md).

A failure reports a stable `code` and the `disposition` of data commands:

| `code` | `effects` | Meaning |
|---|---|---|
| `cookbook_unknown` | `none` | No cookbook has the name at the pinned commit; `cookbooks` lists every name. A folder that cannot be read refuses the same way |
| `cookbook_invalid` | `none` | The cookbook breaks the layout, or its cluster does not validate (`diagnostics`) |
| `cookbook_unavailable` | `none` | The pinned commit could not be fetched; `action` is `retry` |
| `init_destination_not_empty` | `none` | `DIR` exists and is not an empty directory. Running `init` again on the same directory is refused this way, so the seed is never loaded twice |
| `init_write_failed` | `none` or `partial` | A file could not be written |
| the apply's or the load's own code | `partial` | The apply or the load failed after `DIR` was written. `directory` names it: delete it before running `init` again |

A refusal with `effects: none` exits 1 and writes nothing. A failure with
`effects: partial` exits 2 and keeps the cluster's admission lock, so delete
the directory rather than repairing it.
