# Open Studio

`omnigraph studio` opens [Omnigraph Studio](https://github.com/ModernRelay/omnigraph-studio)
on a graph of a configured server or managed target, prints the link it opened,
and exits:

```bash
omnigraph studio --target staging
omnigraph studio --target production --graph knowledge --json
```

The command reads the operator configuration and nothing else: it sends no
request to the server, reads no credential and starts no process that serves
a graph. Studio connects to the graph itself and obtains its own credential.

## Targets

| Target | Result |
|---|---|
| Server | Opens Studio on the graph at the server's endpoint |
| Managed, with an `endpoint` | Opens Studio on the graph in the target's cluster |
| Managed without an `endpoint` (control-only) | Refuses with `target_incompatible`; `target refresh NAME` adds the endpoint once the cluster serves data |
| A link longer than Studio reads (200,704 bytes, `omnigraph_config::STUDIO_LINK_MAX`), as an endpoint with a very long path makes | Refuses with `target_incompatible` before running anything |
| Direct graph or root, or an inline path | Refuses with `target_kind_unsupported` |

Select the target with `--target NAME` or `defaults.target`. The graph is
`--graph ID`, else the target's `default_graph`; with neither, the command
refuses with `graph_required` and asks for `--graph`. `--profile` and `--as`
are refused: Studio acts as the identity it signs in with.

## The link

The link names the graph by its address, so it opens the same graph in any
Studio that can reach it, on any computer:

```text
omnigraph-studio://graph?server=URL&graph=ID
omnigraph-studio://graph?api=URL&organization=ORG&cluster=ID&incarnation=ID&graph=ID
```

| Parameter | Meaning |
|---|---|
| `server` | A server target's `endpoint` |
| `api` | A managed target's control plane: its profile's `api`, wherever that control plane runs |
| `organization` | The profile's `organization_id` |
| `cluster`, `incarnation` | The target's `cluster_id` and `cluster_incarnation` |
| `graph` | `--graph`, else the target's `default_graph` |

`server` and `api` are given in canonical form: the scheme, the host in lower
case, the port only when it is not the scheme's default, and the path without
a trailing `/`. So `HTTPS://Control.Example:443/v1/` in a profile is
`https://control.example/v1` in the link. Every value is percent-encoded.
A managed target's link names its cluster, not its endpoint: Studio finds the
cluster's endpoint through the control plane. A link carries no secret,
never names a path, an executable or a target name, and opening one runs no
write.

With `--json` the command prints the link and what it names:

```json
{"protocol":2,"target":"staging","graph":"knowledge","link":"omnigraph-studio://graph?server=https%3A%2F%2Fgraph.example.com&graph=knowledge"}
```

`protocol` is `protocols.studio` in [`omnigraph version --json`](../install.md#verify).
It versions the link and this report. Without `--json` the link is the only
line on stdout.

## Platforms

| Platform | How the link opens |
|---|---|
| macOS | `open -b com.modernrelay.omnigraph-studio LINK`: only the application with Studio's bundle identifier |
| Linux and other Unix desktops | The program of the desktop entry `xdg-mime query default x-scheme-handler/omnigraph-studio` names, run directly with the link in place of `%u` |
| Windows | The `omnigraph-studio` URL protocol, only when the registry holds one with an open command |

On Linux the CLI finds the named desktop entry in `$XDG_DATA_HOME/applications`
(default `~/.local/share/applications`), then in each `$XDG_DATA_DIRS/applications`
(default `/usr/local/share:/usr/share`); a `-` in its name may stand for a
subdirectory. It runs the entry's `Exec` command itself, without a shell,
replacing `%u` or `%U` with the link and dropping the other field codes. An
entry that is hidden, runs in a terminal, takes no URL through `%u` or `%U`, or
uses a form the CLI cannot run exactly as written is refused.

The CLI never hands the link to a generic opener such as `xdg-open`, which
passes a link it cannot place to a web browser, for example when no display is
set. When nothing opens the link, because Studio is not installed or no
handler is registered for its scheme, the command still prints the link, says
where to download Studio, and refuses with `studio_unavailable`. With `--json`
that refusal carries `link` and `install`. Studio registers its scheme when
installed on macOS; on Linux and Windows the command opens a link once Studio
registers a handler there.
