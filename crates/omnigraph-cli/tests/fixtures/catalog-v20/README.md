# Graph catalog v20

The [Omnigraph v0.18.1 release](https://github.com/ModernRelay/omnigraph/releases/tag/v0.18.1)
created this graph **fresh** at format 20. The macOS arm64 archive had SHA-256
`4c603c11156a6a834d123d5d8b80f4282c8ad0986740cacdef1438f8c74ff67c`.
The binary reported commit `d0d3d7ea56faafbd8ec3edf9993180b1239fc961`.

The CLI integration test copies `root/` to a temporary directory. The two
JSON Lines files are the release's exact branch exports. The commit IDs
in the test come from `commit list --branch <branch> --json` on each branch.
The test also queries their shared parent and checks every file after reading.
The test needs no release binary or network access.

## Capture

Run in an empty directory with the release CLI and an isolated operator home.

```sh
printf 'node Note {\n  text: String\n}\n' > schema.pg
printf '%s\n' '{"type":"Note","id":"a","data":{"text":"shared"}}' > base.jsonl
printf '%s\n' '{"type":"Note","id":"b","data":{"text":"draft only"}}' > b.jsonl
printf '%s\n' '{"type":"Note","id":"c","data":{"text":"main only"}}' > c.jsonl
omnigraph init --schema schema.pg graph.omni
omnigraph load --target ./graph.omni --data base.jsonl --mode append
omnigraph load --target ./graph.omni --branch draft --from main --data b.jsonl --mode append
omnigraph load --target ./graph.omni --branch main --data c.jsonl --mode append
omnigraph export --target ./graph.omni --branch main > main.jsonl
omnigraph export --target ./graph.omni --branch draft > draft.jsonl
mv graph.omni root
```

Paths, object names, timestamps and commit IDs vary on each capture. Preserve
the original files, including the absolute path hints written by the release.
Retire this fixture when graph format 20 leaves the registry.
