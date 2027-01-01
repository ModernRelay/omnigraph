# Replay envelopes of semantics version 4

Commit `aa017ec28194c63413a16ead006d9394a52d08d1` of
`https://github.com/ModernRelay/omnigraph.git` wrote these files. For each of
the four queries, `<name>.envelope.json` holds the exact bytes of
`Executed::replay_envelope` and `<name>.rows.json` the exact bytes of
`QueryResult::to_json_bytes` from the same run. The schema, seed and queries
are the `ZEROS_SCHEMA`, `ZEROS_SEED` and `ZEROS_QUERIES` constants of
[the owning test](../../integration/engine_v2_plan_replay.rs).

That writer grouped `-0.0` and `0.0` under one key, and a grouped or block
`min` or `max` kept the first zero it met. The rows show it: one group of four,
one distinct value, and for each team the zero it stores first.

`a_semantics_4_envelope_asks_for_the_query_again_and_the_new_run_replays`
reads the files. It needs no earlier binary and no network access. An
envelope pins the table versions of the graph it came from, which are new on
every capture, so these envelopes name a graph that no longer exists. The
test needs none: the reader refuses them on their version first.

## Capture

Check out the writer. Add this test to a module of
`crates/omnigraph/tests/integration/`, beside copies of the three constants,
and run it with `OMNIGRAPH_CAPTURE_DIR` set to an empty directory.

```rust
#[tokio::test]
async fn capture_replay_semantics_fixture() {
    let out = std::path::PathBuf::from(std::env::var("OMNIGRAPH_CAPTURE_DIR").unwrap());
    let dir = tempfile::tempdir().unwrap();
    let db = session(
        Omnigraph::init(dir.path().to_str().unwrap(), ZEROS_SCHEMA)
            .await
            .unwrap(),
    );
    db.load_jsonl(&ZEROS_SEED.join("\n"), LoadMode::Overwrite)
        .await
        .unwrap();
    for name in ["grouped", "distinct_keys", "extrema", "block"] {
        let run = db
            .query_inspected(ReadTarget::branch("main"), ZEROS_QUERIES, name, &ParamMap::new())
            .await
            .unwrap();
        std::fs::write(
            out.join(format!("{name}.envelope.json")),
            run.replay_envelope(ZEROS_QUERIES, name),
        )
        .unwrap();
        std::fs::write(
            out.join(format!("{name}.rows.json")),
            run.result.to_json_bytes().unwrap(),
        )
        .unwrap();
    }
}
```

Table versions, the schema digest's inputs and plan estimates can differ on
each capture; the versions, the query and the rows do not. Keep these files
while a reader that refuses semantics version 4 needs proof against bytes an
earlier writer produced.
