use super::*;

const HDR: &str = "# issue: none\n";
const SCHEMA: &str = "--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n--- schema\nnode Person {\n    name: String @key\n}\n";
const SEED: &str = "--- seed\n{\"type\":\"Person\",\"data\":{\"name\":\"alice\"}}\n";
const QUERY: &str =
    "--- query\nquery all() {\n    match { $p: Person }\n    return { $p.name }\n}\n";
const EXPECT: &str =
    "--- expect unordered\n{\"p.name\": \"alice\"}\n--- expect shape\np.name: String\n";
const SHAPE: &str = "--- expect shape\np.name: String\n";
const MUTATE: &str = "--- mutate\nquery ins($n: String) {\n    replace Person { name: $n }\n}\n";
const PARAMS: &str = "--- params\n{\"n\": \"bob\"}\n";
const EXPECT_OK: &str = "--- expect ok\n";

const GENERATED_PERSON: &str = "tables:\n  - kind: node\n    name: Person\n    rows: 1\n    commits: 1\n    columns:\n      name: {kind: key, prefix: person-, width: 3}\n";

/// `source_policy`: one embedded-only base per directory a `load csv` reads by
/// URI, a base inside another dropped, `None` without a URI source, and a
/// `file://` directory that does not exist refused with the source named.
#[test]
fn source_policy_is_one_base_per_source_directory_with_nested_bases_dropped() {
    let load = |source: &str| {
        format!(
            "--- mutate\nload csv \"{source}\" into node:Person mode insert header\n{EXPECT_OK}"
        )
    };
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{}{}{}{}",
        load("s3://bucket/data/people.csv"),
        load("s3://bucket/data/more/people2.csv"),
        load("s3://bucket/data/people3.csv"),
        load("s3://other/x.csv"),
    );
    let case = parse_case("sources", &text).unwrap();
    assert_eq!(
        case.load_sources(),
        [
            "s3://bucket/data/people.csv",
            "s3://bucket/data/more/people2.csv",
            "s3://bucket/data/people3.csv",
            "s3://other/x.csv",
        ]
    );
    let policy = case
        .source_policy()
        .unwrap()
        .expect("four URI sources give a policy");
    let bases: Vec<&str> = policy.bases().iter().map(|base| base.uri()).collect();
    assert_eq!(bases, ["s3://bucket/data/", "s3://other/"]);
    let none = parse_case("no_sources", &format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}")).unwrap();
    assert!(none.source_policy().unwrap().is_none());
    let missing = parse_case(
        "missing",
        &format!(
            "{HDR}{SCHEMA}{SEED}{}",
            load("file:///definitely/not/a/directory/x.csv")
        ),
    )
    .unwrap();
    let refused = missing.source_policy().unwrap_err();
    assert!(
        refused.contains("file:///definitely/not/a/directory/x.csv"),
        "{refused}"
    );
}

/// `source_policy` cuts after the path's last `/`, never inside the authority:
/// sibling directories sharing a prefix stay apart, a pathless source is refused,
/// and one `file://` directory under two spellings (a symlink) is one base.
#[test]
fn source_policy_cuts_segments_refuses_a_pathless_uri_and_canonicalizes_file_directories() {
    let load = |source: &str| {
        format!(
            "--- mutate\nload csv \"{source}\" into node:Person mode insert header\n{EXPECT_OK}"
        )
    };
    let siblings = parse_case(
        "siblings",
        &format!(
            "{HDR}{SCHEMA}{SEED}{}{}{}{}",
            load("s3://b/data/x.csv"),
            load("s3://b/data2/y.csv"),
            load("s3://b/data-x/z.csv"),
            load("s3://b/data/sub/w.csv"),
        ),
    )
    .unwrap();
    let policy = siblings.source_policy().unwrap().unwrap();
    let bases: Vec<&str> = policy.bases().iter().map(|base| base.uri()).collect();
    assert_eq!(bases, ["s3://b/data-x/", "s3://b/data/", "s3://b/data2/"]);
    let pathless = parse_case(
        "pathless",
        &format!("{HDR}{SCHEMA}{SEED}{}", load("s3://bucket")),
    )
    .unwrap();
    let refused = pathless.source_policy().unwrap_err();
    assert!(refused.contains("the URI has no path"), "{refused}");
    let real = tempfile::tempdir().unwrap();
    let holder = tempfile::tempdir().unwrap();
    let link = holder.path().join("alias");
    std::os::unix::fs::symlink(real.path(), &link).unwrap();
    let aliased = parse_case(
        "aliased",
        &format!(
            "{HDR}{SCHEMA}{SEED}{}{}",
            load(&format!("file://{}/a.csv", real.path().display())),
            load(&format!("file://{}/b.csv", link.display())),
        ),
    )
    .unwrap();
    let policy = aliased
        .source_policy()
        .expect("one directory under two spellings is one base, not an overlap refusal")
        .unwrap();
    assert_eq!(policy.bases().len(), 1, "{:?}", policy.bases());
}

#[test]
fn generated_seed_and_load_headers_are_strict_and_load_is_a_write_step() {
    let text = format!(
        "{HDR}{SCHEMA}--- seed generate: v1 seed: 7\n{GENERATED_PERSON}--- load generate: v1 seed: 7 mode: replace branch: main\n{GENERATED_PERSON}{EXPECT_OK}"
    );
    let case = parse_case("generated", &text).unwrap();
    assert!(matches!(
        case.fixture.as_ref().unwrap().seed,
        Seed::Generated(_)
    ));
    assert_eq!(case.steps()[0].kind, StepKind::Load);
    assert!(
        case.steps()[0]
            .source
            .starts_with("--- load generate: v1 seed: 7 mode: replace branch: main")
    );
    let [Item::Step(Step::Load(load))] = case.items.as_slice() else {
        panic!("expected generated load");
    };
    assert_eq!(load.call_count(), 1);
    for (from, to) in [
        ("generate: v1", "generate: v2"),
        ("seed: 7", "seed: -1"),
        ("seed: 7", "seed: 7 seed: 8"),
        ("mode: replace", "mode: overwrite"),
        ("mode: replace", "mode: unknown"),
        ("mode: replace", "mode: merge"),
        ("mode: replace", "mode: append"),
        ("mode: replace", ""),
        ("--- expect ok", "--- expect affected: nodes=1 edges=0"),
        ("--- expect ok", "--- params\n{}\n--- expect ok"),
    ] {
        assert!(
            parse_case("generated", &text.replace(from, to)).is_err(),
            "{from} -> {to}"
        );
    }
    assert!(parse_case("generated", &text.replace("--- expect ok\n", "")).is_err());
    for recipe in [
        GENERATED_PERSON.replace("name: Person", "name: Person\n    name: Person"),
        GENERATED_PERSON.replace("name: Person", "name: &name Person"),
        GENERATED_PERSON.replace(
            "      name: {kind: key, prefix: person-, width: 3}",
            "      name: {kind: literal, value: alice}\n      name: {kind: literal, value: bob}",
        ),
    ] {
        for source in [
            format!("{HDR}{SCHEMA}--- seed generate: v1 seed: 7\n{recipe}"),
            format!(
                "{HDR}{SCHEMA}--- seed\n--- load generate: v1 seed: 7 mode: insert\n{recipe}{EXPECT_OK}"
            ),
        ] {
            assert!(
                parse_case("invalid_generated_yaml", &source).is_err(),
                "{source}"
            );
        }
    }
}

/// A `--- params generate` recipe supplies a step's parameters: its values
/// reach the engine as a literal body's would, a Blob value included. The
/// header takes `generate: v1` and a seed only, the recipe takes no `${`
/// substitution, and its JSON bound is checked when the case parses.
#[tokio::test]
async fn generated_params_supply_a_step_and_are_refused_outside_their_contract() {
    const GENERATED: &str =
        "--- params generate: v1 seed: 7\nparams:\n  n: {kind: key, prefix: gen-, width: 3}\n";
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{MUTATE}{GENERATED}--- expect affected: nodes=1 edges=0\n\
         --- query\nquery named() {{\n    match {{ $p: Person, $p.name = \"gen-000\" }}\n    return {{ $p.name }}\n}}\n\
         --- expect unordered\n{{\"p.name\": \"gen-000\"}}\n{SHAPE}"
    );
    let case = parse_case("generated_params", &text).unwrap();
    execute_case(&case, Path::new("unused.gqt"), false)
        .await
        .unwrap();

    let blob = format!(
        "{HDR}--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n\
         --- schema\nnode Doc {{\n    slug: String @key\n    body: Blob?\n}}\n--- seed\n\
         --- mutate\nquery put($slug: String, $body: Blob) {{\n    replace Doc {{ slug: $slug, body: $body }}\n}}\n\
         --- params generate: v1 seed: 0\nparams:\n  slug: {{kind: literal, value: doc}}\n  body: {{kind: blob, byte: 1, length: 3}}\n\
         --- expect affected: nodes=1 edges=0\n"
    );
    let case = parse_case("generated_blob_param", &blob).unwrap();
    let [Item::Step(Step::Mutate(step))] = case.items.as_slice() else {
        panic!("expected one mutate step");
    };
    let Some(ParamsInput::Generated(generated)) = step.params_raw.as_ref() else {
        panic!("expected generated params");
    };
    assert_eq!(
        generated.generate().unwrap(),
        serde_json::json!({"slug": "doc", "body": "base64:AQEB"})
    );
    execute_case(&case, Path::new("unused.gqt"), false)
        .await
        .unwrap();

    // A Zipf endpoint is prepared as a table's is, under the same total
    // bound, which is checked before any distribution is built.
    let zipf = |name: &str, population: u64| {
        format!(
            "  {name}: {{kind: endpoint, prefix: s, width: 1, population: {population}, distribution: {{kind: zipf, exponent: 1.25}}}}\n"
        )
    };
    let skewed = GeneratedParams::parse(
        "generate: v1 seed: 0",
        &format!("params:\n{}", zipf("s", 1)),
    )
    .unwrap();
    assert_eq!(skewed.generate().unwrap(), serde_json::json!({"s": "s0"}));
    let wide = (0..9)
        .map(|i| zipf(&format!("s{i}"), 1_000_000))
        .collect::<String>();
    assert!(
        GeneratedParams::parse("generate: v1 seed: 0", &format!("params:\n{wide}"))
            .unwrap_err()
            .message
            .contains("zipf tables exceed 8000000 entries")
    );

    for (from, to) in [
        ("generate: v1", "generate: v2"),
        (" seed: 7", ""),
        ("seed: 7", "seed: 7 mode: replace"),
        ("seed: 7", "seed: 7 branch: main"),
        (
            "{kind: key, prefix: gen-, width: 3}",
            "{kind: key, prefix: gen-, width: 3, extra: 1}",
        ),
        (
            "{kind: key, prefix: gen-, width: 3}",
            "{kind: literal, value: \"${n}\"}",
        ),
        ("params:\n  n:", "params: {}\n  n:"),
        (
            "{kind: key, prefix: gen-, width: 3}",
            "{kind: blob, byte: 0, length: 50331648}",
        ),
        ("--- expect affected", "--- params\n{}\n--- expect affected"),
    ] {
        let changed = text.replacen(from, to, 1);
        assert_ne!(changed, text, "{from} must occur in the case");
        assert!(
            parse_case("generated_params", &changed).is_err(),
            "{from} -> {to}"
        );
    }
    assert!(
        parse_case(
            "generated_params",
            &format!(
                "{HDR}{SCHEMA}--- seed\n--- load generate: v1 seed: 7 mode: insert\n{GENERATED_PERSON}{GENERATED}{EXPECT_OK}"
            )
        )
        .is_err(),
        "a generated load takes no params"
    );
}

#[test]
fn empty_generated_seeds_are_admitted_but_empty_loads_are_refused() {
    for recipe in [
        "tables: []\n".to_string(),
        GENERATED_PERSON
            .replace("rows: 1", "rows: 0")
            .replace("commits: 1", "commits: 0"),
    ] {
        let seed = format!("{HDR}{SCHEMA}--- seed generate: v1 seed: 7\n{recipe}");
        assert!(parse_case("empty_seed", &seed).is_ok());
        let load = format!(
            "{HDR}{SCHEMA}--- seed\n--- load generate: v1 seed: 7 mode: insert branch: absent\n{recipe}{EXPECT_OK}"
        );
        assert!(refusal("empty_load", &load).contains("at least one nonempty batch"));
    }
}

#[tokio::test]
async fn generated_load_calls_the_host_once_before_checking_its_expectation() {
    let text = format!(
        "{HDR}{SCHEMA}--- seed\n--- load generate: v1 seed: 7 mode: insert\n{GENERATED_PERSON}--- expect error: deliberately false\n"
    );
    let case = parse_case("generated", &text).unwrap();
    let (session, uri, _dir) = open_case_store(&case).await.unwrap();
    let host = RecordingHost::default();
    let result = execute_steps(
        &case,
        Path::new("unused.gqt"),
        false,
        session,
        &uri,
        None,
        &host,
        &host,
    )
    .await;
    assert!(result.err().unwrap().contains("load succeeded"));
    assert_eq!(
        *host.events.lock().unwrap(),
        ["started 1", "finished 1", "assertion \"failed\""]
    );
}

#[tokio::test]
async fn generated_append_partitions_publish_the_declared_number_of_commits() {
    for (rows, commits, batch) in [(5, 4, ""), (4097, 2, "    batch_rows: 4096\n")] {
        let recipe = GENERATED_PERSON
            .replace("rows: 1", &format!("rows: {rows}"))
            .replace("commits: 1\n", &format!("commits: {commits}\n{batch}"));
        let text = format!("{HDR}{SCHEMA}--- seed generate: v1 seed: 7\n{recipe}");
        let case = parse_case("generated", &text).unwrap();
        let (session, _, _dir) = open_case_store(&case).await.unwrap();
        assert_eq!(
            session.list_commits(Some("main")).await.unwrap().len(),
            commits + 1
        );
        let result = session
            .query(
                ReadTarget::branch("main"),
                QUERY.trim_start_matches("--- query\n"),
                "all",
                &omnigraph_compiler::ParamMap::default(),
            )
            .await
            .unwrap();
        assert_eq!(result.num_rows(), rows);
    }
}

#[tokio::test]
async fn generated_load_repeats_the_same_recipe_in_a_loop() {
    let text = format!(
        "{HDR}{SCHEMA}--- seed\n--- loop $i 0 3\n--- load generate: v1 seed: 7 mode: replace\n{GENERATED_PERSON}{EXPECT_OK}--- endloop\n"
    );
    let case = parse_case("generated", &text).unwrap();
    let (session, uri, _dir) = open_case_store(&case).await.unwrap();
    let host = RecordingHost::default();
    let session = execute_steps(
        &case,
        Path::new("unused.gqt"),
        false,
        session,
        &uri,
        None,
        &host,
        &host,
    )
    .await
    .unwrap();
    assert_eq!(
        host.events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.as_str() == "started 1")
            .count(),
        3
    );
    let result = session
        .query(
            ReadTarget::branch("main"),
            QUERY.trim_start_matches("--- query\n"),
            "all",
            &omnigraph_compiler::ParamMap::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.num_rows(), 1);
    assert!(
        parse_case(
            "generated",
            &text.replace("prefix: person-", "prefix: '${i}'")
        )
        .is_err()
    );
}

#[tokio::test]
async fn generated_load_observes_typed_errors_for_single_and_multiple_calls() {
    for count in [1, 2] {
        let recipe = GENERATED_PERSON
            .replace("rows: 1", &format!("rows: {count}"))
            .replace("commits: 1", &format!("commits: {count}"));
        let text = format!(
            "{HDR}{SCHEMA}--- seed\n--- load generate: v1 seed: 7 mode: insert branch: absent\n{recipe}--- expect error: absent\n"
        );
        let case = parse_case("generated", &text).unwrap();
        let (session, uri, _dir) = open_case_store(&case).await.unwrap();
        let host = RecordingHost::default();
        execute_steps(
            &case,
            Path::new("unused.gqt"),
            false,
            session,
            &uri,
            None,
            &host,
            &host,
        )
        .await
        .unwrap();
        assert_eq!(host.faults.load(std::sync::atomic::Ordering::Relaxed), 1);
    }
}

/// The first refusal's message, without its code and line.
fn refusal(stem: &str, text: &str) -> String {
    parse_case(stem, text)
        .expect_err("expected the case to be refused")
        .first()
        .message
        .clone()
}

/// The first refusal as `line N: message`, for the tests that pin the line.
fn refusal_at(stem: &str, text: &str) -> String {
    let errors = parse_case(stem, text).expect_err("expected the case to be refused");
    let first = errors.first();
    match first.line {
        Some(line) => format!("line {line}: {}", first.message),
        None => first.message.clone(),
    }
}

#[test]
fn parses_a_minimal_case() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}");
    let case = parse_case("minimal", &text).unwrap();
    assert_eq!(case.items.len(), 1);
    assert!(!case.needs_indices);
    assert_eq!(case.traversal, None);
}

#[test]
fn a_fault_section_is_refused() {
    let fault =
        "--- fault\nat: recovery.sidecar_write\noccurrence: 1\naction: fail\nscope: next_step\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{fault}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("there is no `--- fault` section"));
}

const DST_RUNNER: &str = "--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0]\n\n--- schema\nnode Person {\n    name: String @key\n}\n";
const BLOCK: &str = "--- concurrent scripted\nw1: query add() { replace Person { name: \"bob\" } }\nr1: query all() { match { $p: Person } return { $p.name } }\norder: w1 put __manifest/, r1, w1\n";
const BLOCK_EXPECT: &str = "--- expect\nw1: ok\nr1: ok\n";

#[test]
fn a_concurrent_block_parses_with_its_bare_expect() {
    let text = format!("{HDR}{DST_RUNNER}{SEED}{BLOCK}{BLOCK_EXPECT}");
    let case = parse_case("block", &text).unwrap();
    assert_eq!(case.items.len(), 1);
    assert!(case.needs_dst());
    let Item::Step(Step::Concurrent(step)) = &case.items[0] else {
        panic!("expected a concurrent step");
    };
    assert_eq!(step.ordinal, 1);
    assert_eq!(step.sessions.len(), 2);
    assert!(matches!(step.sessions[0].kind, SessionKind::Mutation));
    assert!(matches!(step.sessions[1].kind, SessionKind::Query));
    assert_eq!(step.sessions[0].name, "add");
    assert_eq!(step.order.len(), 3);
    assert_eq!(case.source_lines.get(&1), Some(&15));
}

const ENGINE_RUNNER: &str = "--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n--- schema\nnode Person {\n    name: String @key\n}\n";

#[test]
fn a_block_without_a_script_is_free_running_on_every_host() {
    let block = "--- concurrent\nw1: query add() { insert Person { name: \"bob\" } }\nr1: query all() { match { $p: Person } return { $p.name } }\n";
    let text = format!("{HDR}{ENGINE_RUNNER}{SEED}{block}{BLOCK_EXPECT}");
    let case = parse_case("free", &text).unwrap();
    assert!(!case.needs_dst());
    let Item::Step(Step::Concurrent(step)) = &case.items[0] else {
        panic!("expected a concurrent step");
    };
    assert!(step.is_free_running());
    assert!(step.order.is_empty());
    assert_eq!(step.sessions.len(), 2);
    assert_eq!(step.sessions[0].group, "w1");
    assert_eq!(step.sessions[0].label, "w1");
    assert_eq!(case.plain_passes(), 2);
    assert!(PlainHost.admit_case(&case).is_ok());
}

#[test]
fn a_worker_count_declares_one_session_per_worker_under_one_label() {
    let block = "--- concurrent\nwriter x3 on w${worker}: query put() { insert Person { name: \"bob\" } }\nreader: query all() { match { $p: Person } return { $p.name } }\n";
    let expect = "--- expect\nwriter: error: conflict\nreader: ok\n";
    let text = format!("{HDR}{ENGINE_RUNNER}{SEED}{block}{expect}");
    let case = parse_case("workers", &text).unwrap();
    let Item::Step(Step::Concurrent(step)) = &case.items[0] else {
        panic!("expected a concurrent step");
    };
    let labels: Vec<&str> = step.sessions.iter().map(|s| s.label.as_str()).collect();
    assert_eq!(labels, ["writer.0", "writer.1", "writer.2", "reader"]);
    let branches: Vec<&str> = step.sessions.iter().map(|s| s.branch.as_str()).collect();
    assert_eq!(branches, ["w0", "w1", "w2", "main"]);
    assert!(step.sessions.iter().take(3).all(|s| s.group == "writer"
        && s.expect
            == SessionExpect::Error {
                needle: "conflict".into()
            }));
    assert_eq!(step.sessions[3].expect, SessionExpect::Ok);
    let nine = parse_case(
        "nine",
        &format!(
            "{HDR}{ENGINE_RUNNER}{SEED}--- concurrent\nwriter x9: query put() {{ insert Person {{ name: \"bob\" }} }}\n--- expect\nwriter: ok\n"
        ),
    )
    .unwrap();
    assert_eq!(nine.plain_passes(), concurrent::PLAIN_PASSES);
    let over = admit_workers(&nine).unwrap_err();
    assert!(
        over.contains("at most 8 workers under one label; step 1 declares 9"),
        "{over}"
    );
    assert!(PlainHost.admit_case(&nine).is_err());
}

#[test]
fn a_recipe_or_a_merge_is_a_session_statement() {
    let recipe = "--- concurrent\nwriter x3: load generate: v1 seed: 42 mode: insert\n  tables:\n    - kind: node\n      name: Person\n      rows: 4\n      commits: 1\n      columns:\n        name: {kind: key, prefix: cw-, width: 3}\nreader: query all() { match { $p: Person } return { $p.name } }\n";
    let text = format!("{HDR}{ENGINE_RUNNER}{SEED}{recipe}--- expect\nwriter: ok\nreader: ok\n");
    let case = parse_case("recipe", &text).unwrap();
    let Item::Step(Step::Concurrent(step)) = &case.items[0] else {
        panic!("expected a concurrent step");
    };
    assert_eq!(step.sessions.len(), 4);
    let SessionKind::Load(recipe) = &step.sessions[0].kind else {
        panic!("expected a dealt recipe");
    };
    assert_eq!(step.sessions[2].label, "writer.2");
    assert_eq!(step.sessions[2].worker, Worker { index: 2, count: 3 });
    let SessionKind::Load(shared) = &step.sessions[1].kind else {
        panic!("expected the same dealt recipe");
    };
    assert!(Arc::ptr_eq(recipe, shared));
    assert!(matches!(step.sessions[3].kind, SessionKind::Query));

    let merge = "--- concurrent\nmerger x2: branch merge w${worker} into main\n";
    let text = format!("{HDR}{ENGINE_RUNNER}{SEED}{merge}--- expect\nmerger: ok\n");
    let case = parse_case("merge", &text).unwrap();
    let Item::Step(Step::Concurrent(step)) = &case.items[0] else {
        panic!("expected a concurrent step");
    };
    let SessionKind::Merge(merge) = &step.sessions[1].kind else {
        panic!("expected a merge session");
    };
    assert_eq!(
        *merge,
        MergeOp {
            source: "w1".into(),
            into: Some("main".into()),
            as_commit: false
        }
    );
    assert_eq!(step.sessions[1].name, "branch merge");
}

const BARE_RUNNER: &str = "--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n";
const PERSON: &str = "--- schema\nnode Person {\n    name: String @key\n}\n";
const SWEPT: &str =
    "--- bench\nwarmup_seconds: 2\nduration_seconds: 30\nrepetitions: 3\nsweep: { W: [2, 4, 8] }\n";

/// A case whose one block is `header` with a `writer` label of `workers`
/// (`x2`, `x${W}`) beside one reader, under the bench section `bench`.
fn block_case(bench: &str, header: &str, workers: &str) -> String {
    format!(
        "{HDR}{BARE_RUNNER}{bench}{PERSON}{SEED}{header}\nwriter {workers}: query put() {{ insert Person {{ name: \"bob\" }} }}\nreader: query all() {{ match {{ $p: Person }} return {{ $p.name }} }}\n--- expect\nwriter: ok\nreader: ok\n"
    )
}

#[test]
fn a_measured_block_runs_under_a_bench_section_whose_swept_name_binds_before_parsing() {
    let text = block_case(SWEPT, "--- concurrent measured", "x${W}");
    let case = parse_case("measured", &text).unwrap();
    assert_eq!(
        case.bench,
        Some(BenchSection {
            warmup_seconds: 2,
            duration_seconds: 30,
            repetitions: Some(3),
            sweep: Some(Sweep {
                name: "W".into(),
                values: vec![2, 4, 8]
            }),
        })
    );
    assert_eq!(case.swept(), Some(("W", 2)), "a bare parse binds the first");
    let block = case.measured_block().unwrap();
    assert_eq!(block.sessions.len(), 3);
    assert!(block.is_free_running() && !case.needs_dst());
    assert!(PlainHost.admit_case(&case).is_ok());
    assert!(
        case.steps()[0]
            .source
            .starts_with("--- concurrent measured\nwriter x${W}:"),
        "the case keeps the text as written"
    );

    let at_eight = parse_case_at("measured", &text, Some(8)).unwrap();
    assert_eq!(at_eight.swept(), Some(("W", 8)));
    assert_eq!(at_eight.measured_block().unwrap().sessions.len(), 9);
    let outside = parse_case_at("measured", &text, Some(3)).unwrap_err();
    assert!(
        outside
            .first()
            .message
            .contains("W = 3 is not a value of the sweep [2, 4, 8]")
    );

    let fixed = "--- bench\nduration_seconds: 5\n";
    let unswept = parse_case(
        "measured",
        &block_case(fixed, "--- concurrent measured", "x2"),
    )
    .unwrap();
    assert_eq!(unswept.swept(), None);
    assert_eq!(unswept.bench.as_ref().unwrap().warmup_seconds, 0);
    assert!(parse_case_at("measured", unswept.source(), Some(2)).is_err());
}

#[test]
fn a_measured_block_with_an_order_line_is_refused_under_its_own_header() {
    let fixed = "--- bench\nduration_seconds: 5\n";
    let text = block_case(fixed, "--- concurrent measured", "x2").replace(
        "--- expect\n",
        "order: writer start, reader start\n--- expect\n",
    );
    let refused = refusal_at("measured", &text);
    assert!(
        refused.starts_with(
            "line 18: `--- concurrent measured` is a free-running block and takes no `order:` line"
        ),
        "{refused}"
    );
}

#[test]
fn header_notes_repeat_and_continuation_lines_are_refused() {
    let text = format!(
        "# issue: 7\n# red_on: 2026-01-01, the run\n# notes: returned 8,\n# notes: not 20.\n{SCHEMA}{SEED}{QUERY}{EXPECT}"
    );
    parse_case("issue_7_notes", &text).unwrap();
    let text = format!(
        "# issue: 7\n# red_on: 2026-01-01, the run\n#   returned 8: not 20.\n{SCHEMA}{SEED}{QUERY}{EXPECT}"
    );
    assert!(refusal("issue_7_x", &text).contains("unknown header key"));
    for typo in [
        "# Traversal: indexed",
        "# traversal : indexed",
        "# traversal=csr",
    ] {
        let text = format!("{HDR}{typo}\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
        let reason = refusal("x", &text);
        assert!(
            reason.contains("unknown header key") || reason.contains("not `# <key>: <value>`"),
            "{typo}: {reason}"
        );
    }
}

#[test]
fn header_lines_are_accepted_only_in_canonical_form() {
    let keys = [
        "traversal",
        "Traversal",
        "TRAVERSAL",
        "traversa1",
        "traversal_",
        " traversal",
    ];
    let seps = [":", " :", "=", "", "::"];
    let leads = ["# ", "#", "#  ", " # "];
    let gaps = [" ", "", "  ", "\t"];
    let trails = ["", " ", "\t"];
    let canonical = canonical_header_line("traversal", "indexed");
    let mut lines = std::collections::BTreeSet::new();
    for lead in leads {
        for key in keys {
            for sep in seps {
                for gap in gaps {
                    for trail in trails {
                        lines.insert(format!("{lead}{key}{sep}{gap}indexed{trail}"));
                    }
                }
            }
        }
    }
    assert_eq!(lines.len(), 1320, "the typo space is 1320 distinct lines");
    let mut accepted = 0;
    for line in &lines {
        let text = format!("{HDR}{line}\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
        match parse_case("x", &text) {
            Ok(case) => {
                assert_eq!(line, &canonical, "accepted a non-canonical line");
                assert_eq!(case.traversal, Some("indexed"));
                accepted += 1;
            }
            Err(e) => assert_ne!(line, &canonical, "refused the canonical line: {e}"),
        }
    }
    assert_eq!(accepted, 1);
}

#[test]
fn refuses_missing_issue_header() {
    let text = format!("# notes: no anchor\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("# issue:"));
}

#[test]
fn refuses_numbered_issue_without_red_on() {
    let text = format!("# issue: 7\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("issue_7_x", &text).contains("red_on"));
}

#[test]
fn refuses_header_line_without_a_key() {
    let text = format!("# stray prose\n{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("not `# <key>: <value>`"));
}

#[test]
fn refuses_unknown_header_key() {
    let text = format!("{HDR}# owner: me\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("unknown header key"));
}

#[test]
fn refuses_bad_traversal_mode() {
    let text = format!("{HDR}# traversal: bogus\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("indexed"));
}

#[test]
fn refuses_non_header_line_before_first_section() {
    let text = format!("{HDR}stray\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("precede the first section"));
}

#[test]
fn refuses_comment_line_in_seed() {
    let text = format!("{HDR}{SCHEMA}--- seed\n# a comment\n{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("seed"));
}

#[test]
fn refuses_comment_line_in_expect_body() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}--- expect unordered\n# nope\n");
    assert!(refusal("x", &text).contains("expect"));
}

#[test]
fn refuses_seed_before_schema() {
    let text = format!("{HDR}{SEED}{SCHEMA}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("first section"));
}

#[test]
fn refuses_missing_seed_section() {
    let text = format!("{HDR}{SCHEMA}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("second section"));
}

#[test]
fn admits_case_without_a_query_or_mutate_step() {
    let text = format!("{HDR}{SCHEMA}{SEED}");
    assert!(parse_case("x", &text).unwrap().items.is_empty());
}

#[test]
fn admits_restart_only_step_list() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- restart\n");
    assert_eq!(parse_case("x", &text).unwrap().items.len(), 1);
}

/// `--- optimize` is a step like `--- restart`: bare, no body, no expect,
/// one ordinal, admitted on its own and inside a loop.
#[test]
fn admits_optimize_as_a_bare_step_without_an_expect() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- optimize\n");
    let case = parse_case("x", &text).unwrap();
    assert_eq!(case.items.len(), 1);
    assert!(matches!(
        case.items[0],
        Item::Step(Step::Optimize { ordinal: 1 })
    ));
    let between = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- optimize\n{QUERY}{EXPECT}");
    let steps = parse_case("x", &between).unwrap().steps();
    assert_eq!(
        steps.iter().map(|s| s.kind).collect::<Vec<_>>(),
        [StepKind::Query, StepKind::Optimize, StepKind::Query]
    );
    assert_eq!(steps[1].source, "--- optimize");
    let looped =
        format!("{HDR}{SCHEMA}{SEED}--- loop $i 0 2\n--- optimize\n{QUERY}{EXPECT}--- endloop\n");
    assert!(parse_case("x", &looped).is_ok());
    let expected = format!("{HDR}{SCHEMA}{SEED}--- optimize\n{EXPECT_OK}");
    assert!(
        refusal("x", &expected).contains("step to bind to"),
        "an expect after `--- optimize` has no step to complete"
    );
}

#[test]
fn schema_and_seed_are_optional_together() {
    let runner = SCHEMA.split_once("--- schema").unwrap().0;
    for steps in ["".to_string(), format!("{QUERY}{EXPECT}")] {
        assert!(parse_case("external", &format!("{HDR}{runner}{steps}")).is_ok());
    }
    for sections in [
        SEED.to_string(),
        format!("{QUERY}{EXPECT}--- schema\nnode Person {{ name: String @key }}\n{SEED}"),
        format!("{QUERY}{EXPECT}{SEED}"),
    ] {
        assert!(parse_case("external", &format!("{HDR}{runner}{sections}")).is_err());
    }
}

#[test]
fn a_section_runs_its_last_declaration_after_the_reads_it_calls() {
    let two = "--- query\nquery a() {\n    match { $p: Person }\n    return { $p }\n}\nquery b() {\n    match { from a() }\n    return { $p.name }\n}\n";
    let case = parse_case("x", &format!("{HDR}{SCHEMA}{SEED}{two}{EXPECT}")).unwrap();
    let Some(Item::Step(Step::Query(step))) = case.items.first() else {
        panic!("one query step");
    };
    assert_eq!(step.name, "b");
    let mutation_first = "--- query\nquery ins($n: String) {\n    replace Person { name: $n }\n}\nquery b() {\n    match { $p: Person }\n    return { $p.name }\n}\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{mutation_first}{EXPECT}");
    assert!(refusal("x", &text).contains("a mutation declaration is the last or none"));
}

#[test]
fn refuses_mutation_declaration_under_query() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- query\nquery ins($n: String) {{\n    replace Person {{ name: $n }}\n}}\n{EXPECT}"
    );
    assert!(refusal("x", &text).contains("use `--- mutate`"));
}

/// A branch control read is a `--- query` rows step whose shape is its own:
/// it carries no shape section, takes `${name}` for a bound commit in its
/// sides and its expected rows, and is refused under `--- mutate`, with an
/// unbound name, or with a shape section.
#[test]
fn branch_read_steps_parse_and_refuse() {
    const BIND: &str = "--- mutate\nquery ins() {\n    replace Person { name: \"bob\" }\n}\n--- expect ok\n--- bind commit $c\n";
    let accepted = format!(
        "{HDR}{SCHEMA}{SEED}{BIND}\
         --- query\nbranch diff \"${{c}}\" to main\n--- expect ordered\n\
         --- query\nbranch merge-base main\n--- expect ordered\n\
         {{\"source\": \"main\", \"target\": \"main\", \"source_commit_id\": \"${{c}}\", \"target_commit_id\": \"${{c}}\", \"merge_base_commit_id\": \"${{c}}\"}}\n\
         --- query\nbranch merge main dry run\n--- expect error: nothing\n"
    );
    let case = parse_case("x", &accepted).unwrap();
    let reads = case
        .items
        .iter()
        .filter(|item| matches!(item, Item::Step(Step::BranchRead(_))))
        .count();
    assert_eq!(reads, 3);

    for (step, want) in [
        (
            "--- mutate\nbranch diff feature\n--- expect ok\n".to_string(),
            "`branch diff` under `--- mutate` is refused; use `--- query`",
        ),
        (
            "--- query\nbranch diff \"${x}\" to main\n--- expect ordered\n".to_string(),
            "`${x}` is not bound; `--- bind commit $x` must precede this step",
        ),
        (
            "--- query\nbranch merge-base feature\n--- expect ok\n".to_string(),
            "`branch merge-base` takes `unordered`, `ordered`, or `error:`",
        ),
    ] {
        let text = format!("{HDR}{SCHEMA}{SEED}{step}");
        assert_eq!(refusal("x", &text), want, "{step}");
    }
    let shaped = format!(
        "{HDR}{SCHEMA}{SEED}--- query\nbranch merge feature dry run\n--- expect ordered\n--- expect shape\noutcome: String\n"
    );
    assert!(
        refusal("x", &shaped)
            .contains("answers its own columns; drop the `--- expect shape` section"),
        "{shaped}"
    );
}

const CREATE: &str = "--- mutate\nbranch create b0\n--- expect ok\n";
const LIST: &str = "--- query\nbranch list\n--- expect unordered\n{\"name\": \"b0\"}\n{\"name\": \"main\"}\n--- expect shape\nname: String\n";

/// The four refusals a statement step carries: the wrong section word for a
/// control write and for `branch list`, the `branch:` argument, `--- params`.
/// One input per arm; `branch_statement_lifecycle.gqt` runs the accepted ones.
#[test]
fn statement_step_refusals() {
    for (step, want) in [
        (
            format!("--- query\nbranch create b0\n{EXPECT}"),
            "a control write under `--- query` is refused; use `--- mutate`",
        ),
        (
            format!("--- mutate\nbranch list\n{EXPECT_OK}"),
            "`branch list` under `--- mutate` is refused; use `--- query`",
        ),
        (
            format!("--- mutate branch: main\nbranch create b0\n{EXPECT_OK}"),
            "a branch statement names its branches itself; drop the `branch:` argument",
        ),
        (
            format!("--- mutate\nbranch create b0\n{PARAMS}{EXPECT_OK}"),
            "a branch statement takes no params",
        ),
    ] {
        let text = format!("{HDR}{SCHEMA}{SEED}{step}");
        assert_eq!(refusal("x", &text), want, "{step}");
    }
}

/// The section word ends at the first space or tab, so a tab-separated
/// argument parses as the space-separated one does.
#[test]
fn step_header_word_ends_at_a_space_or_a_tab() {
    for sep in [' ', '\t'] {
        let text = format!(
            "{HDR}{SCHEMA}{SEED}--- query{sep}branch: main\n{}{EXPECT}",
            QUERY.trim_start_matches("--- query\n")
        );
        let case = parse_case("x", &text).unwrap_or_else(|e| panic!("{sep:?}: {e}"));
        match &case.items[0] {
            Item::Step(Step::Query(step)) => assert_eq!(step.branch, "main", "{sep:?}"),
            other => panic!("{sep:?}: {other:?}"),
        }
    }
}

/// The header argument's grammar: bare, or exactly `branch: <name>` with
/// `rest` trimmed and the trimmed remainder as the name; any other `rest`
/// is refused with the grammar, and a `branch:` with nothing after it too.
#[test]
fn step_header_takes_only_a_branch_argument() {
    for (rest, want) in [
        ("", None),
        ("branch: b0", Some("b0")),
        ("branch:b0", Some("b0")),
        (" branch: b0", Some("b0")),
        ("branch:   review/x  ", Some("review/x")),
    ] {
        assert_eq!(
            parse_step_branch("query", rest).unwrap().as_deref(),
            want,
            "{rest:?}"
        );
    }
    assert_eq!(
        parse_step_branch("query", "branches: b0").unwrap_err(),
        "`--- query` takes no arguments but `branch: <name>`, got `branches: b0`"
    );
    assert_eq!(
        parse_step_branch("query", "branch:").unwrap_err(),
        "`--- query branch:` needs a branch name"
    );
}

/// A `--- mutate` header takes `branch:`, `from:` and `if_commit:`, in any
/// order and each once; a value may follow its key with or without a space.
#[test]
fn mutate_header_takes_a_branch_a_base_and_a_named_head() {
    let target = |branch: Option<&str>, from: Option<&str>, if_commit: Option<&str>| MutateTarget {
        branch: branch.map(str::to_string),
        from: from.map(str::to_string),
        if_commit: if_commit.map(str::to_string),
    };
    for (rest, want) in [
        ("", target(None, None, None)),
        ("branch: b0", target(Some("b0"), None, None)),
        ("branch:b0", target(Some("b0"), None, None)),
        (
            "  branch:   review/x  ",
            target(Some("review/x"), None, None),
        ),
        (
            "branch: b0 from: main",
            target(Some("b0"), Some("main"), None),
        ),
        ("from: main", target(None, Some("main"), None)),
        (
            "if_commit: $c from: main branch: b0",
            target(Some("b0"), Some("main"), Some("c")),
        ),
        (
            "branch: b0 if_commit:$c",
            target(Some("b0"), None, Some("c")),
        ),
    ] {
        assert_eq!(parse_mutate_target(rest).unwrap(), want, "{rest:?}");
    }
    for (rest, want) in [
        (
            "branches: b0",
            "`--- mutate` takes no arguments but `branch: <name>`, `from: <base>` and `if_commit: $name`, got `branches: b0`",
        ),
        (
            "branch: b0 main",
            "`--- mutate` takes no arguments but `branch: <name>`, `from: <base>` and `if_commit: $name`, got `branch: b0 main`",
        ),
        ("branch:", "`--- mutate branch:` needs a branch name"),
        ("branch: b0 from:", "`--- mutate from:` needs a branch name"),
        (
            "if_commit:",
            "`--- mutate if_commit:` needs a bound name, `$name`",
        ),
        (
            "if_commit: c",
            "`--- mutate if_commit: c` must name a binding, $[a-z][a-z0-9_]*",
        ),
        ("branch: a branch: b", "`--- mutate` takes `branch:` once"),
        ("from: a from: b", "`--- mutate` takes `from:` once"),
    ] {
        assert_eq!(parse_mutate_target(rest).unwrap_err(), want, "{rest:?}");
    }
}

#[test]
fn refuses_outcome_on_any_step_but_a_merge() {
    let outcome = "--- expect outcome: merged\n";
    for (step, want) in [
        (
            "--- query\nbranch list\n",
            "`branch list` takes `unordered`, `ordered`, or `error:`",
        ),
        (
            "--- mutate\nbranch create b0\n",
            "`expect outcome:` is accepted on a `branch merge` step only",
        ),
        (
            QUERY,
            "`expect outcome:` is accepted on a `branch merge` step only",
        ),
    ] {
        let text = format!("{HDR}{SCHEMA}{SEED}{step}{outcome}");
        assert_eq!(refusal("x", &text), want, "{step}");
    }
}

#[test]
fn outcome_takes_the_three_merge_words() {
    for (word, want) in [
        ("already_up_to_date", MergeOutcome::AlreadyUpToDate),
        ("fast_forward", MergeOutcome::FastForward),
        ("merged", MergeOutcome::Merged),
    ] {
        let text = format!(
            "{HDR}{SCHEMA}{SEED}--- mutate\nbranch merge b0 into main\n--- expect outcome: {word}\n"
        );
        let case = parse_case("x", &text).unwrap();
        let [Item::Step(Step::Control(step))] = case.items.as_slice() else {
            panic!("expected one control step, got {:?}", case.items);
        };
        let ControlWrite::Merge {
            source,
            into,
            as_commit: _,
            expect: MergeExpect::Outcome(got),
            plan: _,
        } = &step.write
        else {
            panic!(
                "expected a merge with an outcome expect, got {:?}",
                step.write
            );
        };
        assert_eq!(
            (source.as_str(), into.as_deref(), *got),
            ("b0", Some("main"), want)
        );
    }
    let text =
        format!("{HDR}{SCHEMA}{SEED}--- mutate\nbranch merge b0\n--- expect outcome: conflicted\n");
    assert_eq!(
        refusal("x", &text),
        "`expect outcome:` takes `already_up_to_date`, `fast_forward`, or `merged`, got `conflicted`"
    );
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- mutate\nbranch merge b0\n--- expect outcome: merged\nbody\n"
    );
    assert!(refusal("x", &text).contains("carries no body"));
    let text = format!("{HDR}{SCHEMA}{SEED}--- mutate\nbranch merge b0\n--- expect outcome:\n");
    assert_eq!(
        refusal("x", &text),
        "`expect outcome:` needs a word: `already_up_to_date`, `fast_forward`, or `merged`"
    );
}

#[test]
fn refuses_affected_and_rows_on_a_control_write() {
    for (stmt, name) in [
        ("branch create b0", "branch create"),
        ("branch merge b0", "branch merge"),
    ] {
        let text = format!(
            "{HDR}{SCHEMA}{SEED}--- mutate\n{stmt}\n--- expect affected: nodes=0 edges=0\n"
        );
        assert_eq!(
            refusal("x", &text),
            format!("`expect affected:` is refused on a control write; `{name}` carries no counts")
        );
        let text = format!("{HDR}{SCHEMA}{SEED}--- mutate\n{stmt}\n--- expect unordered\n");
        assert_eq!(
            refusal("x", &text),
            format!("a control write takes `ok` or `error:`; `{name}` returns no rows")
        );
    }
}

#[test]
fn branch_list_takes_rows_or_error_and_needs_a_shape() {
    for mode in ["--- expect ok\n", "--- expect affected: nodes=0 edges=0\n"] {
        let text = format!("{HDR}{SCHEMA}{SEED}--- query\nbranch list\n{mode}");
        assert_eq!(
            refusal("x", &text),
            "`branch list` takes `unordered`, `ordered`, or `error:`",
            "{mode}"
        );
    }
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- query\nbranch list\n--- expect ordered\n{{\"name\": \"main\"}}\n"
    );
    assert!(refusal("x", &text).contains("needs an `--- expect shape` section"));
    let text = format!("{HDR}{SCHEMA}{SEED}--- query\nbranch list\n--- expect error: boom\n");
    let case = parse_case("x", &text).unwrap();
    assert!(matches!(
        case.items.as_slice(),
        [Item::Step(Step::List(ListStep {
            expect: QueryExpect::Error { .. },
            ..
        }))]
    ));
    let text = format!("{HDR}{SCHEMA}{SEED}{CREATE}{LIST}");
    let case = parse_case("x", &text).unwrap();
    assert_eq!(case.items.len(), 2);
    let text = format!("{HDR}{SCHEMA}{SEED}{LIST}--- expect plan\npass projection_pushdown\n");
    let error = refusal("x", &text);
    assert!(
        error.contains("`--- expect plan` is supported only on query steps"),
        "{error}"
    );
}

/// A quoted statement name carries `${` past the compiler (`string_char`
/// admits everything but `"` and `\`), so the runner's own `${` fence is
/// what refuses it, naming the line.
#[test]
fn refuses_substitution_marker_in_a_statement_body() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- foreach $i a b\n--- mutate\nbranch create \"${{i}}\"\n{EXPECT_OK}--- endloop\n"
    );
    assert_eq!(
        refusal_at("x", &text),
        "line 16: `${` may appear only inside a params or expect body"
    );
}

const PROPOSE: &str = "--- mutate\nquery propose() as commit {\n    replace Person { name: \"bob\" }\n}\n--- expect ok\n";
const BIND: &str = "--- bind commit $c\n";

/// `--- bind commit $name` attaches to the write before it, a `snapshot:
/// $name` header and a quoted `"${name}"` commit operand consume it, and
/// the `${` fence admits exactly that operand.
#[test]
fn bind_commit_names_a_write_and_its_consumers_resolve_it() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{PROPOSE}{BIND}--- query snapshot: $c\n{}{EXPECT}--- mutate\ncommit publish \"${{c}}\"\n{EXPECT_OK}--- mutate\nbranch merge b0 as commit\n--- expect outcome: merged\n--- bind commit $m\n--- mutate\ncommit drop \"${{m}}\"\n{EXPECT_OK}",
        QUERY.trim_start_matches("--- query\n")
    );
    let case = parse_case("x", &text).unwrap();
    let [
        Item::Step(Step::Mutate(propose)),
        Item::Step(Step::Query(read)),
        Item::Step(Step::Control(publish)),
        Item::Step(Step::Control(merge)),
        Item::Step(Step::Control(drop)),
    ] = case.items.as_slice()
    else {
        panic!("expected five steps, got {:?}", case.items);
    };
    assert_eq!(propose.bind.as_deref(), Some("c"));
    assert_eq!(read.snapshot.as_deref(), Some("c"));
    assert_eq!(read.branch, "main");
    assert!(matches!(
        &publish.write,
        ControlWrite::Publish { graph_commit_id, .. } if graph_commit_id == "${c}"
    ));
    assert_eq!(publish.bind, None);
    assert_eq!(merge.bind.as_deref(), Some("m"));
    assert!(matches!(
        &drop.write,
        ControlWrite::Drop { graph_commit_id, .. } if graph_commit_id == "${m}"
    ));
    let mut bindings = Bindings::new();
    bindings.insert("c".into(), "hb1-c".into());
    assert_eq!(resolve_operand("${c}", &bindings).unwrap(), "hb1-c");
    assert_eq!(resolve_operand("literal", &bindings).unwrap(), "literal");
    assert_eq!(
        resolve_operand("${m}", &bindings).unwrap_err(),
        "`${m}` is not bound at this step"
    );
    assert_eq!(
        bound_snapshot(read, &bindings).unwrap().as_deref(),
        Some("hb1-c")
    );
}

/// A step says whether its write stays unpublished and whether a drop names
/// a commit the case bound; the benchmark's served admission reads both.
#[test]
fn as_commit_and_bound_drop_are_visible_per_step() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{PROPOSE}{BIND}--- mutate\ncommit drop \"${{c}}\"\n{EXPECT_OK}--- mutate\nquery publish_bob() {{\n    replace Person {{ name: \"carol\" }}\n}}\n{EXPECT_OK}--- mutate\nbranch merge b0 as commit\n--- expect outcome: merged\n--- mutate\nbranch merge b0\n--- expect outcome: merged\n--- mutate\ncommit drop \"hb1-literal\"\n{EXPECT_OK}{QUERY}{EXPECT}"
    );
    let case = parse_case("x", &text).unwrap();
    let want = [
        ("the `as commit` mutation", true, false),
        ("drop of the bound commit", false, true),
        ("a published mutation", false, false),
        ("the `as commit` merge", true, false),
        ("a published merge", false, false),
        ("drop of a literal id", false, false),
        ("a read", false, false),
    ];
    assert_eq!(case.items.len(), want.len());
    for (item, (label, as_commit, drops_bound)) in case.items.iter().zip(want) {
        let Item::Step(step) = item else {
            panic!("{label}: no loop in this case");
        };
        assert_eq!(step.as_commit(), as_commit, "{label}: as_commit");
        assert_eq!(
            step.drops_bound_commit(),
            drops_bound,
            "{label}: drops_bound_commit"
        );
    }
}

/// Every misplacement of a binding is refused with the rule it broke.
#[test]
fn bind_commit_refusals() {
    for (steps, want) in [
        (
            format!("{QUERY}{EXPECT}{BIND}"),
            "`--- bind commit` follows a query step; bind a mutation, a `branch merge`, or a `commit publish`",
        ),
        (
            format!("{MUTATE}{PARAMS}--- expect error: nope\n{BIND}"),
            "`--- bind commit` follows a write expected to fail; a refused write binds nothing",
        ),
        (
            format!("{CREATE}{BIND}"),
            "`--- bind commit` follows `branch create`, which publishes no commit; bind a mutation, a `branch merge`, or a `commit publish`",
        ),
        (
            format!("{PROPOSE}{BIND}{BIND}"),
            "`--- bind commit $c` is declared twice; one binding per name",
        ),
        (
            format!("{PROPOSE}{BIND}--- bind commit $d\n"),
            "one write step binds one name",
        ),
        (
            format!("{PROPOSE}--- bind commit c\n"),
            "`--- bind commit c`: a name is $[a-z][a-z0-9_]*",
        ),
        (
            format!("{PROPOSE}--- bind $c\n"),
            "`--- bind` must be `bind commit $name`",
        ),
        (
            format!("{PROPOSE}--- bind commit $c\nbody\n"),
            "`--- bind` carries no body",
        ),
        (
            format!("--- mutate\ncommit publish \"${{c}}\"\n{EXPECT_OK}"),
            "`${c}` is not bound; `--- bind commit $c` must precede this step",
        ),
        (
            format!(
                "--- query snapshot: $c\n{}{EXPECT}",
                QUERY.trim_start_matches("--- query\n")
            ),
            "`snapshot: $c` is not bound; `--- bind commit $c` must precede this step",
        ),
        (
            format!("{PROPOSE}{BIND}--- query snapshot: $c\nbranch list\n{EXPECT}"),
            "`snapshot:` selects a query declaration's read target; a statement takes no target",
        ),
        (
            format!(
                "--- mutate snapshot: $c\n{}",
                MUTATE.trim_start_matches("--- mutate\n")
            ),
            "`--- mutate` takes no arguments but `branch: <name>`, `from: <base>` and `if_commit: $name`, got `snapshot: $c`",
        ),
        (
            format!(
                "--- mutate if_commit: $c\n{}",
                MUTATE.trim_start_matches("--- mutate\n")
            ),
            "`if_commit: $c` is not bound; `--- bind commit $c` must precede this step",
        ),
        (
            format!("{PROPOSE}{BIND}--- mutate if_commit: $c\nbranch create b\n{EXPECT_OK}"),
            "`from:` and `if_commit:` apply to a mutation declaration; a statement takes neither",
        ),
        (
            format!("--- mutate from: main\nbranch create b\n{EXPECT_OK}"),
            "`from:` and `if_commit:` apply to a mutation declaration; a statement takes neither",
        ),
        (
            format!("--- mutate from: main\nset merge_lineage = off;\n{EXPECT_OK}"),
            "`from:` and `if_commit:` apply to a mutation declaration; a statement takes neither",
        ),
        (
            format!(
                "--- query snapshot:\n{}",
                QUERY.trim_start_matches("--- query\n")
            ),
            "`--- query snapshot:` needs a bound name, `$name`",
        ),
        (
            format!(
                "--- query snapshot: c\n{}",
                QUERY.trim_start_matches("--- query\n")
            ),
            "`--- query snapshot: c` must name a binding, $[a-z][a-z0-9_]*",
        ),
        (
            format!("--- foreach $i a b\n{PROPOSE}{BIND}--- endloop\n"),
            "`--- bind` inside a loop is refused; a binding is one id for the case",
        ),
        (
            BIND.to_string(),
            "`--- bind commit` has no write step to follow",
        ),
    ] {
        let text = format!("{HDR}{SCHEMA}{SEED}{steps}");
        assert_eq!(refusal("x", &text), want, "{steps}");
    }
}

#[test]
fn bind_fence_admits_only_a_whole_quoted_commit_operand() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{PROPOSE}{BIND}--- mutate\nbranch create \"${{c}}\"\n{EXPECT_OK}"
    );
    assert_eq!(
        refusal_at("x", &text),
        "line 21: `${` may appear only inside a params or expect body"
    );
}

const ROOT: &str = "--- mutate\nquery root() as unattached branch {\n    replace Person { name: \"bob\" }\n}\n--- expect ok\n--- bind commit $r\n";
const CHILD: &str = "--- mutate\nquery child() as unattached branch on \"${r}\" {\n    replace Person { name: \"carol\" }\n}\n--- expect ok\n";

/// A whole quoted `on "${name}"` base operand needs its binding first, is the
/// id in the compiled source, and admits no other `${` in the body; a params
/// body spells a bound name; a header records whether it spelled `branch:`.
#[test]
fn unattached_base_operand_resolves_its_binding() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{ROOT}{CHILD}--- mutate branch: feature\nquery by_param($base: String) as unattached branch on $base {{\n    replace Person {{ name: \"dave\" }}\n}}\n--- params\n{{\"base\": \"${{r}}\"}}\n{EXPECT_OK}"
    );
    let case = parse_case("x", &text).unwrap();
    let [
        Item::Step(Step::Mutate(root)),
        Item::Step(Step::Mutate(child)),
        Item::Step(Step::Mutate(by_param)),
    ] = case.items.as_slice()
    else {
        panic!("expected three mutate steps, got {:?}", case.items);
    };
    assert_eq!(root.base_binding, None);
    assert!(!root.branch_spelled);
    assert_eq!(child.base_binding.as_deref(), Some("r"));
    assert!(!child.branch_spelled);
    assert_eq!(by_param.base_binding, None);
    assert!(by_param.branch_spelled);
    assert_eq!(by_param.branch, "feature");
    let mut bindings = Bindings::new();
    assert_eq!(
        bound_source(child, &bindings).unwrap_err(),
        "`${r}` is not bound at this step"
    );
    bindings.insert("r".into(), "hb1-r".into());
    let source = bound_source(child, &bindings).unwrap();
    assert!(
        source.contains("as unattached branch on \"hb1-r\" {"),
        "{source}"
    );
    assert!(!source.contains("${"));
    assert_eq!(bound_source(root, &bindings).unwrap(), root.source.as_str());
    let params = build_params(
        by_param.params_raw.as_ref(),
        &by_param.ast_params,
        None,
        &bindings,
    )
    .unwrap();
    assert_eq!(params.get("base"), Some(&Literal::String("hb1-r".into())));
    assert_eq!(
        refusal("x", &format!("{HDR}{SCHEMA}{SEED}{CHILD}")),
        "`${r}` is not bound; `--- bind commit $r` must precede this step"
    );
    let elsewhere = CHILD.replace("name: \"carol\"", "name: \"${r}\"");
    assert_eq!(
        refusal_at("x", &format!("{HDR}{SCHEMA}{SEED}{ROOT}{elsewhere}")),
        "line 21: `${` may appear only inside a params or expect body"
    );
    let unbound_param =
        format!("{HDR}{SCHEMA}{SEED}{MUTATE}--- params\n{{\"n\": \"${{r}}\"}}\n{EXPECT_OK}");
    assert_eq!(
        refusal("x", &unbound_param),
        "`${` in a params or expect body is refused outside a loop"
    );
}

/// The `branch:` argument routes a declaration step to its branch and a
/// `branch list` rows step is compared and shape-checked as a read step;
/// what this pins is the `outcome:` mismatch, which names both words.
#[tokio::test]
async fn statement_steps_run_against_the_embedded_handle() {
    let on_b0 = QUERY.replace("--- query", "--- query branch: b0");
    let ins_b0 = MUTATE.replace("--- mutate", "--- mutate branch: b0");
    let both = "--- expect unordered\n{\"p.name\": \"alice\"}\n{\"p.name\": \"bob\"}\n--- expect shape\np.name: String\n";
    let list_ordered = LIST.replace("unordered", "ordered");
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{CREATE}{ins_b0}{PARAMS}--- expect affected: nodes=1 edges=0\n{on_b0}{both}{QUERY}{EXPECT}{list_ordered}\
         --- mutate\nbranch merge b0\n--- expect outcome: already_up_to_date\n"
    );
    let case = parse_case("x", &text).unwrap();
    let err = execute_case(&case, Path::new("unused.gqt"), false)
        .await
        .unwrap_err();
    assert_eq!(
        err,
        "step 6 (branch merge): merge outcome mismatch: expected `already_up_to_date`, got `fast_forward`"
    );
}

#[tokio::test]
async fn branch_list_shape_and_rows_are_blessed_like_a_read_step() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bless_list.gqt");
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{CREATE}--- query\nbranch list\n--- expect unordered\n--- expect shape\n"
    );
    std::fs::write(&path, &text).unwrap();
    let case = parse_case("bless_list", &text).unwrap();
    let err = execute_case(&case, &path, true).await.unwrap_err();
    assert!(
        err.contains("names 0 column(s), the executor returned 1"),
        "got: {err}"
    );
    let blessed = std::fs::read_to_string(&path).unwrap();
    assert!(
        blessed.ends_with("--- expect shape\nname: String\n"),
        "got: {blessed}"
    );
    let case = parse_case("bless_list", &blessed).unwrap();
    let err = execute_case(&case, &path, true).await.unwrap_err();
    assert!(err.contains("row mismatch"), "got: {err}");
    let blessed = std::fs::read_to_string(&path).unwrap();
    assert!(
        blessed.contains("{\"name\":\"b0\"}\n{\"name\":\"main\"}\n"),
        "got: {blessed}"
    );
    let case = parse_case("bless_list", &blessed).unwrap();
    execute_case(&case, &path, false).await.unwrap();
}

#[test]
fn refuses_read_declaration_under_mutate() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- mutate\nquery all() {{\n    match {{ $p: Person }}\n    return {{ $p.name }}\n}}\n{EXPECT_OK}"
    );
    assert!(refusal("x", &text).contains("use `--- query`"));
}

#[test]
fn refuses_bare_expect() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}--- expect\n");
    assert!(refusal("x", &text).contains("mode word"));
}

#[test]
fn refuses_error_expect_without_substring() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}--- expect error:\n");
    assert!(refusal("x", &text).contains("substring"));
}

#[test]
fn refuses_error_expect_with_body() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}--- expect error: boom\nbody\n");
    assert!(refusal("x", &text).contains("carries no body"));
}

#[test]
fn refuses_affected_expect_missing_a_count() {
    let text = format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}--- expect affected: nodes=1\n");
    assert!(refusal("x", &text).contains("nodes=<N> edges=<M>"));
}

#[test]
fn refuses_unknown_expect_mode() {
    for (prior, mode) in [("", "sorted"), (EXPECT, "same as v1")] {
        let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{prior}--- expect {mode}\n");
        assert!(refusal("x", &text).contains(&format!("unknown expect mode `{mode}`")));
    }
}

#[test]
fn refuses_row_expect_on_a_mutate_step() {
    let text = format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{EXPECT}");
    assert!(refusal("x", &text).contains("carry no rows"));
}

#[test]
fn refuses_ok_expect_on_a_query_step() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT_OK}");
    assert!(refusal("x", &text).contains("a query step takes"));
}

const SKIP: &str = "--- reference skipped: a stated reason\n";

/// The reason of each query step's `--- reference skipped:`, in order.
fn skips(case: &Case) -> Vec<Option<String>> {
    case.items
        .iter()
        .map(|item| match item {
            Item::Step(Step::Query(step)) => step.reference_skipped.clone(),
            other => panic!("expected query steps, got {other:?}"),
        })
        .collect()
}

#[test]
fn reference_skipped_follows_a_read_steps_last_expect() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}{SKIP}{QUERY}{EXPECT}");
    let case = parse_case("x", &text).unwrap();
    assert_eq!(skips(&case), [Some("a stated reason".to_string()), None]);
    let after_plan = format!(
        "{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- expect plan\nscan Person as $p: no filter\n{SKIP}"
    );
    let case = parse_case("x", &after_plan).unwrap();
    let Some(Item::Step(Step::Query(step))) = case.items.first() else {
        panic!("first item is the query step");
    };
    assert!(step.reference_skipped.is_some() && step.plan.is_some());
    let after_error = format!(
        "{HDR}{SCHEMA}{SEED}{QUERY}--- expect error: boom\n{SKIP}{QUERY}--- expect error: boom\n"
    );
    let case = parse_case("x", &after_error).unwrap();
    assert_eq!(skips(&case), [Some("a stated reason".to_string()), None]);
    let in_a_loop =
        format!("{HDR}{SCHEMA}{SEED}--- loop $i 0 2\n{QUERY}{EXPECT}{SKIP}--- endloop\n");
    let case = parse_case("x", &in_a_loop).unwrap();
    let Some(Item::Loop { steps, .. }) = case.items.first() else {
        panic!("first item is the loop");
    };
    assert!(matches!(&steps[0], Step::Query(step) if step.reference_skipped.is_some()));
    assert_eq!(
        case.reference_skips(),
        ["step 1 (line 15): reference skipped: a stated reason"]
    );
}

#[test]
fn reference_skipped_is_refused_off_a_read_step_or_without_a_reason() {
    for text in [
        format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{SKIP}"),
        format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{EXPECT_OK}{SKIP}"),
    ] {
        let refused = refusal("x", &text);
        assert!(refused.contains("refused on a mutate step"), "{refused}");
    }
    let rows = "--- expect unordered\n{\"p.name\": \"alice\"}\n";
    for (text, needle) in [
        (
            format!("{HDR}{SCHEMA}{SEED}{QUERY}{SKIP}{SHAPE}"),
            "must directly follow",
        ),
        (
            format!("{HDR}{SCHEMA}{SEED}{QUERY}{rows}{SKIP}{SHAPE}"),
            "needs an `--- expect shape`",
        ),
        (
            format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}{SKIP}{SKIP}"),
            "must directly follow",
        ),
        (
            format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}{SKIP}{{\"p.name\": \"alice\"}}\n"),
            "carries no body",
        ),
        (
            format!("{HDR}{SCHEMA}{SEED}{CREATE}{LIST}{SKIP}"),
            "query declaration step only",
        ),
        (
            format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- reference skipped:\n"),
            "names no reason",
        ),
        (
            format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- reference skipped:   \n"),
            "names no reason",
        ),
        (
            format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- reference compared\n"),
            "one form is `--- reference skipped: <reason>`",
        ),
        (
            format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- expect same as reference\n"),
            "unknown expect mode",
        ),
    ] {
        let errors = parse_case("x", &text).expect_err("expected the case to be refused");
        let first = errors.first();
        assert!(
            first.message.contains(needle),
            "{needle}: {}",
            first.message
        );
        assert!(first.fix.is_some(), "{needle}: no fix");
    }
}

#[test]
fn the_reference_comparison_judges_rows_and_refusals() {
    let a = serde_json::json!({"p.name": "alice"});
    let b = serde_json::json!({"p.name": "bob"});
    let rows = |rows: &[Value], ordered| Ok((rows.to_vec(), ordered));
    let runtime = |code: &str| {
        Err(ReferenceRefusal::Runtime {
            code: code.into(),
            message: "refused".into(),
        })
    };
    let input = || Err(ReferenceRefusal::Input("a parameter".into()));
    // Rows compare as the step's expect does: as bags, or in order.
    judge_reference(
        &Ok(vec![a.clone(), b.clone()]),
        &rows(&[b.clone(), a.clone()], false),
    )
    .unwrap();
    let moved = judge_reference(
        &Ok(vec![a.clone(), b.clone()]),
        &rows(&[b.clone(), a.clone()], true),
    )
    .unwrap_err();
    assert!(
        moved.contains(
            "the engine and the reference disagree (expected = reference, actual = engine)"
        ),
        "{moved}"
    );
    let missing = judge_reference(
        &Ok(vec![a.clone(), b.clone()]),
        &rows(std::slice::from_ref(&a), false),
    )
    .unwrap_err();
    assert!(
        missing.contains("reference: [") && missing.contains("engine: [{\"p.name\":\"alice\"}]"),
        "{missing}"
    );
    // Rows compare bit for bit: a float's sign of zero and every digit
    // count, as a NaN's bits do, and an integer is not a float.
    for (reference, engine) in [
        (
            serde_json::json!({"n": -0.0}),
            serde_json::json!({"n": 0.0}),
        ),
        (
            serde_json::json!({"n": 0.1}),
            serde_json::json!({"n": 0.1 + 1e-13}),
        ),
        (serde_json::json!({"n": 2}), serde_json::json!({"n": 2.0})),
        (
            serde_json::json!({"l": [1.0, -0.0]}),
            serde_json::json!({"l": [1.0, 0.0]}),
        ),
    ] {
        let differ =
            judge_reference(&Ok(vec![reference.clone()]), &rows(&[engine], false)).unwrap_err();
        assert!(differ.contains("compared bit for bit"), "{differ}");
        judge_reference(
            &Ok(vec![reference.clone()]),
            &rows(std::slice::from_ref(&reference), false),
        )
        .unwrap();
    }
    assert_ne!(
        exact_row(&serde_json::json!({"n": -0.0})),
        exact_row(&serde_json::json!({"n": 0.0}))
    );
    // An `E` refusal needs the same code; an input refusal an input
    // refusal; a resource bound the reference's rows.
    let coded = Err(EngineRefusal::Coded("E2"));
    judge_reference(&runtime("E2"), &coded).unwrap();
    for reference in [runtime("E1"), input(), Ok(vec![a.clone()])] {
        let refused = judge_reference(&reference, &coded).unwrap_err();
        assert!(
            refused.contains("the engine refused (with E2)"),
            "{refused}"
        );
    }
    let bad_input = Err(EngineRefusal::Input("parameter 'id' not provided".into()));
    judge_reference(&input(), &bad_input).unwrap();
    for reference in [runtime("E2"), Ok(Vec::new())] {
        let refused = judge_reference(&reference, &bad_input).unwrap_err();
        assert!(refused.contains("on its input"), "{refused}");
    }
    let bound = Err(EngineRefusal::Bound("query_memory_bytes".into()));
    judge_reference(&Ok(vec![a.clone()]), &bound).unwrap();
    for reference in [runtime("E1"), input()] {
        let refused = judge_reference(&reference, &bound).unwrap_err();
        assert!(refused.contains("at a resource bound"), "{refused}");
    }
    // A reference that does not evaluate the query disagrees with any
    // engine answer.
    let unsupported = Err(ReferenceRefusal::Unsupported("a form".into()));
    for engine in [rows(&[a], false), coded, bad_input, bound] {
        assert!(judge_reference(&unsupported, &engine).is_err());
    }
}

#[test]
fn refuses_query_step_without_expect() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}");
    assert!(refusal("x", &text).contains("missing its `--- expect`"));
}

#[test]
fn refuses_expect_with_no_step_to_bind_to() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- restart\n{EXPECT}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("no query or mutate step to bind to"));
}

#[test]
fn refuses_params_without_a_step() {
    let text = format!("{HDR}{SCHEMA}{SEED}{PARAMS}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("directly follow"));
}

#[test]
fn refuses_second_params_for_one_step() {
    let text = format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{PARAMS}{EXPECT_OK}");
    assert!(refusal("x", &text).contains("second `--- params`"));
}

#[test]
fn refuses_restart_with_a_body() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- restart\nstray\n");
    assert!(refusal("x", &text).contains("carries no body"));
}

#[test]
fn refuses_optimize_with_a_body_or_an_argument() {
    let body = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- optimize\nstray\n");
    assert!(refusal("x", &body).contains("carries no body"));
    let argument = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- optimize main\n");
    assert!(refusal("x", &argument).contains("`--- optimize` takes no arguments"));
    let pending = format!("{HDR}{SCHEMA}{SEED}{QUERY}--- optimize\n");
    assert!(refusal("x", &pending).contains("expect"));
}

#[test]
fn refuses_unknown_section() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- teardown\n");
    assert!(refusal("x", &text).contains("unknown section"));
}

#[test]
fn refuses_schema_out_of_position() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}{SCHEMA}");
    assert!(refusal("x", &text).contains("out of position"));
}

#[test]
fn refuses_negative_loop_bound() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- loop $i -1 2\n{QUERY}{EXPECT}--- endloop\n");
    assert!(refusal("x", &text).contains("non-negative"));
}

#[test]
fn refuses_empty_loop_range() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- loop $i 3 3\n{QUERY}{EXPECT}--- endloop\n");
    assert!(refusal("x", &text).contains("empty loop range"));
}

#[test]
fn refuses_foreach_without_values() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- foreach $x\n{QUERY}{EXPECT}--- endloop\n");
    assert!(refusal("x", &text).contains("no values"));
}

#[test]
fn refuses_foreach_value_outside_charset() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- foreach $x a\"b\n{QUERY}{EXPECT}--- endloop\n");
    assert!(refusal("x", &text).contains("[A-Za-z0-9_.-]"));
}

#[test]
fn refuses_bad_loop_variable_name() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- loop $I 0 2\n{QUERY}{EXPECT}--- endloop\n");
    assert!(refusal("x", &text).contains("$[a-z][a-z0-9_]*"));
}

#[test]
fn refuses_nested_loops() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- loop $i 0 2\n--- loop $j 0 2\n{QUERY}{EXPECT}--- endloop\n--- endloop\n"
    );
    assert!(refusal("x", &text).contains("may not nest"));
}

#[test]
fn refuses_endloop_without_a_loop() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- endloop\n");
    assert!(refusal("x", &text).contains("without an open loop"));
}

#[test]
fn refuses_unclosed_loop() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- loop $i 0 2\n{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("not closed"));
}

#[test]
fn refuses_loop_enclosing_no_steps() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- loop $i 0 2\n--- endloop\n{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("enclosing no steps"));
}

#[test]
fn refuses_substitution_marker_in_query_body() {
    let query = "--- query\nquery all() {\n    match { $p: Person }\n    return { $p.name }\n}\n";
    let text =
        format!("{HDR}{SCHEMA}{SEED}{query}{EXPECT}").replace("$p.name }", "$p.name } // ${i}");
    assert!(refusal("x", &text).contains("only inside a params or expect body"));
}

#[test]
fn refuses_substitution_marker_in_seed() {
    let text = format!(
        "{HDR}{SCHEMA}--- seed\n{{\"type\":\"Person\",\"data\":{{\"name\":\"${{i}}\"}}}}\n{QUERY}{EXPECT}"
    );
    assert!(refusal("x", &text).contains("only inside a params or expect body"));
}

#[test]
fn refuses_substitution_outside_a_loop() {
    let text =
        format!("{HDR}{SCHEMA}{SEED}{MUTATE}--- params\n{{\"n\": \"${{who}}\"}}\n{EXPECT_OK}");
    assert!(refusal("x", &text).contains("outside a loop"));
}

#[test]
fn refuses_substitution_naming_the_wrong_variable() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- foreach $who bob\n{MUTATE}--- params\n{{\"n\": \"${{other}}\"}}\n{EXPECT_OK}--- endloop\n"
    );
    assert!(refusal("x", &text).contains("enclosing loop's variable"));
}

#[test]
fn refuses_unterminated_substitution() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- foreach $who bob\n{MUTATE}--- params\n{{\"n\": \"${{who\n{EXPECT_OK}--- endloop\n"
    );
    assert!(refusal("x", &text).contains("unterminated"));
}

#[test]
fn refuses_file_name_disagreeing_with_issue_header() {
    let text = format!("# issue: 7\n# red_on: 2026-01-01, red.\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("issue_8_wrong", &text).contains("disagrees"));
}

#[test]
fn refuses_issue_prefix_without_number_or_short_name() {
    let text = format!("# issue: 7\n# red_on: 2026-01-01, red.\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("issue_7", &text).contains("issue_<N>_<short_name>"));
    assert!(refusal("issue_x", &text).contains("issue_<N>_<short_name>"));
}

#[test]
fn refuses_feature_name_with_numbered_issue_header() {
    let text = format!("# issue: 7\n# red_on: 2026-01-01, red.\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("feature_name", &text).contains("issue_7_<short_name>"));
}

#[test]
fn refuses_file_name_outside_charset() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("Bad-Name", &text).contains("[a-z0-9_]"));
}

#[test]
fn refuses_ordered_expect_without_an_order_clause() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}--- expect ordered\n{{\"p.name\": \"alice\"}}\n");
    assert!(refusal("x", &text).contains("order` clause"));
}

/// A schema using `@embed` resolves no embedding provider, since no load or
/// write embeds, so a case may declare one; a `nearest` over a string still
/// resolves one and stays refused.
#[test]
fn accepts_embed_schema() {
    let schema = "--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n--- schema\nnode Doc {\n    slug: String @key\n    text: String\n    vec: Vector(4) @embed(text)\n}\n";
    let seed = "--- seed\n";
    let text = format!("{HDR}{schema}{seed}{QUERY}{EXPECT}")
        .replace("$p: Person", "$p: Doc")
        .replace("$p.name", "$p.slug");
    parse_case("x", &text).unwrap();
}

#[test]
fn refuses_nearest_over_a_string_literal() {
    let query = "--- query\nquery q() {\n    match { let $pop = { match { $p: Person } return { $p } }, from nearest($pop, $p.name, \"alpha\", k: 3) as $distance }\n    return { $p.name }\n    order { $distance }\n    limit 3\n}\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{query}--- expect unordered\n");
    assert!(refusal("x", &text).contains("string argument"));
}

#[test]
fn refuses_nearest_over_a_string_param() {
    let query = "--- query\nquery q($q: String) {\n    match { let $pop = { match { $p: Person } return { $p } }, from nearest($pop, $p.name, $q, k: 3) as $distance }\n    return { $p.name }\n    order { $distance }\n    limit 3\n}\n";
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{query}--- params\n{{\"q\": \"alpha\"}}\n--- expect unordered\n"
    );
    assert!(refusal("x", &text).contains("string argument"));
}

#[test]
fn accepts_empty_expect_body_as_empty_result_assertion() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}--- expect unordered\n{SHAPE}");
    parse_case("x", &text).unwrap();
}

#[test]
fn search_construct_sets_the_index_decision() {
    let schema = "--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n--- schema\nnode Doc {\n    slug: String @key\n    text: String @index\n}\n";
    let query = "--- query\nquery q($q: String) {\n    match { $d: Doc, match_terms($d.text, terms($q, mode: any)) }\n    return { $d.slug }\n}\n";
    let text = format!(
        "{HDR}{schema}--- seed\n{query}--- params\n{{\"q\": \"needle\"}}\n--- expect unordered\n--- expect shape\nd.slug: String\n"
    );
    let case = parse_case("x", &text).unwrap();
    assert!(case.needs_indices);
}

#[test]
fn normalization_equates_integer_and_float_spellings() {
    let a: Value = serde_json::from_str("{\"total\": 2}").unwrap();
    let b: Value = serde_json::from_str("{\"total\": 2.0}").unwrap();
    assert_eq!(canonical_json(&a), canonical_json(&b));
}

#[test]
fn normalization_does_not_collapse_large_integers() {
    let a: Value = serde_json::from_str("{\"n\": 9007199254740993}").unwrap();
    let b: Value = serde_json::from_str("{\"n\": 9007199254740992}").unwrap();
    assert_ne!(canonical_json(&a), canonical_json(&b));
}

#[test]
fn normalization_ignores_noise_below_scale_12() {
    let a: Value = serde_json::from_str("{\"x\": 0.1000000000000001}").unwrap();
    let b: Value = serde_json::from_str("{\"x\": 0.1}").unwrap();
    assert_eq!(canonical_json(&a), canonical_json(&b));
}

#[test]
fn canonical_form_sorts_object_keys_and_recurses() {
    let a: Value = serde_json::from_str("{\"b\": [{\"z\": 1, \"a\": 2}], \"a\": null}").unwrap();
    assert_eq!(canonical_json(&a), "{\"a\":null,\"b\":[{\"a\":2,\"z\":1}]}");
}

#[test]
fn unordered_comparison_is_multiset_equality() {
    let rows = |s: &str| -> Vec<Value> {
        s.lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    };
    let expected = rows("{\"n\": 1}\n{\"n\": 1}\n{\"n\": 2}");
    let actual = rows("{\"n\": 2}\n{\"n\": 1}\n{\"n\": 1}");
    compare_rows(&expected, &actual, false).unwrap();
    let missing_dup = rows("{\"n\": 1}\n{\"n\": 2}");
    assert!(compare_rows(&expected, &missing_dup, false).is_err());
}

#[test]
fn ordered_comparison_is_positional() {
    let rows = |s: &str| -> Vec<Value> {
        s.lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    };
    let expected = rows("{\"n\": 1}\n{\"n\": 2}");
    let swapped = rows("{\"n\": 2}\n{\"n\": 1}");
    assert!(compare_rows(&expected, &swapped, true).is_err());
    compare_rows(&expected, &expected.clone(), true).unwrap();
}

mod schema_drift {
    use arrow_array::{ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field};

    use super::*;

    fn agg_inferred() -> Schema {
        Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("m", DataType::Int32, true),
        ])
    }

    fn result(fields: Vec<Field>, columns: Vec<ArrayRef>) -> QueryResult {
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        QueryResult::new(schema, vec![batch])
    }

    #[test]
    fn names_the_column_whose_type_differs_from_the_inferred_field() {
        let executed = result(
            vec![
                Field::new("n", DataType::Int64, true),
                Field::new("m", DataType::Float64, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![0])),
                Arc::new(Float64Array::from(vec![None::<f64>])),
            ],
        );
        let msg = schema_drift(&agg_inferred(), &executed).unwrap();
        assert!(msg.contains("column 1 `m`"), "got: {msg}");
        assert!(msg.contains("inferred Int32"), "got: {msg}");
        assert!(msg.contains("returned Float64"), "got: {msg}");
    }

    #[test]
    fn accepts_a_matching_schema_whatever_the_executor_declares_nullable() {
        let executed = result(
            vec![
                Field::new("n", DataType::Int64, false),
                Field::new("m", DataType::Int32, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(Int32Array::from(vec![Some(7)])),
            ],
        );
        assert_eq!(schema_drift(&agg_inferred(), &executed), None);
    }

    #[test]
    fn reports_a_column_count_mismatch() {
        let executed = result(
            vec![Field::new("n", DataType::Int64, true)],
            vec![Arc::new(Int64Array::from(vec![0]))],
        );
        let msg = schema_drift(&agg_inferred(), &executed).unwrap();
        assert!(msg.contains("inferred 2 column(s)"), "got: {msg}");
        assert!(msg.contains("returned 1"), "got: {msg}");
    }

    #[test]
    fn reports_an_executed_name_off_the_compiler_rule() {
        let inferred = Schema::new(vec![Field::new("p.name", DataType::Utf8, false)]);
        let executed = result(
            vec![Field::new("name", DataType::Utf8, false)],
            vec![Arc::new(StringArray::from(vec!["alice"]))],
        );
        let msg = schema_drift(&inferred, &executed).unwrap();
        assert!(msg.contains("expected name `p.name`"), "got: {msg}");
        assert!(msg.contains("returned `name`"), "got: {msg}");
    }

    #[test]
    fn reports_nulls_in_a_column_inferred_non_nullable() {
        let inferred = Schema::new(vec![Field::new("p.name", DataType::Utf8, false)]);
        let executed = result(
            vec![Field::new("p.name", DataType::Utf8, true)],
            vec![Arc::new(StringArray::from(vec![Some("alice"), None]))],
        );
        let msg = schema_drift(&inferred, &executed).unwrap();
        assert!(msg.contains("column 0 `p.name`"), "got: {msg}");
        assert!(msg.contains("returned 1 null(s)"), "got: {msg}");
    }
}

mod result_contract {
    use arrow_array::{Float64Array, Int32Array, Int64Array, StructArray};
    use omnigraph_compiler::ir::{IRExpr, IRProjection};
    use omnigraph_compiler::{ExprType, PropType, ScalarType};
    use omnigraph_planner::{Estimate, NodeObjectType, PhysicalNode, PhysicalPlan, Properties};

    use super::*;

    fn node_fields() -> arrow_schema::Fields {
        vec![
            Field::new("@id", DataType::Utf8, false),
            Field::new("age", DataType::Int32, true),
        ]
        .into()
    }

    fn plan(nullable: bool) -> BoundPlan {
        let mut plan = PhysicalPlan::new();
        let input = plan.add(PhysicalNode::OuterReference {
            outer_var: "p".into(),
        });
        let root = plan.add(PhysicalNode::Projection {
            input,
            return_exprs: vec![
                IRProjection {
                    expr: IRExpr::Literal(
                        Literal::Float(1.0),
                        ExprType::from_prop(&PropType::scalar(ScalarType::F64, nullable)),
                    ),
                    alias: Some("total".into()),
                    column: "total".into(),
                    ty: ExprType::from_prop(&PropType::scalar(ScalarType::F64, nullable)),
                },
                IRProjection {
                    expr: IRExpr::Variable(
                        "p".into(),
                        omnigraph_compiler::types::ExprType::Node {
                            type_name: "Person".into(),
                            nullable: false,
                        },
                    ),
                    alias: Some("person".into()),
                    column: "person".into(),
                    ty: ExprType::Node {
                        type_name: "Person".into(),
                        nullable: false,
                    },
                },
            ],
            node_objects: vec![NodeObjectType {
                type_name: "Person".into(),
                fields: node_fields(),
            }],
        });
        plan.set_properties(
            root,
            Properties {
                schema: Arc::new(Schema::new(vec![
                    Field::new("total", DataType::Float64, nullable),
                    Field::new("person", DataType::Struct(node_fields()), false),
                ])),
                ordering: None,
                rows: Estimate::Unknown,
                work_bytes: Estimate::Unknown,
                retained_limit: None,
                sources: vec![],
                estimate: None,
            },
        );
        plan.set_root(root);
        BoundPlan {
            plan,
            values: Default::default(),
        }
    }

    fn decl() -> QueryDecl {
        parse_query(
            "query q() { match { $p: Person } return { sum($p.age) as $total, $p as $person } }",
        )
        .unwrap()
        .single_decl()
        .clone()
    }

    fn result(total: ArrayRef, age: ArrayRef) -> QueryResult {
        let fields = vec![
            Field::new("@id", DataType::Utf8, false),
            Field::new("age", age.data_type().clone(), true),
        ]
        .into();
        let person: ArrayRef = Arc::new(StructArray::new(
            fields,
            vec![Arc::new(StringArray::from(vec!["alice"])), age],
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("total", total.data_type().clone(), true),
            Field::new("person", person.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![total, person]).unwrap();
        QueryResult::new(schema, vec![batch])
    }

    fn matching() -> QueryResult {
        result(
            Arc::new(Float64Array::from(vec![1.0])),
            Arc::new(Int32Array::from(vec![30])),
        )
    }

    #[test]
    fn planned_results_require_order_names_and_full_node_types() {
        let bound = plan(true);
        assert_eq!(check_planned_results(&bound, &matching()), Ok(()));
        let wrong = result(
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![30])),
        );
        assert!(
            check_planned_results(&bound, &wrong)
                .unwrap_err()
                .contains("`total`")
        );
        let wrong = result(
            Arc::new(Float64Array::from(vec![1.0])),
            Arc::new(Int64Array::from(vec![30])),
        );
        assert!(
            check_planned_results(&bound, &wrong)
                .unwrap_err()
                .contains("`person`")
        );
        let reversed = matching().batches()[0].project(&[1, 0]).unwrap();
        let reversed = QueryResult::new(reversed.schema(), vec![reversed]);
        assert!(check_planned_results(&bound, &reversed).is_err());
        let mut wrong_name = plan(true);
        let root = wrong_name.plan.root();
        let mut properties = wrong_name.plan.properties(root).unwrap().clone();
        properties.schema = Arc::new(Schema::new(vec![
            Field::new("other", DataType::Float64, true),
            Field::new("person", DataType::Struct(node_fields()), false),
        ]));
        wrong_name.plan.set_properties(root, properties);
        assert!(check_planned_results(&wrong_name, &matching()).is_err());
    }

    #[test]
    fn planned_nullability_checks_cells_and_inference_checks_flags() {
        assert_eq!(check_planned_results(&plan(false), &matching()), Ok(()));
        let null = result(
            Arc::new(Float64Array::from(vec![None::<f64>])),
            Arc::new(Int32Array::from(vec![30])),
        );
        assert!(
            check_planned_results(&plan(false), &null)
                .unwrap_err()
                .contains("returned 1 null(s)")
        );
        assert_eq!(check_planned_results(&plan(true), &null), Ok(()));
        let bound = plan(true);
        assert_eq!(
            check_inferred_results(&decl(), declared_result_schema(&bound).unwrap(), &bound),
            Ok(())
        );
        assert!(
            check_inferred_results(
                &decl(),
                declared_result_schema(&plan(false)).unwrap(),
                &bound
            )
            .is_err()
        );
    }

    #[test]
    fn round_trip_checks_stored_shapes_even_when_explain_is_equal() {
        let original = plan(true);
        let mut restored = original.clone();
        let root = restored.plan.root();
        let mut properties = restored.plan.properties(root).unwrap().clone();
        properties.schema = Arc::new(Schema::new(vec![
            Field::new("total", DataType::Float64, false),
            Field::new("person", DataType::Struct(node_fields()), false),
        ]));
        restored.plan.set_properties(root, properties);
        assert_eq!(original.plan.to_json(), restored.plan.to_json());
        assert!(
            check_restored_plan(&original, &restored)
                .unwrap_err()
                .contains("schema")
        );
        let mut restored = original.clone();
        let Some(PhysicalNode::Projection { node_objects, .. }) = restored.plan.node_mut(root)
        else {
            panic!("projection");
        };
        node_objects[0].fields = vec![
            Field::new("@id", DataType::Int64, false),
            Field::new("age", DataType::Int32, true),
        ]
        .into();
        assert_eq!(original.plan.to_json(), restored.plan.to_json());
        assert!(
            check_restored_plan(&original, &restored)
                .unwrap_err()
                .contains("typed declarations")
        );
    }

    #[test]
    fn planner_typed_renderer_and_gqt_validator_agree_on_every_expression_kind() {
        use omnigraph_compiler::query::value::{AggFunc, CompOp};
        use omnigraph_compiler::types::AggSignature;
        let ty = |scalar, nullable| ExprType::from_prop(&PropType::scalar(scalar, nullable));
        let text = || {
            IRExpr::Literal(
                Literal::String("needle".into()),
                ty(ScalarType::String, false),
            )
        };
        let property = || IRExpr::PropAccess {
            variable: "p".into(),
            property: "name".into(),
            ty: ty(ScalarType::String, true),
        };
        let node = || {
            IRExpr::Variable(
                "p".into(),
                ExprType::Node {
                    type_name: "Person".into(),
                    nullable: false,
                },
            )
        };
        let expressions = vec![
            property(),
            text(),
            node(),
            IRExpr::Param("term".into(), ty(ScalarType::String, false)),
            IRExpr::AliasRef("term".into(), ty(ScalarType::String, false)),
            IRExpr::Nearest {
                variable: "p".into(),
                property: "embedding".into(),
                query: Box::new(text()),
                ty: ty(ScalarType::F32, false),
            },
            IRExpr::Aggregate {
                fraction: None,
                func: AggFunc::Count,
                distinct: false,
                arg: Box::new(node()),
                signature: AggSignature {
                    arg: ExprType::Node {
                        type_name: "Person".into(),
                        nullable: false,
                    },
                    result: ty(ScalarType::I64, true),
                },
            },
            IRExpr::comparison(property(), CompOp::Eq, text()),
            IRExpr::Not(
                Box::new(IRExpr::Param("flag".into(), ty(ScalarType::Bool, true))),
                ty(ScalarType::Bool, true),
            ),
            IRExpr::IsNull {
                expr: Box::new(property()),
                negated: false,
                ty: ty(ScalarType::Bool, false),
            },
            IRExpr::Cast {
                expr: Box::new(IRExpr::Literal(
                    Literal::Integer(1),
                    ty(ScalarType::I64, false),
                )),
                ty: ty(ScalarType::F64, false),
            },
        ];
        for expression in expressions {
            let mut bound = plan(false);
            let root = bound.plan.root();
            let Some(PhysicalNode::Projection { return_exprs, .. }) = bound.plan.node_mut(root)
            else {
                panic!("projection");
            };
            return_exprs[0].ty = expression.ty().clone();
            return_exprs[0].expr = expression;
            let rendered = bound.plan.to_json();
            assert_eq!(plan::validate_typed_plan(&rendered), Ok(()), "{rendered}");
            assert_eq!(check_bound_plan_round_trip(&bound), Ok(()), "{rendered}");
        }
    }

    #[test]
    fn block_typed_trees_and_specs_survive_every_row_round_trip_guard() {
        use omnigraph_compiler::AggSignature;
        use omnigraph_compiler::ir::{BlockAggregateExpr, SubqueryPredicate};
        use omnigraph_compiler::query::value::{AggFunc, CompOp};
        let ty = |scalar, nullable| ExprType::from_prop(&PropType::scalar(scalar, nullable));
        let leaf = BlockAggregateExpr::Aggregate {
            func: AggFunc::Sum,
            arg: Box::new(IRExpr::PropAccess {
                variable: "p".into(),
                property: "age".into(),
                ty: ty(ScalarType::I64, true),
            }),
            signature: AggSignature {
                arg: ty(ScalarType::I64, true),
                result: ty(ScalarType::F64, true),
            },
        };
        let cases = vec![
            (
                leaf,
                IRExpr::Literal(Literal::Float(0.0), ty(ScalarType::F64, false)),
            ),
            (
                BlockAggregateExpr::CountRows {
                    ty: ty(ScalarType::I64, false),
                },
                IRExpr::Literal(Literal::Integer(0), ty(ScalarType::I64, false)),
            ),
            (
                BlockAggregateExpr::Cast {
                    expr: Box::new(BlockAggregateExpr::CountRows {
                        ty: ty(ScalarType::I64, false),
                    }),
                    ty: ty(ScalarType::F64, false),
                },
                IRExpr::Param("bound".into(), ty(ScalarType::F64, false)),
            ),
        ];
        for (left, right) in cases {
            let mut bound = plan(false);
            let input = bound.plan.root();
            let aggregate = omnigraph_planner::plan_block_aggregate(&left).unwrap();
            let id = bound.plan.add(PhysicalNode::AntiJoin {
                input,
                inner: input,
                outer_var: "p".into(),
                aggregate,
                predicate: SubqueryPredicate {
                    left,
                    op: CompOp::Gt,
                    right,
                },
                strategy: omnigraph_planner::AntiJoinStrategy::Correlated,
                fallback: None,
            });
            bound.plan.set_root(id);
            assert_eq!(check_bound_plan_round_trip(&bound), Ok(()));
            let mut wrong = bound.clone();
            let Some(PhysicalNode::AntiJoin { aggregate, .. }) = wrong.plan.node_mut(id) else {
                panic!("block");
            };
            *aggregate = Some(omnigraph_planner::AggregateSpec {
                accumulator: omnigraph_planner::Accumulator::Float64,
                overflow: omnigraph_planner::Overflow::Error,
            });
            assert!(check_restored_plan(&bound, &wrong).is_err());
        }
    }

    #[test]
    fn round_trip_detects_cast_child_type_loss_with_unchanged_gq() {
        let mut original = plan(false);
        let root = original.plan.root();
        let Some(PhysicalNode::Projection { return_exprs, .. }) = original.plan.node_mut(root)
        else {
            panic!("projection");
        };
        return_exprs[0].expr = IRExpr::Cast {
            expr: Box::new(IRExpr::Literal(
                Literal::Integer(1),
                ExprType::from_prop(&PropType::scalar(ScalarType::I64, false)),
            )),
            ty: return_exprs[0].ty.clone(),
        };
        assert_eq!(check_bound_plan_round_trip(&original), Ok(()));
        let mut restored = original.clone();
        let Some(PhysicalNode::Projection { return_exprs, .. }) = restored.plan.node_mut(root)
        else {
            panic!("projection");
        };
        let IRExpr::Cast { expr, .. } = &mut return_exprs[0].expr else {
            panic!("cast");
        };
        let IRExpr::Literal(_, ty) = expr.as_mut() else {
            panic!("literal");
        };
        *ty = ExprType::from_prop(&PropType::scalar(ScalarType::I32, false));
        assert_eq!(
            original.plan.to_json()["exprs"],
            restored.plan.to_json()["exprs"]
        );
        assert!(
            check_restored_plan(&original, &restored)
                .unwrap_err()
                .contains("explain")
        );
    }

    #[test]
    fn bound_plan_round_trip_preserves_return_types_and_node_declarations() {
        let bound = plan(true);
        omnigraph_planner::validate_output_schemas(&bound.plan).unwrap();
        assert_eq!(check_bound_plan_round_trip(&bound), Ok(()));
        let restored: BoundPlan =
            serde_json::from_slice(&serde_json::to_vec(&bound).unwrap()).unwrap();
        assert_eq!(restored, bound);
        omnigraph_planner::validate_output_schemas(&restored.plan).unwrap();
        assert_eq!(
            bound.plan.to_json()["columns"],
            serde_json::json!(["total: F64?", "person: Person"])
        );
    }
}

mod shape_section {
    use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray, StructArray};
    use arrow_schema::{DataType, Field, Fields};

    use omnigraph_compiler::catalog::{Catalog, build_catalog};

    use super::*;
    use crate::shape::{ShapeLine, ShapeType, bless_shape_lines, parse_shape_body, shape_mismatch};

    fn age_catalog() -> Catalog {
        build_catalog(
            &parse_schema("node Person {\n    name: String @key\n    age: I32?\n}\n").unwrap(),
        )
        .unwrap()
    }

    fn mismatch(shape: &[ShapeLine], result: &QueryResult) -> Option<String> {
        shape_mismatch(shape, result, &Schema::empty(), &age_catalog())
    }

    fn person_struct() -> (Field, ArrayRef) {
        let fields = Fields::from(vec![
            Field::new("@id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("age", DataType::Int32, true),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec!["alice"])),
            Arc::new(StringArray::from(vec!["alice"])),
            Arc::new(Int32Array::from(vec![Some(30)])),
        ];
        let array = StructArray::new(fields.clone(), columns, None);
        (
            Field::new("p", DataType::Struct(fields), false),
            Arc::new(array),
        )
    }

    #[test]
    fn a_node_type_name_spells_a_bare_node_projection() {
        let parsed = lines("p: Person");
        assert!(
            matches!(&parsed[0].shape_type, ShapeType::Node { type_name, nullable: false } if type_name == "Person")
        );
        assert!(
            matches!(&lines("p: Person?")[0].shape_type, ShapeType::Node { type_name, nullable: true } if type_name == "Person")
        );
        // An edge returned whole: `edge` and the binding's types.
        assert!(
            matches!(&lines("k: edge Knows|Likes?")[0].shape_type, ShapeType::Node { type_name, nullable: true } if type_name == "edge Knows|Likes")
        );
        assert!(shape_refusal("k: edge knows").contains("unknown type"));
        let (field, column) = person_struct();
        let executed = result(vec![field], vec![column]);
        assert_eq!(mismatch(&lines("p: Person"), &executed), None);
        assert!(
            mismatch(&lines("p: Company"), &executed)
                .unwrap()
                .contains("not a node type")
        );
        assert!(
            mismatch(&lines("p: String"), &executed)
                .unwrap()
                .contains("expected String")
        );
        assert_eq!(
            bless_shape_lines(&executed, &age_catalog()).unwrap(),
            vec!["p: Person".to_string()]
        );
        // A null object, which an `optional` leaves, needs `?`, and bless
        // writes it.
        let (field, column) = person_struct();
        let DataType::Struct(fields) = field.data_type().clone() else {
            unreachable!()
        };
        let absent = StructArray::new(
            fields.clone(),
            column
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap()
                .columns()
                .to_vec(),
            Some(vec![false].into()),
        );
        let executed = result(
            vec![Field::new("p", DataType::Struct(fields), true)],
            vec![Arc::new(absent)],
        );
        assert!(
            mismatch(&lines("p: Person"), &executed)
                .unwrap()
                .contains("null object")
        );
        assert_eq!(mismatch(&lines("p: Person?"), &executed), None);
        assert_eq!(
            bless_shape_lines(&executed, &age_catalog()).unwrap(),
            vec!["p: Person?".to_string()]
        );
    }

    const AGE_SCHEMA: &str = "--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n--- schema\nnode Person {\n    name: String @key\n    age: I32?\n}\n";
    const AGE_SEED: &str = "--- seed\n{\"type\":\"Person\",\"data\":{\"name\":\"alice\",\"age\":30}}\n{\"type\":\"Person\",\"data\":{\"name\":\"bob\"}}\n";
    const AGE_QUERY: &str =
        "--- query\nquery all() {\n    match { $p: Person }\n    return { $p.name, $p.age }\n}\n";
    const AGE_ROWS: &str =
        "--- expect unordered\n{\"p.name\": \"alice\", \"p.age\": 30}\n{\"p.name\": \"bob\"}\n";

    fn lines(body: &str) -> Vec<ShapeLine> {
        let owned: Vec<(usize, &str)> = body.lines().enumerate().collect();
        parse_shape_body(&owned).unwrap()
    }

    fn shape_refusal(body: &str) -> String {
        let owned: Vec<(usize, &str)> = body.lines().enumerate().collect();
        parse_shape_body(&owned).expect_err("expected the shape body to be refused")
    }

    fn result(fields: Vec<Field>, columns: Vec<ArrayRef>) -> QueryResult {
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        QueryResult::new(schema, vec![batch])
    }

    #[test]
    fn a_rows_expect_without_a_shape_section_is_refused() {
        let text =
            format!("{HDR}{SCHEMA}{SEED}{QUERY}--- expect unordered\n{{\"p.name\": \"alice\"}}\n");
        let reason = refusal_at("x", &text);
        assert!(
            reason.contains("line 19: the rows expect needs an `--- expect shape` section"),
            "{reason}"
        );
        assert!(reason.contains("OMNIGRAPH_GQ_BLESS=1"), "{reason}");
        let text = format!(
            "{HDR}{SCHEMA}{SEED}{QUERY}--- expect unordered\n{{\"p.name\": \"alice\"}}\n{QUERY}{EXPECT}"
        );
        assert!(
            refusal("x", &text).contains("the rows expect needs an `--- expect shape` section")
        );
    }

    #[test]
    fn a_shape_section_must_directly_follow_a_rows_expect() {
        let placement = "must directly follow a query step's unordered or ordered expect";
        let text = format!("{HDR}{SCHEMA}{SEED}{SHAPE}{QUERY}{EXPECT}");
        assert!(refusal("x", &text).contains(placement));
        let text = format!("{HDR}{SCHEMA}{SEED}{MUTATE}{EXPECT_OK}{SHAPE}");
        assert!(refusal("x", &text).contains(placement));
        let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{SHAPE}");
        assert!(refusal("x", &text).contains(placement));
        let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}{SHAPE}");
        assert!(refusal("x", &text).contains(placement));
        let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}--- expect error: T1\n{SHAPE}");
        assert!(refusal("x", &text).contains(placement));
    }

    #[test]
    fn shape_lines_accept_plain_and_dotted_names_and_every_pg_type_ref() {
        let parsed = lines(
            "p.name: String\ntotal: I64?\np.tags: [I32]?\np.emb: Vector(2)\n__nanograph_now: DateTime\n\n",
        );
        let spelled: Vec<String> = parsed
            .iter()
            .map(|l| match &l.shape_type {
                ShapeType::Scalar(t) => format!("{}: {}", l.name, t.display_name()),
                ShapeType::Node {
                    type_name,
                    nullable,
                } => format!(
                    "{}: {type_name}{}",
                    l.name,
                    if *nullable { "?" } else { "" }
                ),
            })
            .collect();
        assert_eq!(
            spelled,
            [
                "p.name: String",
                "total: I64?",
                "p.tags: [I32]?",
                "p.emb: Vector(2)",
                "__nanograph_now: DateTime",
            ]
        );
        assert!(lines("").is_empty());
    }

    #[test]
    fn shape_body_refusals_name_the_line() {
        assert!(shape_refusal("# nope").contains("comments are refused"));
        assert!(shape_refusal("// nope").contains("comments are refused"));
        assert!(
            shape_refusal("p.name String").contains("line 1: not a `<name>: <type>` shape line")
        );
        assert!(
            shape_refusal("p.name: String\n1x: I64").contains("line 2: `1x` is not a column name")
        );
        assert!(shape_refusal("a.b.c: I64").contains("is not a column name"));
        assert!(
            shape_refusal("p.name: String @key")
                .contains("annotations and body constraints are not allowed")
        );
        assert!(shape_refusal("p: 123").contains("line 1: unknown type `123`"));
        assert!(shape_refusal("Name: String").contains("`Name` is not a column name"));
        assert!(shape_refusal("p.name: String // note").contains("comments are refused"));
        assert!(shape_refusal("p.name: String /* note */").contains("comments are refused"));
        assert!(shape_refusal("p.name: string").contains("unknown type `string`"));
        assert!(shape_refusal("kind: enum(a, b)").contains("`enum(...)` is refused"));
        assert!(shape_refusal("doc: Blob").contains("`Blob` is refused"));
    }

    #[test]
    fn substitution_markers_are_refused_inside_a_shape_body() {
        let text = format!(
            "{HDR}{SCHEMA}{SEED}--- foreach $x a b\n{QUERY}--- expect unordered\n--- expect shape\np.${{x}}: String\n--- endloop\n"
        );
        assert!(refusal("x", &text).contains("`${` is refused in a shape body"));
    }

    #[test]
    fn mismatch_names_the_column_and_spells_both_types_in_pg() {
        let shape = lines("n: I64?\nm: I32?");
        let executed = result(
            vec![
                Field::new("n", DataType::Int64, true),
                Field::new("m", DataType::Float64, true),
            ],
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![0])),
                Arc::new(arrow_array::Float64Array::from(vec![None::<f64>])),
            ],
        );
        let msg = mismatch(&shape, &executed).unwrap();
        assert_eq!(
            msg,
            "result shape mismatch at column 1 `m`: expected I32, the executor returned F64"
        );
        let msg = mismatch(&lines("n: I64?"), &executed).unwrap();
        assert!(
            msg.contains("names 1 column(s), the executor returned 2"),
            "{msg}"
        );
        let msg = mismatch(&lines("n: I64?\nmm: I32?"), &executed).unwrap();
        assert!(
            msg.contains("expected name `mm`, the executor returned `m`"),
            "{msg}"
        );
    }

    #[test]
    fn a_null_cell_fails_a_column_written_without_the_marker() {
        let executed = result(
            vec![Field::new("p.age", DataType::Int32, true)],
            vec![Arc::new(Int32Array::from(vec![Some(30), None]))],
        );
        let msg = mismatch(&lines("p.age: I32"), &executed).unwrap();
        assert!(
            msg.contains("written without `?`, the executor returned 1 null(s)"),
            "{msg}"
        );
        assert_eq!(mismatch(&lines("p.age: I32?"), &executed), None);
        let no_nulls = result(
            vec![Field::new("p.age", DataType::Int32, true)],
            vec![Arc::new(Int32Array::from(vec![Some(30)]))],
        );
        assert_eq!(mismatch(&lines("p.age: I32"), &no_nulls), None);
        assert_eq!(mismatch(&lines("p.age: I32?"), &no_nulls), None);
    }

    #[test]
    fn bless_spells_the_executed_type_and_marks_only_columns_holding_a_null() {
        let executed = result(
            vec![
                Field::new("p.name", DataType::Utf8, true),
                Field::new("p.age", DataType::Int32, false),
            ],
            vec![
                Arc::new(StringArray::from(vec![Some("alice"), None])),
                Arc::new(Int32Array::from(vec![30, 31])),
            ],
        );
        assert_eq!(
            bless_shape_lines(&executed, &age_catalog()).unwrap(),
            ["p.name: String?", "p.age: I32"]
        );
    }

    #[test]
    fn a_shape_header_with_arguments_is_an_unknown_mode() {
        let text = format!(
            "{HDR}{SCHEMA}{SEED}{QUERY}--- expect unordered\n{{\"p.name\": \"alice\"}}\n--- expect shape foo\np.name: String\n"
        );
        assert!(refusal("x", &text).contains("unknown expect mode `shape foo`"));
    }

    #[test]
    fn an_empty_shape_count_mismatch_names_the_bless_route() {
        let executed = result(
            vec![Field::new("n", DataType::Int64, true)],
            vec![Arc::new(arrow_array::Int64Array::from(vec![0]))],
        );
        let msg = mismatch(&lines(""), &executed).unwrap();
        assert!(
            msg.contains(
                "names 0 column(s), the executor returned 1; fill it with OMNIGRAPH_GQ_BLESS=1"
            ),
            "{msg}"
        );
    }

    #[test]
    fn a_type_mismatch_the_compiler_sides_with_names_the_executor_as_wrong() {
        let executed = result(
            vec![Field::new("m", DataType::Float64, true)],
            vec![Arc::new(arrow_array::Float64Array::from(vec![None::<f64>]))],
        );
        let inferred = Schema::new(vec![Field::new("m", DataType::Int32, true)]);
        let msg = shape_mismatch(&lines("m: I32?"), &executed, &inferred, &age_catalog()).unwrap();
        assert!(msg.ends_with("expected I32, the executor returned F64; the compiler infers I32 too, so the executor is wrong, not the shape line"), "{msg}");
        let disagreeing = Schema::new(vec![Field::new("m", DataType::Float64, true)]);
        let msg =
            shape_mismatch(&lines("m: I32?"), &executed, &disagreeing, &age_catalog()).unwrap();
        assert!(
            msg.ends_with("expected I32, the executor returned F64"),
            "{msg}"
        );
    }

    #[test]
    fn bless_refuses_a_column_name_the_shape_grammar_cannot_spell() {
        let executed = result(
            vec![Field::new("?", DataType::Int64, true)],
            vec![Arc::new(arrow_array::Int64Array::from(vec![0]))],
        );
        let err = bless_shape_lines(&executed, &age_catalog()).unwrap_err();
        assert!(
            err.contains("column `?` is not a column name the shape section can spell"),
            "{err}"
        );
    }

    #[test]
    fn bless_refuses_an_arrow_type_with_no_pg_spelling() {
        let inner = Fields::from(vec![Field::new("id", DataType::Utf8, false)]);
        let column: ArrayRef = Arc::new(StructArray::new(
            inner.clone(),
            vec![Arc::new(StringArray::from(vec!["alice"])) as ArrayRef],
            None,
        ));
        let executed = result(
            vec![Field::new("p", DataType::Struct(inner), false)],
            vec![column],
        );
        let err = bless_shape_lines(&executed, &age_catalog()).unwrap_err();
        assert!(
            err.contains("column `p` is a struct that is no node type's object"),
            "{err}"
        );
        let msg = mismatch(&lines("p: String"), &executed).unwrap();
        assert!(
            msg.contains("expected String, the executor returned Struct"),
            "{msg}"
        );
    }

    #[tokio::test]
    async fn the_shape_is_checked_before_the_rows() {
        let text = format!(
            "{HDR}{AGE_SCHEMA}{AGE_SEED}{AGE_QUERY}--- expect unordered\n{{\"p.name\": \"nobody\"}}\n--- expect shape\np.name: String\np.age: I64?\n"
        );
        let case = parse_case("x", &text).unwrap();
        let err = execute_case(&case, Path::new("unused.gqt"), false)
            .await
            .unwrap_err();
        assert!(err.contains("step 1 (query): result shape mismatch at column 1 `p.age`: expected I64, the executor returned I32"), "got: {err}");
        assert!(!err.contains("row mismatch"), "got: {err}");
    }

    #[tokio::test]
    async fn a_nullable_property_without_a_null_cell_may_be_written_strict() {
        let seed = "--- seed\n{\"type\":\"Person\",\"data\":{\"name\":\"alice\",\"age\":30}}\n";
        let text = format!(
            "{HDR}{AGE_SCHEMA}{seed}{AGE_QUERY}--- expect unordered\n{{\"p.name\": \"alice\", \"p.age\": 30}}\n--- expect shape\np.name: String\np.age: I32\n"
        );
        let case = parse_case("x", &text).unwrap();
        execute_case(&case, Path::new("unused.gqt"), false)
            .await
            .unwrap();
        let text = format!(
            "{HDR}{AGE_SCHEMA}{AGE_SEED}{AGE_QUERY}{AGE_ROWS}--- expect shape\np.name: String\np.age: I32\n"
        );
        let case = parse_case("x", &text).unwrap();
        let err = execute_case(&case, Path::new("unused.gqt"), false)
            .await
            .unwrap_err();
        assert!(
            err.contains("`p.age`: written without `?`, the executor returned 1 null(s)"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn bless_fills_an_empty_shape_section_from_the_data_and_converges() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bless_shape.gqt");
        let text = format!("{HDR}{AGE_SCHEMA}{AGE_SEED}{AGE_QUERY}{AGE_ROWS}--- expect shape\n");
        std::fs::write(&path, &text).unwrap();
        let case = parse_case("bless_shape", &text).unwrap();
        let err = execute_case(&case, &path, true).await.unwrap_err();
        assert!(
            err.contains("names 0 column(s), the executor returned 2"),
            "got: {err}"
        );
        assert!(
            err.contains("expect rewritten in place (2 lines)"),
            "got: {err}"
        );

        let blessed = std::fs::read_to_string(&path).unwrap();
        assert!(
            blessed.ends_with("--- expect shape\np.name: String\np.age: I32?\n"),
            "got: {blessed}"
        );
        let case = parse_case("bless_shape", &blessed).unwrap();
        execute_case(&case, &path, false).await.unwrap();
    }

    #[tokio::test]
    async fn bless_never_rewrites_a_shape_over_a_row_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bless_rows_only.gqt");
        let text = format!(
            "{HDR}{AGE_SCHEMA}{AGE_SEED}{AGE_QUERY}--- expect unordered\n{{\"p.name\": \"nobody\"}}\n--- expect shape\np.name: String\np.age: I32?\n"
        );
        std::fs::write(&path, &text).unwrap();
        let case = parse_case("bless_rows_only", &text).unwrap();
        let err = execute_case(&case, &path, true).await.unwrap_err();
        assert!(err.contains("row mismatch"), "got: {err}");
        let blessed = std::fs::read_to_string(&path).unwrap();
        assert!(
            blessed.ends_with("--- expect shape\np.name: String\np.age: I32?\n"),
            "got: {blessed}"
        );
        assert!(
            blessed.contains("{\"p.age\":30,\"p.name\":\"alice\"}"),
            "got: {blessed}"
        );
    }
}

#[tokio::test]
async fn execution_reports_a_row_mismatch() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{QUERY}--- expect unordered\n{{\"p.name\": \"nobody\"}}\n{SHAPE}"
    );
    let case = parse_case("mismatch", &text).unwrap();
    let err = execute_case(&case, Path::new("unused.gqt"), false)
        .await
        .unwrap_err();
    assert!(err.contains("row mismatch"), "got: {err}");
    assert!(err.contains("step 1 (query)"), "got: {err}");
}

#[tokio::test]
async fn bless_rewrites_the_failing_expect_and_converges() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bless_case.gqt");
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{QUERY}--- expect unordered\n{{\"p.name\": \"nobody\"}}\n{SHAPE}"
    );
    std::fs::write(&path, &text).unwrap();
    let case = parse_case("bless_case", &text).unwrap();
    let err = execute_case(&case, &path, true).await.unwrap_err();
    assert!(err.contains("expect rewritten"), "got: {err}");

    let blessed = std::fs::read_to_string(&path).unwrap();
    assert!(blessed.contains("{\"p.name\":\"alice\"}"), "got: {blessed}");
    let case = parse_case("bless_case", &blessed).unwrap();
    execute_case(&case, &path, false).await.unwrap();
}

#[test]
fn refuses_duplicate_issue_header() {
    let text = format!("{HDR}# issue: none\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("x", &text).contains("duplicate"));
}

#[test]
fn refuses_empty_red_on_value() {
    let text = format!("# issue: 7\n# red_on: \n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("issue_7_x", &text).contains("needs a value"));
    let text = format!("# issue: 7\n# red_on:\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("issue_7_x", &text).contains("not `# <key>: <value>`"));
}

#[test]
fn refuses_noncanonical_issue_header_number() {
    let text = format!("# issue: 0563\n# red_on: 2026-01-01, red.\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("issue_563_x", &text).contains("no sign or leading zeros"));
    let text = format!("# issue: +563\n# red_on: 2026-01-01, red.\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("issue_563_x", &text).contains("no sign or leading zeros"));
}

#[test]
fn refuses_leading_zero_issue_digits() {
    let text = format!("# issue: 7\n# red_on: 2026-01-01, red.\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert!(refusal("issue_007_x", &text).contains("leading zeros"));
}

#[test]
fn refuses_arguments_on_bare_sections() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- restart now\n");
    assert!(refusal("x", &text).contains("takes no arguments"));
    let junk_query =
        "--- query fast\nquery all() {\n    match { $p: Person }\n    return { $p.name }\n}\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{junk_query}{EXPECT}");
    assert!(refusal("x", &text).contains("takes no arguments"));
}

#[test]
fn refuses_crlf_line_endings() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}").replace('\n', "\r\n");
    assert!(refusal("x", &text).contains("line endings"));
}

#[test]
fn refuses_loop_range_over_the_cap() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- loop $i 0 10001\n{QUERY}{EXPECT}--- endloop\n");
    assert!(refusal("x", &text).contains("10000 cap"));
}

#[test]
fn refuses_signed_or_padded_numeric_tokens() {
    let text =
        format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}--- expect affected: nodes=+1 edges=0\n");
    assert!(refusal("x", &text).contains("nodes=<N> edges=<M>"));
    let text = format!("{HDR}{SCHEMA}{SEED}--- loop $i 00 2\n{QUERY}{EXPECT}--- endloop\n");
    assert!(refusal("x", &text).contains("plain decimal"));
}

#[test]
fn refuses_ok_expect_with_body() {
    let text = format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}--- expect ok\nstray\n");
    assert!(refusal("x", &text).contains("carries no body"));
}

#[test]
fn refuses_affected_expect_with_body() {
    let text =
        format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}--- expect affected: nodes=1 edges=0\nstray\n");
    assert!(refusal("x", &text).contains("carries no body"));
}

#[test]
fn refuses_schema_inside_a_loop() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- foreach $x a\n{SCHEMA}{QUERY}{EXPECT}--- endloop\n");
    assert!(refusal("x", &text).contains("out of position"));
}

#[test]
fn refuses_loop_headers_with_a_body() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- loop $i 0 2\nstray\n{QUERY}{EXPECT}--- endloop\n");
    assert!(refusal("x", &text).contains("carries no body"));
    let text = format!("{HDR}{SCHEMA}{SEED}--- loop $i 0 2\n{QUERY}{EXPECT}--- endloop\nstray\n");
    assert!(refusal("x", &text).contains("carries no body"));
}

#[test]
fn refuses_nearest_over_a_string_property() {
    let query = "--- query\nquery q() {\n    match { let $pop = { match { $p: Person } return { $p } }, from nearest($pop, $p.name, $p.name, k: 3) as $distance }\n    return { $p.name }\n    order { $distance }\n    limit 3\n}\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{query}--- expect unordered\n");
    assert!(refusal("x", &text).contains("vector parameter"));
}

#[test]
fn traversal_header_forces_index_builds() {
    for mode in ["auto", "indexed", "csr"] {
        let text = format!("{HDR}# traversal: {mode}\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
        let case = parse_case("x", &text).unwrap();
        assert!(case.needs_indices);
        assert_eq!(case.traversal, Some(mode));
    }
}

#[test]
fn writer_header_takes_held_once_and_only_on_the_cases_own_store() {
    let plain = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}");
    let plain = parse_case("x", &plain).unwrap();
    assert!(!plain.writer_held);
    admit_served(&plain).unwrap();

    let text = format!("{HDR}# writer: held\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    let case = parse_case("x", &text).unwrap();
    assert!(case.writer_held);
    assert!(!case.needs_indices);
    case.admit_store(None).unwrap();
    let refused = admit_served(&case).unwrap_err();
    assert!(refused.contains("the `# writer:` pin"), "{refused}");

    let runner = SCHEMA.split("--- schema").next().unwrap();
    let on_a_store = |header: &str| {
        let text = format!("{HDR}{header}{runner}{QUERY}{EXPECT}");
        parse_case("x", &text)
            .unwrap()
            .admit_store(Some("file:///tmp/graph"))
    };
    on_a_store("").unwrap();
    let refused = on_a_store("# writer: held\n").unwrap_err();
    assert!(
        refused.contains("`# writer: held` cannot run on --store"),
        "{refused}"
    );

    let text = format!("{HDR}# writer: Held\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    let reason = refusal("x", &text);
    assert!(reason.contains("`# writer:` takes `held`"), "{reason}");
    let twice = format!("{HDR}# writer: held\n# writer: held\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    let reason = refusal("x", &twice);
    assert!(reason.contains("duplicate `# writer:` header"), "{reason}");
}

#[test]
fn catalog_header_takes_chain_or_log_once() {
    let required = |value: &str| {
        let text = format!("{HDR}# catalog: {value}\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
        parse_case("x", &text).unwrap().catalog()
    };
    let plain = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}");
    assert_eq!(parse_case("x", &plain).unwrap().catalog(), None);
    for requirement in [CatalogRequirement::Chain, CatalogRequirement::Log] {
        assert_eq!(required(requirement.spelling()), Some(requirement));
    }

    let text = format!("{HDR}# catalog: wal\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    let reason = refusal("x", &text);
    assert!(
        reason.contains("`# catalog:` takes `chain` or `log`"),
        "{reason}"
    );
    let twice = format!("{HDR}# catalog: chain\n# catalog: log\n{SCHEMA}{SEED}{QUERY}{EXPECT}");
    let reason = refusal("x", &twice);
    assert!(reason.contains("duplicate `# catalog:` header"), "{reason}");
}

const FORKS: &str = "--- branches generate: v1 seed: 0 count: 2 prefix: w from: main\ntables:\n  - kind: node\n    name: Person\n    rows: 1\n    commits: 1\n    columns:\n      name: {kind: key, prefix: \"${branch}-\", width: 3}\n";

#[test]
fn fixture_recipe_holds_the_fixture_alone() {
    let recipe = |text: &str, catalog| {
        parse_case("x", text)
            .unwrap()
            .fixture_recipe(catalog)
            .unwrap()
    };
    let chain = |text: &str| recipe(text, CatalogRequirement::Chain);
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}");
    let first = chain(&text);
    for steps in [
        format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{EXPECT_OK}"),
        text.replace("10000", "20000"),
        text.replace(HDR, "# issue: none\n# notes: another note\n"),
        text.replace(HDR, "# issue: none\n# catalog: chain\n"),
        text.replace("--- query", "\n\n--- query"),
    ] {
        assert_eq!(chain(&steps), first, "{steps}");
    }

    let changed = [
        chain(&text.replace("\"name\":\"alice\"", "\"name\":\"bob\"")),
        chain(&text.replace("name: String @key", "name: String @key\n    age: I32?")),
        chain(&format!("{HDR}{SCHEMA}{SEED}{FORKS}{QUERY}{EXPECT}")),
        chain(&text.replace(HDR, "# issue: none\n# traversal: indexed\n")),
        recipe(&text, CatalogRequirement::Log),
    ];
    let distinct: HashSet<&String> = changed.iter().chain([&first]).collect();
    assert_eq!(distinct.len(), changed.len() + 1);

    let runner = SCHEMA.split("--- schema").next().unwrap();
    let bare = parse_case("x", &format!("{HDR}{runner}{QUERY}{EXPECT}")).unwrap();
    assert_eq!(bare.fixture_recipe(CatalogRequirement::Chain), None);
}

#[test]
fn fixture_recipe_parses_and_binds_the_sweep() {
    let generated = GENERATED_PERSON.replace("rows: 1", "rows: ${W}");
    let text = block_case(SWEPT, "--- concurrent measured", "x${W}")
        .replace(HDR, "# issue: none\n# traversal: csr\n")
        .replace(
            SEED,
            &format!("--- seed generate: v1 seed: 0\n{generated}{FORKS}"),
        );
    let case = parse_case_at("measured", &text, Some(4)).unwrap();
    let recipe = case.fixture_recipe(CatalogRequirement::Log).unwrap();
    assert!(
        recipe.contains("rows: 4\n") && !recipe.contains("${W}"),
        "{recipe}"
    );
    let parsed = parse_case("fixture", &recipe).unwrap();
    assert!(parsed.items.is_empty() && parsed.needs_indices);
    assert_eq!(parsed.catalog(), Some(CatalogRequirement::Log));
    assert!(parsed.fixture.as_ref().unwrap().branches.is_some());
    assert_eq!(
        parsed.fixture_recipe(CatalogRequirement::Log).unwrap(),
        recipe,
        "a recipe is its own recipe"
    );
}

/// The `# writer: held` pin makes the case's process the writer of `main`:
/// the runner's claim is one `__manifest` version that moves no head, and a
/// claim after the case answers that epoch and writes nothing.
#[tokio::test]
async fn writer_header_claims_main_in_one_version_that_moves_no_head() {
    for held in [false, true] {
        let pin = if held { "# writer: held\n" } else { "" };
        let text = format!("{HDR}{pin}{SCHEMA}{SEED}{QUERY}{EXPECT}");
        let case = parse_case("x", &text).unwrap();
        let (session, uri, _dir) = open_case_store(&case).await.unwrap();
        let (seeded, head) = main_version_and_head(session.db()).await;

        let session = execute_steps(
            &case,
            Path::new("unused.gqt"),
            false,
            session,
            &uri,
            None,
            &PlainHost,
            &(),
        )
        .await
        .unwrap();
        assert_eq!(
            main_version_and_head(session.db()).await,
            (seeded + u64::from(held), head.clone()),
            "held={held}"
        );
        assert_eq!(session.db().claim_branch_writer("main").await.unwrap(), 1);
        assert_eq!(
            main_version_and_head(session.db()).await,
            (seeded + 1, head),
            "held={held}: one claim version stands above the seed, whoever claimed first"
        );
    }
}

async fn main_version_and_head(db: &omnigraph::db::Omnigraph) -> (u64, omnigraph::db::SnapshotId) {
    (
        db.graph_manifest_version_of(ReadTarget::branch("main"))
            .await
            .unwrap(),
        db.resolve_snapshot("main").await.unwrap(),
    )
}

#[test]
fn pin_violation_names_the_path_that_ran() {
    assert_eq!(pin_violation("indexed", 3, 0, true), None);
    assert_eq!(pin_violation("csr", 0, 2, true), None);
    assert_eq!(pin_violation("indexed", 0, 0, false), None);
    let v = pin_violation("indexed", 1, 2, false).unwrap();
    assert!(
        v.contains("pinned `indexed`, ran `csr` on 2 expand(s)"),
        "{v}"
    );
    let v = pin_violation("csr", 4, 0, false).unwrap();
    assert!(
        v.contains("pinned `csr`, ran `indexed` on 4 expand(s)"),
        "{v}"
    );
    let v = pin_violation("indexed", 0, 0, true).unwrap();
    assert!(v.contains("no expand ran on it"), "{v}");
    let v = pin_violation("csr", 0, 0, true).unwrap();
    assert!(v.contains("no expand ran on it"), "{v}");
}

const PIN_QUERY: &str = "--- query\nquery friends() {\n    match {\n        $a: Person, $a knows $b, $b: Person\n    }\n    \
                         return { $b.name }\n}\n";

/// What a `--- pin` section refuses; a refused case has no `expect` form.
#[test]
fn pin_section_refusals_name_the_rule() {
    let case = |header: &str, steps: &str| {
        format!("{HDR}{header}{TRAVERSAL_SCHEMA}{TRAVERSAL_SEED}{steps}")
    };
    let pinned = |body: &str| format!("{PIN_QUERY}--- pin\n{body}{TRAVERSAL_EXPECT}");
    let pin = "--- pin\naccess_path $b: id_lookup\n";
    let block = "--- concurrent\nw1: query add() { insert Person { name: \"cat\" } }\nr1: query all() { match { $p: Person } return { $p.name } }\n";
    let refused = [
        (
            case("", &format!("{pin}{PIN_QUERY}{TRAVERSAL_EXPECT}")),
            "must directly follow a query declaration",
        ),
        (
            case("", &format!("{MUTATE}{pin}{PARAMS}{EXPECT_OK}")),
            "must directly follow a query declaration",
        ),
        (
            case("", &format!("{block}{pin}{BLOCK_EXPECT}")),
            "must directly follow a query declaration",
        ),
        (
            case("", &format!("{PIN_QUERY}{pin}{pin}{TRAVERSAL_EXPECT}")),
            "a second `--- pin`",
        ),
        (
            case(
                "",
                &format!("{TRAVERSAL_QUERY}{pin}{TRAVERSAL_PARAMS}{TRAVERSAL_EXPECT}"),
            ),
            "`--- params` comes before the step's `--- pin`",
        ),
        (
            case(
                "",
                &format!("{PIN_QUERY}--- pin plan\naccess_path $b: id_lookup\n{TRAVERSAL_EXPECT}"),
            ),
            "unknown section `--- pin plan`",
        ),
        (
            case("", &format!("{PIN_QUERY}{pin}--- expect error: boom\n")),
            "takes `unordered` or `ordered`",
        ),
        (case("", &pinned("")), "holds no pin"),
        (
            case("", &pinned("decision access_path $b: id_lookup\n")),
            "names a pass whose cost rule records its decision",
        ),
        (
            case(
                "",
                &pinned("access_path $b: id_lookup, from 2 rows hash_join\n"),
            ),
            "names a choice of `access_path`",
        ),
        (
            case("", &pinned("access_path $b: ${path}\n")),
            "names a choice of `access_path`",
        ),
        (
            case("", &pinned("expand_mode $a: csr\n")),
            "names the decision's bindings",
        ),
        (
            case(
                "",
                &pinned("access_path $b: id_lookup\naccess_path $b: hash_join\n"),
            ),
            "pins one decision twice",
        ),
        (
            case(
                "# traversal: csr\n",
                &pinned("expand_mode $a $b: indexed_scan\n"),
            ),
            "would hold two pins",
        ),
    ];
    for (text, message) in refused {
        let errors = check_text("pins", &text, false);
        assert!(
            errors.iter().any(|error| error.message.contains(message)),
            "{message}: {errors:?}\n{text}"
        );
    }
}

/// Whether a case prepares its indexes is a parsed flag no `expect` form reads.
#[test]
fn an_expand_mode_pin_prepares_the_indexes_without_a_traversal_header() {
    for (pin, prepared) in [
        ("expand_mode $a $b: csr", true),
        ("access_path $b: id_lookup", false),
    ] {
        let text = format!(
            "{HDR}{TRAVERSAL_SCHEMA}{TRAVERSAL_SEED}{PIN_QUERY}--- pin\n{pin}\n{TRAVERSAL_EXPECT}"
        );
        let case = parse_case("pins", &text).unwrap();
        assert_eq!(case.needs_indices, prepared, "{pin}");
    }
}

/// Keeps every step document the executor hands over, with its step.
#[derive(Default)]
struct DocumentRecorder(std::sync::Mutex<Vec<(usize, Value)>>);

impl Observer for DocumentRecorder {
    fn document(&self, ordinal: usize, value: impl FnOnce() -> Value) {
        self.0.lock().unwrap().push((ordinal, value()));
    }
}

/// No `expect` form reads the document the runner keeps for a step.
#[tokio::test]
async fn a_pinned_steps_document_lists_its_pins() {
    let text = format!(
        "{HDR}{TRAVERSAL_SCHEMA}{TRAVERSAL_SEED}{PIN_QUERY}--- pin\naccess_path $b: id_lookup\n{TRAVERSAL_EXPECT}{PIN_QUERY}{TRAVERSAL_EXPECT}"
    );
    let case = parse_case("pins", &text).unwrap();
    let (session, uri, _dir) = open_case_store(&case).await.unwrap();
    let recorder = DocumentRecorder::default();
    execute_steps(
        &case,
        Path::new("unused.gqt"),
        false,
        session,
        &uri,
        None,
        &PlainHost,
        &recorder,
    )
    .await
    .unwrap();
    let documents = recorder.0.into_inner().unwrap();
    let [(1, pinned), (2, unpinned)] = documents.as_slice() else {
        panic!("one document per query step: {documents:?}");
    };
    assert_eq!(
        pinned["pins"],
        serde_json::json!([{"pass": "access_path", "bindings": ["b"], "choice": "id_lookup"}])
    );
    assert!(unpinned.get("pins").is_none(), "{unpinned}");
}

/// An untaken pin fails its step before any claim is read, and a loop value
/// that is no choice of its pass fails the iteration that carries it.
#[tokio::test]
async fn an_untaken_pin_and_a_loop_value_that_is_no_choice_fail_their_step() {
    let run = |steps: String| async move {
        let text = format!("{HDR}# traversal: auto\n{TRAVERSAL_SCHEMA}{TRAVERSAL_SEED}{steps}");
        let case = parse_case("pins", &text).unwrap();
        execute_case(&case, Path::new("unused.gqt"), false).await
    };
    let untaken = run(format!(
        "{PIN_QUERY}--- pin\naccess_path $a: hash_join\n{TRAVERSAL_EXPECT}--- expect plan\nhash join $a\n"
    ))
    .await
    .unwrap_err()
    .to_string();
    assert!(
        untaken.contains("pinned `access_path $a: hash_join`, but the plan did not take it"),
        "{untaken}"
    );
    let looped = |values: &str| {
        run(format!(
            "--- foreach $mode {values}\n{PIN_QUERY}--- pin\nexpand_mode $a $b: ${{mode}}\n{TRAVERSAL_EXPECT}--- endloop\n"
        ))
    };
    let no_choice = looped("csr sideways").await.unwrap_err().to_string();
    assert!(
        no_choice.contains("$mode=sideways")
            && no_choice.contains("`sideways` is no choice of `expand_mode`"),
        "{no_choice}"
    );
    looped("csr indexed_scan").await.unwrap();
}

#[test]
fn expects_expand_ignores_bound_edges_and_plain_bindings() {
    let unbound = parse_query(TRAVERSAL_QUERY.trim_start_matches("--- query\n")).unwrap();
    assert!(expects_expand(unbound.single_decl()));
    let bound = "query f($n: String) {\n    match {\n        $a: Person,\n        \
                 $a $k:knows $b,
                 $a.name = $n,\n    }\n    return { $b.name }\n}\n";
    let bound = parse_query(bound).unwrap();
    assert!(!expects_expand(bound.single_decl()));
    let plain = parse_query(QUERY.trim_start_matches("--- query\n")).unwrap();
    assert!(!expects_expand(plain.single_decl()));
    let negated = "query f() {\n    match { $a: Person, not exists { $x: Person, $a knows $x } }\n    \
                   return { $a.name }\n}\n";
    let negated = parse_query(negated).unwrap();
    assert!(!expects_expand(negated.single_decl()));
}

/// A two-node, one-edge graph with a one-hop traversal, for the pin tests.
const TRAVERSAL_SCHEMA: &str = "--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n--- schema\nnode Person {\n    name: String @key\n}\n\n\
                                edge Knows: Person -> Person {\n    since: I64\n}\n";
const TRAVERSAL_SEED: &str = "--- seed\n{\"type\":\"Person\",\"data\":{\"name\":\"alice\"}}\n\
                              {\"type\":\"Person\",\"data\":{\"name\":\"bob\"}}\n\
                              {\"edge\":\"Knows\",\"id\":\"k-1\",\"from\":\"alice\",\"to\":\"bob\",\"data\":{\"since\":2020}}\n";
const TRAVERSAL_QUERY: &str =
    "--- query\nquery friends($n: String) {\n    match {\n        $a: Person,\n        \
                               $a knows $b,
                               $a.name = $n,\n    }\n    return { $b.name }\n}\n";
const TRAVERSAL_PARAMS: &str = "--- params\n{\"n\": \"alice\"}\n";
const TRAVERSAL_EXPECT: &str =
    "--- expect unordered\n{\"b.name\": \"bob\"}\n--- expect shape\nb.name: String\n";

/// The pin reaches the executor on both paths: a pinned step runs its
/// expands on the pinned path only, and the probes see them (a zero count
/// on both paths would make the check vacuous).
#[tokio::test]
async fn pinned_step_runs_only_its_pinned_path() {
    for (mode, expect_indexed) in [("indexed", true), ("csr", false)] {
        let text = format!(
            "{HDR}# traversal: {mode}\n{TRAVERSAL_SCHEMA}{TRAVERSAL_SEED}{TRAVERSAL_QUERY}{TRAVERSAL_PARAMS}{TRAVERSAL_EXPECT}"
        );
        let case = parse_case("pinned", &text).unwrap();
        execute_case(&case, Path::new("unused.gqt"), false)
            .await
            .unwrap_or_else(|e| panic!("{mode}: {e}"));

        let (session, _uri, _dir) = open_case_store(&case).await.unwrap();
        assert_eq!(session.settings().traversal().as_str(), mode);
        let Some(Item::Step(Step::Query(step))) = case.items.first() else {
            panic!("first item is the query step");
        };
        let params = build_params(
            step.params_raw.as_ref(),
            &step.decl.params,
            None,
            &Bindings::new(),
        )
        .unwrap();
        let (outcome, counts) = under_traversal(
            Some(mode),
            session.query(
                ReadTarget::branch("main"),
                &step.source,
                &step.name,
                &params,
            ),
        )
        .await;
        outcome.unwrap();
        let counts = counts.unwrap();
        let (indexed, csr) = (
            counts.indexed.load(Ordering::Relaxed),
            counts.csr.load(Ordering::Relaxed),
        );
        if expect_indexed {
            assert!(
                indexed >= 1 && csr == 0,
                "{mode}: indexed={indexed} csr={csr}"
            );
        } else {
            assert!(
                csr >= 1 && indexed == 0,
                "{mode}: indexed={indexed} csr={csr}"
            );
        }
    }
}

/// A reset that zeroed the pin to `auto` would switch the pin check off
/// silently; `pinned_mode` returning `None` drops the probes, and the
/// stage fails loudly instead.
#[tokio::test]
async fn traversal_pin_survives_settings_steps_and_rebind() {
    let text = format!(
        "{HDR}# traversal: csr\n{TRAVERSAL_SCHEMA}{TRAVERSAL_SEED}{TRAVERSAL_QUERY}{TRAVERSAL_PARAMS}{TRAVERSAL_EXPECT}\
         --- mutate\nset merge_lineage = off;\n\n--- expect ok\n\n\
         --- mutate\nreset all;\n\n--- expect ok\n\n\
         --- restart\n"
    );
    let case = parse_case("pinned", &text).unwrap();
    let (mut session, uri, _dir) = open_case_store(&case).await.unwrap();
    let Some(Item::Step(Step::Query(query))) = case.items.first() else {
        panic!("first item is the query step");
    };
    assert_csr_pin_runs(&session, query, "baseline").await;

    let baseline_lineage = SessionSettings::default().get(SettingId::MergeLineage);
    let (mut settings_steps, mut reopens) = (0, 0);
    for item in &case.items[1..] {
        let Item::Step(step) = item else {
            panic!("the case has no loops");
        };
        let stage = match step {
            Step::Settings(s) => {
                run_settings_step(&(), &mut session, s, None)
                    .unwrap_or_else(|f| panic!("{}: {}", f.label, f.message));
                settings_steps += 1;
                let name = s.statements[0].statement_name();
                let lineage = session.settings().get(SettingId::MergeLineage);
                match name {
                    "set" => assert_eq!(lineage, "off"),
                    "reset" => assert_eq!(lineage, baseline_lineage),
                    other => panic!("unexpected statement `{other}`"),
                }
                format!("after `{name}`")
            }
            Step::Restart { .. } => {
                let detached = session.detach();
                let db = Omnigraph::open(&uri).await.unwrap();
                session = detached.attach(Arc::new(db));
                reopens += 1;
                "after reopen".to_string()
            }
            other => panic!("unexpected step {other:?}"),
        };
        assert_csr_pin_runs(&session, query, &stage).await;
    }
    assert_eq!((settings_steps, reopens), (2, 1));
}

/// The session still pins `csr`, and a run of `step` through the runner's
/// own pin plumbing expands on the csr path only.
async fn assert_csr_pin_runs(session: &Session, step: &QueryStep, stage: &str) {
    assert_eq!(session.settings().traversal(), Traversal::Csr, "{stage}");
    let params = build_params(
        step.params_raw.as_ref(),
        &step.decl.params,
        None,
        &Bindings::new(),
    )
    .unwrap();
    let (outcome, counts) = under_traversal(
        pinned_mode(session),
        session.query(
            ReadTarget::branch("main"),
            &step.source,
            &step.name,
            &params,
        ),
    )
    .await;
    outcome.unwrap_or_else(|e| panic!("{stage}: {e}"));
    let counts = counts.unwrap_or_else(|| panic!("{stage}: the pin dropped, no probes attached"));
    let (indexed, csr) = (
        counts.indexed.load(Ordering::Relaxed),
        counts.csr.load(Ordering::Relaxed),
    );
    assert!(
        csr >= 1 && indexed == 0,
        "{stage}: indexed={indexed} csr={csr}"
    );
}

#[test]
fn refuses_ordered_expect_with_an_aggregate_in_return() {
    let query = "--- query\nquery q($t: String) {\n    match { let $pop = { match { $p: Person, match_terms($p.name, terms($t, mode: any)) } return { $p } }, from bm25($pop, $p.name, $t) as $score }\n    \
                 return { count($p) as $total }\n}\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{query}--- expect ordered\n");
    assert!(refusal("x", &text).contains("order` clause"));
    let unranked = "--- query\nquery q() {\n    match { $p: Person }\n    \
                    return { $p.name, count($p) as $total }\n    order { $total desc }\n}\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{unranked}--- expect ordered\n");
    assert!(refusal("x", &text).contains("aggregate in its `return` list"));
    let text =
        format!("{HDR}{SCHEMA}{SEED}{query}--- expect unordered\n--- expect shape\ntotal: I64?\n");
    parse_case("x", &text).unwrap();
    let query = "--- query\nquery q($t: String) {\n    match { let $pop = { match { $p: Person } return { $p } }, from bm25($pop, $p.name, $t) as $score }\n    \
                 return { $p.name, count($p) as $total }\n    order { $total desc }\n    limit 3\n}\n";
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{query}--- expect ordered\n--- expect shape\np.name: String\ntotal: I64?\n"
    );
    parse_case("x", &text).unwrap();
}

#[test]
fn refuses_ordered_expect_with_rank_only_distinct_issue_953() {
    for (ranking, score) in [
        (
            "let $pop = { match { $p: Person } return { $p } }, from nearest($pop, $p.vec, $v, k: 3) as $distance",
            "$distance",
        ),
        (
            "let $pop = { match { $p: Person } return { $p } }, from bm25($pop, $p.name, $t) as $score",
            "$score desc",
        ),
        (
            "let $all = { match { $p: Person } return { $p } }, from rrf(nearest($all, $p.vec, $v, k: 3), bm25($all, $p.name, $t), rank_constant: 60) as $score",
            "$score desc",
        ),
    ] {
        let query = format!(
            "--- query\nquery q($v: Vector(4), $t: String) {{\n\
             match {{ {ranking} }}\nreturn distinct {{ $p.name }}\n\
             order {{ {score} }}\nlimit 3\n}}\n"
        );
        let text = format!("{HDR}{SCHEMA}{SEED}{query}--- expect ordered\n{SHAPE}");
        assert!(refusal("x", &text).contains("rank-only `return distinct`"));
        let text = format!("{HDR}{SCHEMA}{SEED}{query}--- expect unordered\n{SHAPE}");
        parse_case("x", &text).unwrap();
        for accepted in [
            query.replace("return distinct", "return"),
            query.replace(
                &format!("order {{ {score} }}"),
                &format!("order {{ {score}, $p.name }}"),
            ),
            query.replace(&format!("order {{ {score} }}"), "order { $p.name }"),
        ] {
            let text = format!("{HDR}{SCHEMA}{SEED}{accepted}--- expect ordered\n{SHAPE}");
            parse_case("x", &text).unwrap();
        }
    }
}

const SET_MERGE_OFF: &str = "--- mutate\nset merge_lineage = off;\n--- expect ok\n";
const SHOW_MERGE_LINEAGE: &str = "--- query\nshow merge_lineage;\n--- expect unordered\n{\"name\": \"merge_lineage\", \"value\": \"off\", \"default\": \"on\", \"source\": \"file\", \"scope\": \"request\"}\n--- expect shape\nname: String\nvalue: String\ndefault: String\nsource: String\nscope: String\n";

/// The settings statements the compiler and the scope rule refuse, each with
/// the definition's message (the Session settings RFC, The statements): the runner refuses
/// the case at parse time, so no case can carry these as expectations.
#[test]
fn refuses_settings_statements_the_definition_refuses() {
    let text = format!("{HDR}{SCHEMA}{SEED}--- mutate\nset merge_lineage = v3;\n--- expect ok\n");
    let reason = refusal("x", &text);
    assert!(reason.contains("unknown value `v3`"), "{reason}");
    let text = format!("{HDR}{SCHEMA}{SEED}--- query\nshow traversal;\n--- expect unordered\n");
    let reason = refusal("x", &text);
    assert!(reason.contains("unknown setting `traversal`"), "{reason}");
}

/// A `process` setting in a case body is refused, with the line of the
/// statement, and `reset all` names no setting so the scope rule accepts it.
#[test]
fn refuses_a_process_setting_anywhere_in_a_case_body() {
    let needle = "`rrf_plan` is a process setting";
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- mutate\nset merge_lineage = off;\nset merge_lineage = on; set rrf_plan = force_prefilter;\n--- expect ok\n"
    );
    let reason = refusal_at("x", &text);
    assert!(reason.contains(needle), "{reason}");
    assert!(
        reason.starts_with("line 16: "),
        "the line is the offending statement's own, though it shares line 16 with an earlier `set`: {reason}"
    );
    let text =
        format!("{HDR}{SCHEMA}{SEED}--- mutate\nreset all;\n--- expect ok\n{SHOW_MERGE_LINEAGE}");
    let case = parse_case("x", &text).unwrap_or_else(|e| {
        panic!("`reset all` names no setting, so the scope rule has nothing to refuse: {e}")
    });
    assert_eq!(case.items.len(), 2);
}

#[test]
fn settings_step_and_show_take_their_section_and_expect() {
    let text = format!("{HDR}{SCHEMA}{SEED}{SET_MERGE_OFF}{SHOW_MERGE_LINEAGE}");
    let case = parse_case("x", &text).unwrap();
    let [
        Item::Step(Step::Settings(settings)),
        Item::Step(Step::Show(show)),
    ] = case.items.as_slice()
    else {
        panic!("a settings step then a show step, got {:?}", case.items);
    };
    assert_eq!(settings.statements.len(), 1);
    assert_eq!(show.id, Some(SettingId::MergeLineage));
    assert!(show.prefix.is_empty());
    assert!(matches!(
        show.expect,
        QueryExpect::Rows { ordered: false, .. }
    ));

    let text = format!("{HDR}{SCHEMA}{SEED}--- query\nset merge_lineage = off;\n--- expect ok\n");
    assert!(
        refusal("x", &text).contains("a settings step is a `--- mutate` step; use `--- mutate`")
    );
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- mutate branch: b0\nset merge_lineage = off;\n--- expect ok\n"
    );
    assert!(refusal("x", &text).contains("drop the `branch:` argument"));
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- mutate\nset merge_lineage = off;\n--- expect affected: nodes=0 edges=0\n"
    );
    assert!(refusal("x", &text).contains("a settings step takes `ok`"));
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- mutate\nset merge_lineage = off;\n--- params\n{{}}\n--- expect ok\n"
    );
    assert!(refusal("x", &text).contains("a settings statement takes no params"));

    let text = format!("{HDR}{SCHEMA}{SEED}--- mutate\nshow merge_lineage;\n--- expect ok\n");
    assert!(
        refusal("x", &text)
            .contains("`show merge_lineage` under `--- mutate` is refused; use `--- query`")
    );
    let text = format!("{HDR}{SCHEMA}{SEED}--- query branch: b0\nshow all;\n--- expect ordered\n");
    assert!(refusal("x", &text).contains("drop the `branch:` argument"));
    let text = format!("{HDR}{SCHEMA}{SEED}--- query\nshow all;\n--- expect error: nope\n");
    assert!(refusal("x", &text).contains("`show all` takes `unordered` or `ordered`"));
    let text = format!("{HDR}{SCHEMA}{SEED}--- query\nshow all;\n--- expect ordered\n");
    let case = parse_case("x", &text).unwrap();
    assert!(
        matches!(case.items.as_slice(), [Item::Step(Step::Show(_))]),
        "a `show` step derives its shape and needs no `--- expect shape` section"
    );
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- query\nshow all;\n--- expect ordered\n--- expect shape\nname: String\n"
    );
    assert!(
        refusal("x", &text).contains("`show` derives its shape"),
        "a shape section that is not the derived shape is refused"
    );

    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- mutate\nset merge_lineage = off;\nbranch merge b0\n--- expect ok\n--- query\nset merge_lineage = on;\nbranch list\n--- expect unordered\n{{\"name\": \"main\"}}\n--- expect shape\nname: String\n"
    );
    let case = parse_case("x", &text).unwrap();
    let [
        Item::Step(Step::Control(merge)),
        Item::Step(Step::List(list)),
    ] = case.items.as_slice()
    else {
        panic!("a merge then a list, got {:?}", case.items);
    };
    assert_eq!(
        merge.prefix.len(),
        1,
        "a prefix before a control write rides on the step; before `branch list` it selects nothing and is accepted"
    );
    assert_eq!(
        list.ordinal, 2,
        "`ListStep` carries no prefix: the parser validates the prefix and then drops it, because `branch list` selects nothing for a setting to steer"
    );
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- query\nset merge_lineage = nope;\nbranch list\n--- expect unordered\n{{\"name\": \"main\"}}\n--- expect shape\nname: String\n"
    );
    assert!(
        refusal("x", &text).contains("unknown value `nope`"),
        "a prefix on `branch list` is validated at parse time and then dropped: `ListStep` carries none"
    );
}

#[tokio::test]
async fn bless_refuses_cases_containing_loops() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bless_loop_case.gqt");
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- foreach $x a b\n{QUERY}--- expect unordered\n{{\"p.name\": \"nobody\"}}\n{SHAPE}--- endloop\n"
    );
    std::fs::write(&path, &text).unwrap();
    let case = parse_case("bless_loop_case", &text).unwrap();
    let err = execute_case(&case, &path, true).await.unwrap_err();
    assert!(err.contains("bless: refused"), "got: {err}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
}

#[tokio::test]
async fn bless_never_rewrites_on_a_kind_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bless_kind_case.gqt");
    let query = "--- query\nquery q() {\n    match { $p: Person }\n    return { $p.nope }\n}\n";
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{query}--- expect unordered\n{{\"p.nope\": \"x\"}}\n--- expect shape\np.nope: String\n"
    );
    std::fs::write(&path, &text).unwrap();
    let case = parse_case("bless_kind_case", &text).unwrap();
    let err = execute_case(&case, &path, true).await.unwrap_err();
    assert!(err.contains("query failed"), "got: {err}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
}

#[tokio::test]
async fn params_refusal_satisfies_an_error_expect() {
    let query = "--- query\nquery q($q: String) {\n    match { $p: Person, $p.name = $q }\n    return { $p.name }\n}\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{query}--- expect error: q\n");
    let case = parse_case("x", &text).unwrap();
    execute_case(&case, Path::new("unused.gqt"), false)
        .await
        .unwrap();
}

#[test]
fn bless_splice_preserves_the_trailing_blank_separator() {
    let original = "--- expect unordered\nold\n\n--- restart\n";
    let span = BodySpan {
        start_line: 1,
        len: 2,
    };
    let rows = vec!["{\"n\":1}".to_string()];
    let out = splice_lines(original, span, &rows);
    assert_eq!(out, "--- expect unordered\n{\"n\":1}\n\n--- restart\n");
}

#[test]
fn bless_splice_replaces_only_the_expect_body() {
    let original = "--- query\nq\n--- expect unordered\nold row\nold row 2\n--- restart\n";
    let span = BodySpan {
        start_line: 3,
        len: 2,
    };
    let rows = vec!["{\"n\":1}".to_string()];
    let out = splice_lines(original, span, &rows);
    assert_eq!(
        out,
        "--- query\nq\n--- expect unordered\n{\"n\":1}\n--- restart\n"
    );
}

#[test]
fn bless_splice_inserts_into_an_empty_expect_body() {
    let original = "--- expect unordered\n--- restart\n";
    let span = BodySpan {
        start_line: 1,
        len: 0,
    };
    let rows = vec!["{\"n\":1}".to_string()];
    let out = splice_lines(original, span, &rows);
    assert_eq!(out, "--- expect unordered\n{\"n\":1}\n--- restart\n");
}

#[test]
fn runner_is_required_and_cannot_be_repeated() {
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}");
    let case = parse_case("normal", &text).unwrap();
    assert!(
        case.runner.environments[0].matches(Some("omnigraph-engine"), Some("local-filesystem"))
    );
    let runner_end = text.find("--- schema").unwrap();
    let missing = format!("{HDR}{}", &text[runner_end..]);
    assert!(refusal("normal", &missing).contains("--- runner"));
    let duplicate = text.replacen(
        "--- schema",
        &format!("{}--- schema", &text[HDR.len()..runner_end]),
        1,
    );
    assert!(parse_case("normal", &duplicate).is_err());
}

#[test]
fn fault_limits_and_loop_scope_are_enforced() {
    let fault = "--- seam\nat: mutation.post_sidecar_pre_fork\noccurrence: 1\naction: fail\nscope: next_step\n";
    let operation = "--- mutate\nquery add() { replace Person { name: \"bob\" } }\n--- expect error: injected failpoint\n";
    let prefix = format!("{HDR}{SCHEMA}{SEED}");
    assert!(
        parse_case(
            "fault_limit",
            &format!("{prefix}{}", format!("{fault}{operation}").repeat(16))
        )
        .is_ok()
    );
    assert!(
        refusal(
            "fault_limit",
            &format!("{prefix}{}", format!("{fault}{operation}").repeat(17))
        )
        .contains("at most 16")
    );
    assert!(
        refusal(
            "fault_loop",
            &format!("{prefix}--- loop $i 0 1\n{fault}{operation}--- endloop\n")
        )
        .contains("inside loops")
    );
}

async fn open_case_store(case: &Case) -> Result<(Session, String, tempfile::TempDir), String> {
    let fixture = case
        .fixture
        .as_ref()
        .ok_or("invalid_case: a case without schema and seed requires --store <URI>")?;
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir failed: {e}"))?;
    let uri = dir
        .path()
        .to_str()
        .ok_or_else(|| "temp path is not utf-8".to_string())?
        .to_string();
    let db = Omnigraph::init(&uri, &fixture.schema)
        .await
        .map_err(|e| format!("init failed: {e}"))?;
    let session = case_session(db, case)?;
    seed_case(&session, fixture, case.needs_indices).await?;
    Ok((session, uri, dir))
}

fn execute_case<'a>(
    case: &'a Case,
    path: &'a Path,
    bless: bool,
) -> futures::future::BoxFuture<'a, Result<(), String>> {
    async move {
        let (session, uri, _dir) = open_case_store(case).await?;
        execute_steps(case, path, bless, session, &uri, None, &PlainHost, &())
            .await
            .map(|_| ())
    }
    .boxed()
}

#[test]
fn core_manifest_has_no_runner_or_test_feature_dependency() {
    let manifest = include_str!("../Cargo.toml");
    for forbidden in ["omnigraph-dst", "test-util", "[build-dependencies]"] {
        assert!(
            !manifest.contains(forbidden),
            "core dependency boundary: {forbidden}"
        );
    }
    assert!(
        !Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("build.rs")
            .exists()
    );
}

#[test]
fn step_descriptors_preserve_source_and_loop_membership() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}--- loop $i 0 1\n{QUERY}{EXPECT}--- endloop\n--- restart\n{QUERY}{EXPECT}"
    );
    let case = parse_case("descriptors", &text).unwrap();
    let steps = case.steps();
    assert_eq!(steps.len(), 3);
    assert_eq!(steps[0].kind, StepKind::Query);
    assert!(steps[0].in_loop);
    assert_eq!(steps[0].source, QUERY.trim());
    assert_eq!(steps[1].kind, StepKind::Restart);
    assert!(!steps[1].in_loop);
    assert_eq!(steps[2].ordinal, 3);
    assert!(!steps[2].in_loop);
}

#[derive(Default)]
struct RecordingHost {
    events: std::sync::Mutex<Vec<String>>,
    records: std::sync::Mutex<Vec<(String, Value)>>,
    faults: std::sync::atomic::AtomicUsize,
    storage: Option<Arc<dyn StorageAdapter>>,
    refuse_start: bool,
    refuse_finish: bool,
}

impl ExecutionHost for RecordingHost {
    type StepGuard = ();

    fn arm_seams(&self, seams: &[SeamDirective], step: &Step) -> Result<(), String> {
        PlainHost.arm_seams(seams, step)
    }

    fn finish_seams(&self, guard: ()) -> Result<(), String> {
        PlainHost.finish_seams(guard)
    }

    fn reopen<'a>(
        &'a self,
        uri: &'a str,
        storage: Option<Arc<dyn StorageAdapter>>,
    ) -> futures::future::BoxFuture<'a, Result<Omnigraph, omnigraph::error::OmniError>> {
        assert!(Arc::ptr_eq(
            self.storage.as_ref().unwrap(),
            storage.as_ref().unwrap()
        ));
        self.events.lock().unwrap().push("reopen".into());
        async move { PlainHost.reopen(uri, storage).await }.boxed()
    }
}

impl Observer for RecordingHost {
    fn observe_fault(&self, _error: &omnigraph::error::OmniError) {
        self.faults
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn operation_started(&self, ordinal: usize) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("started {ordinal}"));
        if self.refuse_start {
            Err("before engine operation".into())
        } else {
            Ok(())
        }
    }

    fn operation_finished(&self, ordinal: usize) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("finished {ordinal}"));
        if self.refuse_finish {
            Err("after engine operation".into())
        } else {
            Ok(())
        }
    }

    fn record(&self, kind: &str, value: impl FnOnce() -> Value) {
        let value = value();
        if kind == "assertion" {
            self.events
                .lock()
                .unwrap()
                .push(format!("assertion {}", value["status"]));
        }
        self.records.lock().unwrap().push((kind.into(), value));
    }
}

#[tokio::test]
async fn host_refusal_stops_at_the_operation_boundary() {
    let polled = std::sync::atomic::AtomicBool::new(false);
    let host = RecordingHost {
        refuse_start: true,
        ..Default::default()
    };
    let result = operation(&host, 1, async {
        polled.store(true, Ordering::SeqCst);
    })
    .await;
    assert_eq!(result.unwrap_err(), "before engine operation");
    assert!(!polled.load(Ordering::SeqCst));
    assert_eq!(*host.events.lock().unwrap(), ["started 1"]);

    let host = RecordingHost {
        refuse_finish: true,
        ..Default::default()
    };
    let result = operation(&host, 2, async {
        polled.store(true, Ordering::SeqCst);
    })
    .await;
    assert_eq!(result.unwrap_err(), "after engine operation");
    assert!(polled.load(Ordering::SeqCst));
    assert_eq!(*host.events.lock().unwrap(), ["started 2", "finished 2"]);
}

#[tokio::test]
async fn engine_operation_finishes_before_failed_expectation() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{QUERY}{}",
        EXPECT.replace("alice", "bob")
    );
    let case = parse_case("failed_expectation", &text).unwrap();
    let (session, uri, _dir) = open_case_store(&case).await.unwrap();
    let host = RecordingHost::default();
    let result = execute_steps(
        &case,
        Path::new("unused.gqt"),
        false,
        session,
        &uri,
        None,
        &host,
        &host,
    )
    .await;
    assert!(result.is_err());
    assert_eq!(
        *host.events.lock().unwrap(),
        ["started 1", "finished 1", "assertion \"failed\""]
    );
}

#[tokio::test]
async fn restart_preserves_supplied_storage_and_returns_current_session() {
    let both = "--- expect unordered\n{\"p.name\":\"alice\"}\n{\"p.name\":\"bob\"}\n--- expect shape\np.name: String\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{EXPECT_OK}--- restart\n{QUERY}{both}");
    let case = parse_case("restart_storage", &text).unwrap();
    let (session, uri, _dir) = open_case_store(&case).await.unwrap();
    let storage: Arc<dyn StorageAdapter> =
        Arc::new(omnigraph::storage::ObjectStorageAdapter::local());
    let host = RecordingHost {
        storage: Some(storage.clone()),
        ..Default::default()
    };
    let session = execute_steps(
        &case,
        Path::new("unused.gqt"),
        false,
        session,
        &uri,
        Some(storage),
        &host,
        &host,
    )
    .await
    .unwrap();
    let result = session
        .query(
            ReadTarget::branch("main"),
            QUERY.trim_start_matches("--- query\n"),
            "all",
            &omnigraph_compiler::ParamMap::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.num_rows(), 2);
    assert_eq!(
        *host.events.lock().unwrap(),
        [
            "started 1",
            "finished 1",
            "assertion \"passed\"",
            "started 2",
            "reopen",
            "finished 2",
            "assertion \"passed\"",
            "started 3",
            "finished 3",
            "assertion \"passed\""
        ]
    );
}

/// `--- optimize` runs on the case's handle between the operation hooks with
/// no reopen: the write before it is read after it and its report is recorded.
#[tokio::test]
async fn optimize_runs_on_the_session_between_the_operation_hooks() {
    let both = "--- expect unordered\n{\"p.name\":\"alice\"}\n{\"p.name\":\"bob\"}\n--- expect shape\np.name: String\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{EXPECT_OK}--- optimize\n{QUERY}{both}");
    let case = parse_case("optimize_session", &text).unwrap();
    let (session, uri, _dir) = open_case_store(&case).await.unwrap();
    let host = RecordingHost::default();
    execute_steps(
        &case,
        Path::new("unused.gqt"),
        false,
        session,
        &uri,
        None,
        &host,
        &host,
    )
    .await
    .unwrap();
    assert_eq!(
        *host.events.lock().unwrap(),
        [
            "started 1",
            "finished 1",
            "assertion \"passed\"",
            "started 2",
            "finished 2",
            "assertion \"passed\"",
            "started 3",
            "finished 3",
            "assertion \"passed\""
        ]
    );
    let records = host.records.lock().unwrap();
    let optimize = records
        .iter()
        .find(|(kind, _)| kind == "optimize")
        .map(|(_, value)| value.clone())
        .expect("the step records its report");
    assert_eq!(
        optimize["artifact"], "skipped",
        "a schema with no edge type builds no artifact: {optimize}"
    );
    assert!(
        optimize["datasets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|table| table["type_key"] == "node:Person"),
        "{optimize}"
    );
}

#[test]
fn descriptor_echo_distinguishes_branches_with_identical_queries() {
    let query_on_branch = QUERY.replacen("--- query", "--- query branch: b0", 1);
    let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}{query_on_branch}{EXPECT}");
    let case = parse_case("branch_echo", &text).unwrap();
    let steps = case.steps();
    assert_eq!(steps[0].source, QUERY.trim());
    assert_eq!(steps[1].source, query_on_branch.trim());
    assert_ne!(steps[0].source, steps[1].source);
}

#[tokio::test]
async fn traversal_pin_preserves_the_hosts_query_io_probes() {
    let inherited = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let probes = omnigraph::instrumentation::QueryIoProbes {
        probe_count: inherited.clone(),
        ..Default::default()
    };
    omnigraph::instrumentation::with_query_io_probes(probes, async {
        let (_, counts) = super::under_traversal(Some("indexed"), async {
            let current = omnigraph::instrumentation::capture_query_io_probes().unwrap();
            current
                .probe_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            current
                .expand_indexed_runs
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        })
        .await;
        assert_eq!(
            counts
                .unwrap()
                .indexed
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    })
    .await;
    assert_eq!(inherited.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn a_plan_section_follows_a_load_or_mutate_steps_expect_only() {
    const CSV: &str = "--- csv people.csv\nname\ncarol\n";
    const LOAD: &str =
        "--- mutate\nload csv \"people.csv\" into node:Person mode overwrite header\n";
    const PLAN: &str = "--- expect plan\nload route: plan\nload write: overwrite fragments\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{CSV}{LOAD}{EXPECT_OK}{PLAN}");
    let case = parse_case("load_plan", &text).unwrap();
    let [
        Item::Step(Step::Control(ControlStep {
            write: ControlWrite::Load {
                plan: Some(plan), ..
            },
            ..
        })),
    ] = case.items.as_slice()
    else {
        panic!("expected one load step carrying a plan expect");
    };
    assert_eq!(plan.lines.len(), 2);
    let after_error = text.replace("--- expect ok\n", "--- expect error: anything\n");
    assert!(parse_case("load_plan", &after_error).is_err());
    let after_a_query = format!("{HDR}{SCHEMA}{SEED}{CSV}{LOAD}{EXPECT_OK}{QUERY}{EXPECT}{PLAN}");
    assert!(parse_case("load_plan", &after_a_query).is_err());
    let malformed = text.replace("load route: plan", "load route: express");
    assert!(parse_case("load_plan", &malformed).is_err());
    let on_a_mutation = format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{EXPECT_OK}{PLAN}");
    let case = parse_case("load_plan", &on_a_mutation).unwrap();
    let [Item::Step(Step::Mutate(step))] = case.items.as_slice() else {
        panic!("expected one mutate step carrying a plan expect");
    };
    assert_eq!(step.plan.as_ref().map(|plan| plan.lines.len()), Some(2));
    let before_the_expect = format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{PLAN}{EXPECT_OK}");
    assert!(parse_case("load_plan", &before_the_expect).is_err());
}

/// The negative corpus, `tests/invalid/<code>_<name>.gqt`: one case per
/// rule, broken on purpose at a known line, and the (code, line) pairs
/// `--check` must report for it, written here from the rule, not recorded.
#[test]
fn every_invalid_case_reports_the_code_and_line_its_author_wrote() {
    use CaseErrorCode::*;
    const INVALID: &[(&str, &[(CaseErrorCode, usize)])] = &[
        (
            "batch_bound_branches_recipe_loads_nothing",
            &[(BatchBound, 14)],
        ),
        ("batch_bound_commits_above_rows", &[(BatchBound, 12)]),
        ("batch_bound_commits_with_zero_rows", &[(BatchBound, 12)]),
        (
            "batch_bound_one_commit_over_the_batch_cap",
            &[(BatchBound, 12)],
        ),
        ("bind_shape_bind_before_any_write", &[(BindShape, 14)]),
        ("body_shape_bench_duration_of_zero", &[(BodyShape, 7)]),
        ("body_shape_bench_names_a_rate", &[(BodyShape, 7)]),
        (
            "body_shape_bench_names_a_rate_with_no_value",
            &[(BodyShape, 7)],
        ),
        (
            "body_shape_bench_sweep_values_do_not_rise",
            &[(BodyShape, 7)],
        ),
        (
            "body_shape_bench_sweeps_a_lower_case_name",
            &[(BodyShape, 7)],
        ),
        ("body_shape_bench_sweeps_two_names", &[(BodyShape, 7)]),
        ("body_shape_bench_without_a_duration", &[(BodyShape, 7)]),
        (
            "body_shape_branches_count_above_the_cap",
            &[(BodyShape, 14)],
        ),
        ("body_shape_optimize_with_an_argument", &[(BodyShape, 20)]),
        ("body_shape_recipe_rows_above_the_limit", &[(BodyShape, 12)]),
        ("body_shape_restart_with_an_argument", &[(BodyShape, 20)]),
        (
            "body_shape_row_above_the_batch_byte_bound",
            &[(BodyShape, 12)],
        ),
        ("corpus_timeout_budget_above_the_cap", &[(CorpusTimeout, 3)]),
        (
            "corpus_timeout_quoted_key_above_the_cap",
            &[(CorpusTimeout, 3)],
        ),
        ("duplicate_header_issue_twice", &[(DuplicateHeader, 2)]),
        (
            "expect_mode_for_step_ok_on_a_query",
            &[(ExpectModeForStep, 16)],
        ),
        (
            "expect_mode_missing_bare_expect",
            &[(ExpectModeMissing, 16)],
        ),
        (
            "expect_without_step_expect_before_any_step",
            &[(ExpectWithoutStep, 14)],
        ),
        ("file_name_issue_case_misnamed", &[(FileName, 1)]),
        ("header_shape_issue_without_value", &[(HeaderShape, 1)]),
        ("loop_header_loop_without_bounds", &[(LoopHeader, 14)]),
        ("loop_structure_loop_never_closed", &[(LoopStructure, 14)]),
        (
            "missing_expect_before_endloop_leaves_the_next_loop_clean",
            &[(MissingExpect, 19)],
        ),
        ("missing_expect_query_after_query", &[(MissingExpect, 16)]),
        ("missing_issue_issue_as_a_word", &[(MissingIssue, 1)]),
        ("missing_issue_no_header", &[(MissingIssue, 1)]),
        (
            "missing_red_on_issue_case_without_red_on",
            &[(MissingRedOn, 1), (FileName, 1)],
        ),
        ("missing_runner_schema_first", &[(MissingRunner, 2)]),
        ("missing_shape_rows_without_shape", &[(MissingShape, 16)]),
        (
            "params_placement_params_before_any_step",
            &[(ParamsPlacement, 14)],
        ),
        (
            "query_parse_bound_operand_beside_a_syntax_error",
            &[(QueryParse, 19)],
        ),
        (
            "query_parse_schema_beside_a_seed_comment",
            &[(QueryParse, 7), (BodyShape, 13)],
        ),
        ("query_parse_unclosed_brace", &[(QueryParse, 14)]),
        ("reference_skip_after_a_mutate_step", &[(ReferenceSkip, 18)]),
        ("reference_skip_without_a_reason", &[(ReferenceSkip, 19)]),
        ("runner_config_timeout_as_a_word", &[(RunnerConfig, 2)]),
        ("section_order_bench_after_the_steps", &[(SectionOrder, 20)]),
        (
            "section_order_bench_without_a_measured_block",
            &[(SectionOrder, 7)],
        ),
        ("section_order_branches_after_a_step", &[(SectionOrder, 19)]),
        (
            "section_order_measured_block_without_a_bench_section",
            &[(SectionOrder, 14)],
        ),
        (
            "section_order_schema_after_a_step",
            &[(SectionOrder, 12), (SectionOrder, 17)],
        ),
        ("section_order_seam_before_an_expect", &[(SectionOrder, 16)]),
        ("section_order_two_measured_blocks", &[(SectionOrder, 22)]),
        ("step_kind_concurrent_scripted_measured", &[(StepKind, 16)]),
        ("step_kind_mutation_under_query", &[(StepKind, 14)]),
        (
            "substitution_placement_branches_header_names_the_marker",
            &[(SubstitutionPlacement, 14)],
        ),
        (
            "substitution_placement_branches_recipe_names_the_loop",
            &[(SubstitutionPlacement, 21)],
        ),
        (
            "substitution_placement_in_a_step_body",
            &[(SubstitutionPlacement, 16)],
        ),
        (
            "substitution_placement_outside_a_loop",
            &[(SubstitutionPlacement, 16)],
        ),
        ("unbound_name_if_commit_never_bound", &[(UnboundName, 14)]),
        ("unbound_name_snapshot_never_bound", &[(UnboundName, 14)]),
        ("unknown_expect_mode_sorted", &[(UnknownExpectMode, 16)]),
        (
            "unknown_header_key_note_for_notes",
            &[(UnknownHeaderKey, 2)],
        ),
        ("unknown_section_misspelled_mutate", &[(UnknownSection, 14)]),
    ];
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/invalid");
    let mut on_disk: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "gqt"))
        .map(|path| path.file_stem().unwrap().to_str().unwrap().to_string())
        .collect();
    on_disk.sort();
    let listed: Vec<&str> = INVALID.iter().map(|(stem, _)| *stem).collect();
    assert_eq!(
        on_disk, listed,
        "the directory and the table name the same cases"
    );
    let mut covered = HashSet::new();
    for (stem, expected) in INVALID {
        let text = std::fs::read_to_string(dir.join(format!("{stem}.gqt"))).unwrap();
        let errors = check_text(stem, &text, true);
        let reported: Vec<(CaseErrorCode, usize)> = errors
            .iter()
            .map(|error| (error.code, error.line.unwrap_or(0)))
            .collect();
        assert_eq!(&reported, expected, "{stem}:\n{}", render(&errors));
        assert!(
            stem.starts_with(&format!("{}_", expected[0].0.name())),
            "{stem}: the file name starts with the code of its first error"
        );
        for error in &errors {
            assert!(
                error.fix.is_some(),
                "{stem}: `{}` names no fix",
                error.message
            );
        }
        covered.extend(expected.iter().map(|(code, _)| *code));
    }
    let uncovered: Vec<&str> = CaseErrorCode::ALL
        .iter()
        .filter(|code| !matches!(code, Other | LineEndings))
        .filter(|code| !covered.contains(code))
        .map(|code| code.name())
        .collect();
    assert!(
        uncovered.is_empty(),
        "codes with no invalid case: {uncovered:?}"
    );

    fn render(errors: &[CaseError]) -> String {
        errors
            .iter()
            .map(|error| format!("  {}\n", error.to_json()))
            .collect()
    }
}

/// `tests/grammar/v<N>.txt` is the format's surface at version N, the text
/// `--grammar` prints. A change to a table or a rule shows here as a diff;
/// an incompatible one is a new version and a new file.
#[test]
fn the_grammar_file_is_the_surface_of_the_current_format_version() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("tests/grammar/v{GQT_FORMAT_VERSION}.txt"));
    let pinned = std::fs::read_to_string(&path).unwrap_or_default();
    let derived = grammar_text();
    assert!(
        pinned == derived,
        "{} differs from the derived grammar; the derived text is:\n{derived}",
        path.display()
    );
}

/// The near-miss tables name what the dispatch accepts: every word in them
/// is parsed under its own rules, never as unknown.
#[test]
fn every_near_miss_word_is_a_dispatched_spelling() {
    for kind in SECTION_KINDS {
        let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}--- {kind}\n");
        let errors = check_text("words", &text, false);
        assert!(
            errors
                .iter()
                .all(|error| !error.message.starts_with("unknown section")),
            "`--- {kind}` is a section kind: {errors:?}"
        );
    }
    for word in EXPECT_MODE_WORDS {
        let text = format!("{HDR}{SCHEMA}{SEED}{QUERY}--- expect {word}\n");
        let errors = check_text("words", &text, false);
        assert!(
            errors
                .iter()
                .all(|error| !error.message.starts_with("unknown expect mode")),
            "`--- expect {word}` is a mode: {errors:?}"
        );
    }
}

/// A host whose reference interpreter answers with fixed rows, or refuses.
struct FixedReferenceHost {
    reference: Result<Vec<Value>, ReferenceRefusal>,
}

impl ExecutionHost for FixedReferenceHost {
    type StepGuard = ();

    fn admit_case(&self, _case: &Case) -> Result<(), String> {
        Ok(())
    }

    fn arm_seams(&self, seams: &[SeamDirective], step: &Step) -> Result<(), String> {
        PlainHost.arm_seams(seams, step)
    }

    fn finish_seams(&self, guard: ()) -> Result<(), String> {
        PlainHost.finish_seams(guard)
    }

    fn compares_reference(&self) -> bool {
        true
    }

    fn reference_rows<'a>(
        &'a self,
        _session: &'a Session,
        _read: &'a omnigraph_compiler::ir::core::CoreRead,
        _target: &'a ReadTarget,
        _params: &'a omnigraph_compiler::ParamMap,
    ) -> futures::future::BoxFuture<'a, Result<Result<Vec<Value>, ReferenceRefusal>, String>> {
        futures::future::ready(Ok(self.reference.clone())).boxed()
    }
}

/// The step's outcome under a host whose reference answers `reference`.
async fn with_reference(
    text: &str,
    reference: Result<Vec<Value>, ReferenceRefusal>,
) -> Result<(), String> {
    let case = parse_case("reference_comparison", text).unwrap();
    let (session, uri, _dir) = open_case_store(&case).await.unwrap();
    let host = FixedReferenceHost { reference };
    execute_steps(
        &case,
        Path::new("unused.gqt"),
        false,
        session,
        &uri,
        None,
        &host,
        &(),
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("{error:?}"))
}

/// Every read step is compared by default: a rows step fails when the
/// reference's rows differ or it refuses, and passes when they agree; an
/// error step that ran fails unless the reference refuses with the same
/// code; a step refused at compile time is not compared; a skipped step is
/// not compared, and a skip on a step the comparison never reaches fails.
#[tokio::test]
async fn every_read_step_is_compared_with_the_reference() {
    let rows_step = format!("{HDR}{SCHEMA}{SEED}{QUERY}{EXPECT}");
    let e2 = || {
        Err(ReferenceRefusal::Runtime {
            code: "E2".into(),
            message: "a divisor is zero".into(),
        })
    };
    let alice = || Ok(vec![serde_json::json!({"p.name": "alice"})]);
    let bob = || Ok(vec![serde_json::json!({"p.name": "bob"})]);
    with_reference(&rows_step, alice()).await.unwrap();
    for (reference, needle) in [
        (bob(), "the engine and the reference disagree"),
        (e2(), "the reference refused: E2: a divisor is zero"),
    ] {
        let error = with_reference(&rows_step, reference).await.unwrap_err();
        assert!(error.contains(needle), "{needle} not in {error}");
    }
    let skipped = format!("{rows_step}--- reference skipped: the host answers bob\n");
    with_reference(&skipped, bob()).await.unwrap();

    let divide = "--- query\nquery q($d: I64) {\n    match { $p: Person }\n    return { 1 / $d as $x }\n}\n--- params\n{\"d\": 0}\n--- expect error: E2\n";
    let error_step = format!("{HDR}{SCHEMA}{SEED}{divide}");
    with_reference(&error_step, e2()).await.unwrap();
    for (reference, needle) in [
        (alice(), "the reference returned rows"),
        (
            Err(ReferenceRefusal::Input("a parameter".into())),
            "the reference refused otherwise",
        ),
    ] {
        let error = with_reference(&error_step, reference).await.unwrap_err();
        assert!(error.contains(needle), "{needle} not in {error}");
    }

    let unparsed = format!(
        "{HDR}{SCHEMA}{SEED}--- query\nquery q() {{ match {{ $p: Person }}\n--- expect error: Q001\n"
    );
    with_reference(&unparsed, alice()).await.unwrap();
    let stale = format!("{unparsed}--- reference skipped: a stale reason\n");
    let error = with_reference(&stale, alice()).await.unwrap_err();
    assert!(error.contains("does not reach"), "{error}");
}

/// `--- apply schema` is a step whose body is the whole desired schema, an
/// `@embed` one included; any other argument or an empty body refuses the
/// case, and the served path refuses the step by name.
#[test]
fn apply_schema_is_a_step_with_a_schema_body() {
    let apply = "--- apply schema\nnode Person {\n    name: String @key\n    age: I32?\n}\n";
    let text = format!("{HDR}{SCHEMA}{SEED}{apply}{QUERY}{EXPECT}");
    let case = parse_case("apply_schema", &text).unwrap();
    assert_eq!(case.steps()[0].kind, StepKind::ApplySchema);
    let [
        Item::Step(Step::ApplySchema(step)),
        Item::Step(Step::Query(_)),
    ] = case.items.as_slice()
    else {
        panic!("expected an apply schema step, then a query");
    };
    assert!(step.source.contains("age: I32?"));
    for (from, to) in [
        ("--- apply schema\n", "--- apply schemas\n"),
        ("--- apply schema\n", "--- apply\n"),
        (
            "--- apply schema\nnode Person {\n    name: String @key\n    age: I32?\n}\n",
            "--- apply schema\n\n",
        ),
    ] {
        assert!(
            parse_case("apply_schema", &text.replace(from, to)).is_err(),
            "{from} -> {to}"
        );
    }
    parse_case(
        "apply_schema",
        &text.replace("age: I32?", "e: Vector(2) @embed(name)"),
    )
    .unwrap();
}

/// `--- expect requests` bounds the step before it: parsed by ordinal, each
/// line `<=` or `=` on `total`, a class or a prefix as `broken` reads them,
/// refused wherever it bounds no single step.
#[test]
fn expect_requests_bounds_the_step_before_it() {
    let bounded = format!("{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{EXPECT_OK}--- expect requests\n");
    let text = format!("{bounded}total <= 7\nmanifest_meta.put = 1\ntable_* <= 0\n{QUERY}{EXPECT}");
    let case = parse_case("requests", &text).unwrap();
    let expect = case.requests.get(&1).expect("the mutate step is bounded");
    let line = |pattern, bound, number| RequestLine {
        pattern,
        bound,
        number,
    };
    assert_eq!(
        expect.lines,
        [
            line(RequestPattern::Total, RequestBound::AtMost, 7),
            line(
                RequestPattern::Class("manifest_meta.put".into()),
                RequestBound::Exactly,
                1
            ),
            line(
                RequestPattern::Prefix("table_".into()),
                RequestBound::AtMost,
                0
            )
        ]
    );
    assert!(!case.requests.contains_key(&2));
    let served = admit_served(&case).unwrap_err();
    assert!(
        served.contains("step 1 (expect requests: request ledger)"),
        "{served}"
    );
    let counts = |pairs: &[(&str, u64)]| -> BTreeMap<String, u64> {
        pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    };
    assert_eq!(
        expect.broken(&counts(&[
            ("total", 8),
            ("manifest_meta.put", 1),
            ("table_meta.put", 2),
            ("table_data.put", 1)
        ])),
        ["total: 8 above 7", "table_*: 3 above 0"]
    );
    assert!(
        expect
            .broken(&counts(&[("total", 5), ("manifest_meta.put", 1)]))
            .is_empty()
    );
    assert_eq!(
        expect.broken(&counts(&[("total", 5)])),
        ["manifest_meta.put: 0, not 1"]
    );
    assert_eq!(
        expect.broken(&counts(&[("total", 7), ("manifest_meta.put", 2)])),
        ["manifest_meta.put: 2, not 1"]
    );
    for (name, line) in [
        ("bare", "total"),
        ("colon", "total: 7"),
        ("doubled", "total == 7"),
        ("at_least", "total >= 7"),
        ("below", "total < 7"),
    ] {
        assert_eq!(
            refusal_at(name, &format!("{bounded}{line}\n")),
            format!(
                "line 22: `--- expect requests` lines are `<class> <= <N>` or `<class> = <N>`, got `{line}`"
            )
        );
    }
    let in_loop = format!("{HDR}{SCHEMA}{SEED}--- loop $i 0 1\n{QUERY}{EXPECT}");
    for (name, text, needle) in [
        (
            "first",
            format!("{HDR}{SCHEMA}{SEED}--- expect requests\ntotal <= 1\n"),
            "bounds the step before it",
        ),
        (
            "twice",
            format!("{bounded}total <= 1\ntotal = 2\n"),
            "`total` appears twice",
        ),
        ("empty", bounded.clone(), "expects nothing"),
        (
            "second",
            format!("{bounded}total <= 1\n--- expect requests\ntotal <= 2\n"),
            "one `--- expect requests` per step",
        ),
        (
            "second_malformed",
            format!("{bounded}total <= 1\n--- expect requests\ntotal\n"),
            "one `--- expect requests` per step",
        ),
        (
            "in_loop",
            format!("{in_loop}--- expect requests\ntotal <= 1\n--- endloop\n"),
            "outside any loop",
        ),
        (
            "after_loop",
            format!("{in_loop}--- endloop\n--- expect requests\ntotal <= 1\n"),
            "outside any loop",
        ),
        (
            "block",
            format!(
                "{HDR}{DST_RUNNER}{SEED}{BLOCK}{BLOCK_EXPECT}--- expect requests\ntotal <= 1\n"
            ),
            "a concurrent block takes no `--- expect requests`",
        ),
    ] {
        let message = refusal(name, &text);
        assert!(message.contains(needle), "{name}: {message}");
    }
}

/// A request ledger of fixed counts, whatever the step did.
struct FixedLedger(BTreeMap<String, u64>);

impl Observer for FixedLedger {
    fn step_requests(&self, _ordinal: u64) -> Option<BTreeMap<String, u64>> {
        Some(self.0.clone())
    }
}

/// The executor holds a step to its section: within it the case passes,
/// outside it the step fails naming each broken line and what it made, and
/// with no ledger the section is refused.
#[tokio::test]
async fn a_step_outside_its_request_expectation_fails() {
    async fn run(case: &Case, observer: &impl Observer) -> Result<(), String> {
        let (session, uri, _dir) = open_case_store(case).await?;
        let path = Path::new("unused.gqt");
        execute_steps(case, path, false, session, &uri, None, &PlainHost, observer)
            .await
            .map(|_| ())
    }
    let ledger = |pairs: &[(&str, u64)]| {
        FixedLedger(pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect())
    };
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{EXPECT_OK}--- expect requests\ntotal <= 7\nmanifest_* <= 1\ntable_data.put = 1\n"
    );
    let case = parse_case("request_expectation", &text).unwrap();
    let within = [
        ("total", 6),
        ("manifest_meta.put", 1),
        ("table_data.put", 1),
    ];
    run(&case, &ledger(&within)).await.unwrap();
    let counts = [
        ("total", 9),
        ("manifest_meta.put", 2),
        ("table_data.put", 1),
    ];
    let above = run(&case, &ledger(&counts)).await.unwrap_err();
    assert!(
        above.contains(
            "requests outside the expectation: total: 9 above 7, manifest_*: 2 above 1; \
             the step made manifest_meta.put 2, table_data.put 1, total 9"
        ),
        "{above}"
    );
    let fewer = run(&case, &ledger(&[("total", 1), ("manifest_meta.put", 1)]))
        .await
        .unwrap_err();
    assert!(
        fewer.contains("requests outside the expectation: table_data.put: 0, not 1;"),
        "{fewer}"
    );
    let unmeasured = run(&case, &()).await.unwrap_err();
    assert!(
        unmeasured.contains("unsupported_environment"),
        "{unmeasured}"
    );
}

/// A case's needs are read from its pins, fixtures, seams and steps, and a
/// route admits the case exactly when it offers every one of them; the
/// refusal names each missing need with its step and what the route offers.
#[test]
fn a_route_admits_the_needs_it_offers() {
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{EXPECT_OK}--- expect requests\ntotal <= 7\n--- restart\n{QUERY}{EXPECT}"
    );
    let case = parse_case("needs", &text).unwrap();
    let needs = case.needs();
    assert_eq!(
        needs
            .iter()
            .map(|need| (need.step, need.capability))
            .collect::<Vec<_>>(),
        [
            (Some(1), Capability::RequestLedger),
            (Some(2), Capability::Reopen)
        ]
    );
    let dst = runner_config::Environment {
        execution: Execution::Dst {
            storage: runner_config::Storage::InMemoryObjectStore,
            seeds: vec![0],
        },
    };
    dst.admit_needs(&needs).unwrap();
    let engine = runner_config::Environment {
        execution: Execution::Engine {
            storage: runner_config::Storage::LocalFilesystem,
        },
    };
    let refused = engine.admit_needs(&needs).unwrap_err();
    assert!(
        refused.contains(
            "has no door for step 1 (expect requests: request ledger); it offers reopen,"
        ),
        "{refused}"
    );
    let served = admit_served(&case).unwrap_err();
    assert!(
        served.contains(
            "omnigraph-server has no door for step 1 (expect requests: request ledger), step 2 (restart: reopen); it offers nothing"
        ),
        "{served}"
    );
    let flags = [Need::flag("--measure", Capability::RequestLedger)];
    assert!(
        engine
            .admit_needs(&flags)
            .unwrap_err()
            .contains("--measure (request ledger)")
    );
    dst.admit_needs(&flags).unwrap();
    for capability in Capability::ALL {
        assert!(!capability.name().is_empty());
    }
}

/// A route's refusal comes before any step, so no `expect` form holds it.
#[test]
fn a_pinned_step_is_refused_by_the_served_and_process_routes() {
    let text = format!(
        "{HDR}{TRAVERSAL_SCHEMA}{TRAVERSAL_SEED}{PIN_QUERY}--- pin\naccess_path $b: id_lookup\n{TRAVERSAL_EXPECT}"
    );
    let case = parse_case("needs", &text).unwrap();
    assert_eq!(
        case.needs()
            .iter()
            .map(|need| (need.step, need.capability))
            .collect::<Vec<_>>(),
        [(Some(1), Capability::EngineKnobs)]
    );
    let served = admit_served(&case).unwrap_err();
    assert!(served.contains("(pin: engine knobs)"), "{served}");
    let process = admit_process_workload(&case, 1).unwrap_err();
    assert!(process.contains("`--- pin` sections"), "{process}");
}

/// A plan section needs the plan capability on every step that takes one, a
/// mutation and a `branch merge` as a query and a load, so a route that
/// offers no plan refuses the case.
#[test]
fn a_plan_claim_on_a_write_needs_the_plan_capability_issue_1726() {
    const PLAN: &str = "--- expect plan\nload write: overwrite fragments\n";
    let text = format!(
        "{HDR}{SCHEMA}{SEED}{MUTATE}{PARAMS}{EXPECT_OK}{PLAN}{CREATE}--- mutate\nbranch merge b0\n{EXPECT_OK}{PLAN}"
    );
    let case = parse_case("needs", &text).unwrap();
    assert_eq!(
        case.needs()
            .iter()
            .map(|need| (need.step, need.capability))
            .collect::<Vec<_>>(),
        [(Some(1), Capability::Plan), (Some(3), Capability::Plan)]
    );
    let served = admit_served(&case).unwrap_err();
    assert!(
        served.contains(
            "omnigraph-server has no door for step 1 (expect plan on a mutation: plan), step 3 (expect plan on a branch merge: plan); it offers nothing"
        ),
        "{served}"
    );
    let process = admit_process_workload(&case, 0).unwrap_err();
    assert!(
        process
            .contains("step 1 (expect plan on a mutation), step 3 (expect plan on a branch merge)"),
        "{process}"
    );
}
