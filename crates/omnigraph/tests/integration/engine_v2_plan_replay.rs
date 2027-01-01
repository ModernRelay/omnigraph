//! The replay of a bound plan is the run it came from. Rust and not `.gqt`:
//! the claims are about the replay door, which no case reaches, and about the
//! report's `drained` mark, which no query result shows. One plan per
//! switch-bearing node kind, one overfetch ladder, the skip shapes, a bound
//! `now()`, the pins, and the row-count rule.

use omnigraph::db::{Omnigraph, ReadTarget};
use omnigraph::error::{ManifestErrorKind, OmniError};
use omnigraph::loader::LoadMode;
use omnigraph_compiler::ir::ParamMap;
use omnigraph_compiler::query::ast::Literal;
use omnigraph_planner::PhysicalNode;
use serde_json::Value;

use crate::helpers::*;

const WILDCARD_LIKES_QUERY: &str = r#"query selected() {
    match { $p: Person $d: Doc $p $e:* $d }
    return { $p.name as person, $d.title as title, $e.@type as edge_type }
    order { $p.name, $d.title, $e.@type }
}"#;

/// A present but shortened saved key list must refuse before it changes the page.
#[tokio::test]
async fn incomplete_rank_fuse_row_tiebreak_refuses_replay_issue_659() {
    let dir = tempfile::tempdir().unwrap();
    let db = session(
        Omnigraph::init(
            dir.path().to_str().unwrap(),
            "node Person { name: String @key text: String @index }\nedge Knows: Person -> Person\nedge Likes: Person -> Person\n",
        )
        .await
        .unwrap(),
    );
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"hub","text":"needle"}}
{"type":"Person","data":{"name":"left","text":"hay"}}
{"type":"Person","data":{"name":"right","text":"hay"}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    let destinations = query_main(
        &db,
        r#"query destinations() {
            match { $p: Person $p.name != "hub" }
            return { $p.name as name, $p.@id as id }
        }"#,
        "destinations",
        &ParamMap::new(),
    )
    .await
    .unwrap();
    let mut destinations = rows_of(&destinations);
    destinations.sort_by_key(|row| row["id"].as_str().unwrap().to_string());
    assert_eq!(destinations.len(), 2);
    let smaller = destinations[0]["name"].as_str().unwrap();
    let larger = destinations[1]["name"].as_str().unwrap();
    let edges = [
        serde_json::json!({"edge":"Likes","id":"shared","from":"hub","to":smaller}),
        serde_json::json!({"edge":"Knows","id":"shared","from":"hub","to":larger}),
    ]
    .iter()
    .map(Value::to_string)
    .collect::<Vec<_>>()
    .join("\n");
    db.load_jsonl(&edges, LoadMode::Append).await.unwrap();
    db.ensure_indices_as(None).await.unwrap();
    let query = r#"query selected_page() {
        match { $p: Person $p $e:(knows | likes) $q }
        return { $e.@type as edge_type, $e.@id as edge_id, $q.name as target }
        order { rrf(bm25($p.text, "needle"), bm25($p.text, "needle")) }
        limit 1
    }"#;
    let first = db
        .query_inspected("main", query, "selected_page", &ParamMap::new())
        .await
        .unwrap();
    let expected =
        vec![serde_json::json!({"edge_type":"Knows","edge_id":"shared","target":larger})];
    assert_eq!(rows_of(&first.result), expected);
    let encoded: Value =
        serde_json::from_slice(&first.replay_envelope(query, "selected_page")).unwrap();
    let restored = serde_json::to_vec(&encoded).unwrap();
    let replay = db.replay_bound_plan("main", &restored).await.unwrap();
    assert_eq!(rows_of(&replay.result), expected);
    let type_key = serde_json::json!({"binding":"e","property":"@type"});
    let edge_key = serde_json::json!({"binding":"e","property":"@id"});
    let node_key = serde_json::json!({"binding":"q","property":"@id"});
    let expected_keys = vec![type_key.clone(), edge_key.clone(), node_key.clone()];
    for (mutation, altered_keys) in [
        ("missing type", vec![edge_key.clone(), node_key.clone()]),
        ("missing edge ID", vec![type_key.clone(), node_key.clone()]),
        ("missing node ID", vec![type_key.clone(), edge_key.clone()]),
        (
            "reordered type and ID",
            vec![edge_key.clone(), type_key.clone(), node_key.clone()],
        ),
        (
            "duplicate ID",
            vec![type_key, edge_key.clone(), edge_key, node_key],
        ),
    ] {
        let mut altered = encoded.clone();
        let keys = altered["plan"]["body"]["plan"]["slots"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|node| node["node"] == "RankFuseWithTiebreak")
            .expect("the saved plan carries a RankFuse")["row_tiebreak"]
            .as_array_mut()
            .expect("the saved RankFuse carries a row_tiebreak list");
        assert_eq!(*keys, expected_keys);
        *keys = altered_keys;
        let altered = serde_json::to_vec(&altered).unwrap();
        let error = match db.replay_bound_plan("main", &altered).await {
            Err(error) => error,
            Ok(replay) => panic!(
                "{mutation}: incomplete RankFuse row_tiebreak must refuse; replay returned {:?}",
                rows_of(&replay.result)
            ),
        };
        assert!(
            error
                .to_string()
                .contains("incomplete or noncanonical row_tiebreak"),
            "{mutation}: {error}"
        );
    }
}

#[tokio::test]
async fn wildcard_replay_keeps_captured_members_and_pins_every_member_issue_659() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let first = db
        .query_inspected("main", WILDCARD_LIKES_QUERY, "selected", &ParamMap::new())
        .await
        .unwrap();
    assert_eq!(first.result.num_rows(), 3);
    assert!(first.plan.plan.assumptions().has_wildcard_traversal);
    db.apply_schema(&format!("{PEOPLE_SCHEMA}\nedge Bookmarks: Person -> Doc\n"))
        .await
        .unwrap();
    db.load_jsonl(
        r#"{"edge":"Bookmarks","from":"cyd","to":"d1"}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let captured = first.replay_envelope(WILDCARD_LIKES_QUERY, "selected");
    let error = db
        .replay_bound_plan("main", &captured)
        .await
        .err()
        .expect("a plan accepted under the old schema is not replayed under the new one");
    assert!(
        matches!(&error, OmniError::Manifest(manifest) if manifest.kind == omnigraph::error::ManifestErrorKind::Conflict)
            && error.to_string().contains("accepted under schema"),
        "{error}"
    );
    let fresh = db
        .query_inspected("main", WILDCARD_LIKES_QUERY, "selected", &ParamMap::new())
        .await
        .unwrap();
    assert_eq!(fresh.result.num_rows(), 4);
    assert_eq!(
        rows_of(&fresh.result)
            .iter()
            .filter(|row| row["edge_type"] == "Bookmarks")
            .count(),
        1
    );
    let versions = fresh
        .plan
        .plan
        .live()
        .find_map(|(_, node)| match node {
            PhysicalNode::Expand {
                edges, versions, ..
            } if edges.is_wildcard() => Some(versions.clone()),
            _ => None,
        })
        .expect("captured wildcard expansion");
    for name in ["Likes", "Bookmarks"] {
        assert!(versions.get(name).copied().flatten().is_some());
        assert!(
            fresh
                .plan
                .plan
                .assumptions()
                .datasets
                .get(&format!("edge:{name}"))
                .is_some_and(Option::is_some)
        );
    }
    db.load_jsonl(
        r#"{"edge":"Bookmarks","from":"bob","to":"d1"}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let error = db
        .replay_bound_plan(
            "main",
            &fresh.replay_envelope(WILDCARD_LIKES_QUERY, "selected"),
        )
        .await
        .err()
        .expect("every member is pinned");
    assert!(
        error
            .to_string()
            .contains("`edge:Bookmarks` was planned at dataset"),
        "{error}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn in_flight_wildcard_keeps_its_captured_schema_while_an_owner_adds_an_edge_type_issue_659() {
    use omnigraph::instrumentation::{QueryMemoryProbes, with_query_memory_probes};
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let owner = session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    let worker = db.clone();
    let probes = QueryMemoryProbes::default();
    let pause = probes.pause_blocking_work();
    let query = tokio::spawn(async move {
        with_query_memory_probes(
            probes,
            worker.query_inspected("main", WILDCARD_LIKES_QUERY, "selected", &ParamMap::new()),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !pause.entered() {
            assert!(
                !query.is_finished(),
                "query must reach the charged bound-edge checkpoint"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("paused wildcard");
    assert!(pause.is_paused());
    owner
        .apply_schema(&format!("{PEOPLE_SCHEMA}\nedge Bookmarks: Person -> Doc\n"))
        .await
        .unwrap();
    owner
        .load_jsonl(
            r#"{"edge":"Bookmarks","from":"cyd","to":"d1"}"#,
            LoadMode::Append,
        )
        .await
        .unwrap();
    assert!(
        pause.is_paused(),
        "schema and edge publication must finish while the old read is paused"
    );
    assert!(!query.is_finished());
    pause.release();
    let captured = query.await.unwrap().unwrap();
    assert_eq!(captured.result.num_rows(), 3);
    assert!(
        captured
            .plan
            .plan
            .live()
            .filter_map(|(_, node)| match node {
                PhysicalNode::Expand { edges, .. } => Some(edges),
                _ => None,
            })
            .all(|edges| edges
                .members()
                .iter()
                .all(|member| member.edge_type == "Likes"))
    );
    let fresh = db
        .query_inspected("main", WILDCARD_LIKES_QUERY, "selected", &ParamMap::new())
        .await
        .unwrap();
    assert_eq!(fresh.result.num_rows(), 4);
    assert!(
        rows_of(&fresh.result)
            .iter()
            .any(|row| row["edge_type"] == "Bookmarks")
    );
}

#[tokio::test]
async fn selected_cold_indexed_route_uses_persisted_members_without_building_csr_issue_659() {
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    use omnigraph_compiler::settings::Traversal;
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    db.apply_schema(&format!("{PEOPLE_SCHEMA}\nedge Bookmarks: Person -> Doc\n"))
        .await
        .unwrap();
    db.load_jsonl(
        r#"{"edge":"Bookmarks","from":"cyd","to":"d1"}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    drop(db);
    let db = with_traversal(
        &session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap()),
        Traversal::Indexed,
    );
    let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    for member in ["Likes", "Bookmarks"] {
        let dataset = snapshot
            .open_dataset(&format!("edge:{member}"))
            .await
            .unwrap();
        assert!(dataset.has_btree_index("__src").await.unwrap());
        assert!(dataset.has_btree_index("__dst").await.unwrap());
    }
    let probes = QueryIoProbes::default();
    let indexed = probes.expand_indexed_runs.clone();
    let csr = probes.expand_csr_runs.clone();
    let switches = probes.traversal_mid_switches.clone();
    let builds = probes.graph_build_count.clone();
    let query = r#"query selected() { match { $p: Person $p (bookmarks | likes) $d } return { $p.name, $d.title } }"#;
    let run = with_query_io_probes(
        probes,
        db.query_inspected("main", query, "selected", &ParamMap::new()),
    )
    .await
    .unwrap();
    assert_eq!(run.result.num_rows(), 4);
    assert!(indexed.load(Ordering::Relaxed) > 0);
    assert_eq!(csr.load(Ordering::Relaxed), 0);
    assert_eq!(switches.load(Ordering::Relaxed), 0);
    assert_eq!(builds.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn limit_stops_selected_traversal_before_admitting_later_source_windows_issue_659() {
    use omnigraph::instrumentation::{QueryMemoryProbes, with_query_memory_probes};
    let dir = tempfile::tempdir().unwrap();
    let db = session(
        Omnigraph::init(
            dir.path().to_str().unwrap(),
            "node Person { name: String @key } edge Knows: Person -> Person",
        )
        .await
        .unwrap(),
    );
    let sources = 9_200;
    let mut rows = Vec::new();
    for index in 0..sources {
        rows.push(
            serde_json::json!({"type":"Person","data":{"name":format!("p{index:05}")}}).to_string(),
        );
    }
    for index in 0..sources {
        rows.push(serde_json::json!({"edge":"Knows","from":format!("p{index:05}"),"to":format!("p{index:05}")}).to_string());
    }
    db.load_jsonl(&rows.join("\n"), LoadMode::Overwrite)
        .await
        .unwrap();
    let cap = 8_192 + sources + 8_192;
    let query = format!(
        "set traversal_work_limit = {cap}; query selected() {{ match {{ $p: Person $p (knows | knows) $q }} return {{ $q.@id }} limit 1 }}"
    );
    let probes = QueryMemoryProbes::default();
    let limited = with_query_memory_probes(
        probes.clone(),
        db.query_inspected("main", &query, "selected", &ParamMap::new()),
    )
    .await
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while probes.active_blocking_work() != 0 || probes.reserved_bytes() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("limited traversal stops every worker and releases the pool");
    let metrics = probes.execution_metrics();
    let expand_metrics: Vec<_> = metrics
        .iter()
        .filter(|metric| metric.operator == "ExpandExec")
        .collect();
    assert_eq!(expand_metrics.len(), 1, "{metrics:#?}");
    assert_eq!(
        expand_metrics[0].values.get("input_rows"),
        Some(&8192),
        "only the first source window was admitted: {metrics:#?}"
    );
    assert_eq!(limited.result.num_rows(), 1);
    let report = report_rows(&limited.report);
    let expand = report
        .iter()
        .find(|row| row["operator"] == "ExpandExec")
        .expect("selected Expand report");
    assert_eq!(expand["attempts"][0]["drained"], false, "{report:#?}");
    let full = query.replace(" limit 1", "");
    let error = query_main(&db, &full, "selected", &ParamMap::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, OmniError::ResourceLimitExceeded { resource, limit, .. } if resource == "traversal_work_limit" && limit == cap as u64)
    );
}

#[tokio::test]
async fn historical_replay_checks_marker_and_live_wildcards_issue_659() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let snapshot = snapshot_id(&db, "main").await.unwrap();
    let wildcard = db
        .query_inspected("main", WILDCARD_LIKES_QUERY, "selected", &ParamMap::new())
        .await
        .unwrap();
    let wildcard_envelope = |plan| {
        omnigraph_planner::ReplayEnvelope::new(
            WILDCARD_LIKES_QUERY,
            "selected",
            plan,
            &wildcard.evidence,
            wildcard.catalog.clone(),
        )
        .to_bytes()
    };
    let mut live_only = wildcard.plan.clone();
    let mut assumptions = live_only.plan.assumptions().clone();
    assumptions.has_wildcard_traversal = false;
    live_only.plan.set_assumptions(assumptions);
    let count = db
        .query_inspected("main", PEOPLE_QUERIES, "count_people", &ParamMap::new())
        .await
        .unwrap();
    let mut marker_only = count.plan.clone();
    let mut assumptions = marker_only.plan.assumptions().clone();
    assumptions.has_wildcard_traversal = true;
    assumptions.traversal_work_limit = wildcard.plan.plan.assumptions().traversal_work_limit;
    marker_only.plan.set_assumptions(assumptions);
    let marker_only = omnigraph_planner::ReplayEnvelope::new(
        PEOPLE_QUERIES,
        "count_people",
        marker_only,
        &count.evidence,
        count.catalog.clone(),
    )
    .to_bytes();
    for envelope in [
        wildcard_envelope(wildcard.plan.clone()),
        wildcard_envelope(live_only),
        marker_only,
    ] {
        let error = db
            .replay_bound_plan(ReadTarget::Snapshot(snapshot.clone()), &envelope)
            .await
            .err()
            .expect("historical wildcard replay");
        let text = error.to_string();
        assert!(
            text.contains("wildcard") && text.contains("historical"),
            "{text}"
        );
    }
}

const PEOPLE_SCHEMA: &str = r#"
node Person {
    name: String @key
    age: I64
}
node Doc {
    title: String @key
}
edge Likes: Person -> Doc
"#;

const PEOPLE_SEED: &[&str] = &[
    r#"{"type":"Person","data":{"name":"ann","age":30}}"#,
    r#"{"type":"Person","data":{"name":"bob","age":40}}"#,
    r#"{"type":"Person","data":{"name":"cyd","age":50}}"#,
    r#"{"type":"Doc","data":{"title":"d0"}}"#,
    r#"{"type":"Doc","data":{"title":"d1"}}"#,
    r#"{"edge":"Likes","from":"ann","to":"d0"}"#,
    r#"{"edge":"Likes","from":"ann","to":"d1"}"#,
    r#"{"edge":"Likes","from":"bob","to":"d0"}"#,
];

const PEOPLE_QUERIES: &str = r#"
query liked() {
    match { $p: Person $p likes $d }
    return { $p.name, $d.title }
    order { $p.name, $d.title }
}
query first_liked() {
    match { $p: Person $p likes $d }
    return { $p.name, $d.title }
    limit 1
}
query likes_nothing() {
    match { $p: Person not { $p likes $d } }
    return { $p.name }
}
query none_ordered() {
    match { $p: Person }
    return { $p.name }
    order { $p.age desc }
    limit 0
}
query count_people() {
    match { $p: Person }
    return { count($p) as n }
}
query count_by_age() {
    match { $p: Person }
    return { count($p) as n, $p.age }
    order { $p.age }
}
query sum_ages() {
    match { $p: Person }
    return { sum($p.age) as total }
}
query mean_age() {
    match { $p: Person }
    return { avg($p.age) as total }
}
"#;

const DOC_SCHEMA: &str = r#"
node Doc {
    slug: String @key
    text: String @index
    embedding: Vector(4) @index
}
edge Knows: Doc -> Doc
"#;

const DOC_QUERIES: &str = r#"
query nearest_with_edge($q: Vector(4)) {
    match {
        $d: Doc
        $d knows $t
    }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 3
}
query fused($t: String, $q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug }
    order { rrf(nearest($d.embedding, $q), bm25($d.text, $t)) }
    limit 3
}
query fused_vectors($q: Vector(4), $r: Vector(4)) {
    match { $d: Doc }
    return { $d.slug }
    order { rrf(nearest($d.embedding, $q), nearest($d.embedding, $r)) }
    limit 3
}
"#;

const CITATION_SCHEMA: &str = r#"
node Matter {
    mid: String @key
    number: String?
}
node Passage {
    pid: String @key
    text: String?
}
"#;

const CITATION_SEED: &[&str] = &[
    r#"{"type":"Matter","data":{"mid":"m1","number":"1001"}}"#,
    r#"{"type":"Matter","data":{"mid":"m2","number":"2002"}}"#,
    r#"{"type":"Matter","data":{"mid":"m3"}}"#,
    r#"{"type":"Passage","data":{"pid":"p0","text":"cites 1001 here"}}"#,
    r#"{"type":"Passage","data":{"pid":"p1","text":"about 2002"}}"#,
    r#"{"type":"Passage","data":{"pid":"m1","text":"1001 again"}}"#,
    r#"{"type":"Passage","data":{"pid":"p3","text":"nothing"}}"#,
    r#"{"type":"Passage","data":{"pid":"p4"}}"#,
];

const CITATION_QUERIES: &str = r#"
query cited() {
    match {
        $m: Matter
        $p: Passage
        $p.text contains $m.number
        $m.mid != $p.pid
    }
    return { $m.mid, $p.pid }
    order { $m.mid, $p.pid }
}
"#;

async fn citations(dir: &tempfile::TempDir) -> Session {
    let db = session(
        Omnigraph::init(dir.path().to_str().unwrap(), CITATION_SCHEMA)
            .await
            .unwrap(),
    );
    db.load_jsonl(&CITATION_SEED.join("\n"), LoadMode::Overwrite)
        .await
        .unwrap();
    with_setting(&db, "engine", "v2")
}

async fn people(dir: &tempfile::TempDir) -> Session {
    let db = session(
        Omnigraph::init(dir.path().to_str().unwrap(), PEOPLE_SCHEMA)
            .await
            .unwrap(),
    );
    db.load_jsonl(&PEOPLE_SEED.join("\n"), LoadMode::Overwrite)
        .await
        .unwrap();
    with_setting(&db, "engine", "v2")
}

async fn docs(dir: &tempfile::TempDir) -> Session {
    let db = session(
        Omnigraph::init(dir.path().to_str().unwrap(), DOC_SCHEMA)
            .await
            .unwrap(),
    );
    let mut seed: Vec<String> = (0..10)
        .map(|n| {
            format!(
                r#"{{"type":"Doc","data":{{"slug":"d{n:02}","text":"needle {n}","embedding":[{n}.0,0.0,0.0,0.0]}}}}"#
            )
        })
        .collect();
    for (from, to) in [("d00", "d01"), ("d04", "d05"), ("d08", "d09")] {
        seed.push(format!(r#"{{"edge":"Knows","from":"{from}","to":"{to}"}}"#));
    }
    db.load_jsonl(&seed.join("\n"), LoadMode::Overwrite)
        .await
        .unwrap();
    with_setting(&db, "engine", "v2")
}

fn rows_of(result: &omnigraph_compiler::result::QueryResult) -> Vec<Value> {
    match result.to_rust_json().unwrap() {
        Value::Array(rows) => rows,
        other => panic!("rows: {other}"),
    }
}

/// The rows as the JSON text a caller receives, which spells the sign of a zero.
fn rows_text(result: &omnigraph_compiler::result::QueryResult) -> String {
    String::from_utf8(result.to_json_bytes().unwrap()).unwrap()
}

fn report_rows(report: &impl serde::Serialize) -> Vec<Value> {
    serde_json::to_value(report).unwrap()["rows"]
        .as_array()
        .unwrap()
        .clone()
}

/// The adaptive search decisions a run recorded: each gate's verdict with
/// the counts it read, and each nearest scan's probe attempts per rung.
fn search_decisions(report: &impl serde::Serialize) -> Vec<Value> {
    serde_json::to_value(report).unwrap()["search"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

/// The ids of the nodes whose every attempt both runs drained: an operator a
/// consumer stopped early may have asked its rule fewer times.
fn drained_by_both(first: &[Value], replay: &[Value]) -> Vec<Value> {
    let drained = |row: &Value| {
        row["attempts"]
            .as_array()
            .is_some_and(|attempts| attempts.iter().all(|attempt| attempt["drained"] == true))
    };
    first
        .iter()
        .zip(replay)
        .filter(|(a, b)| drained(a) && drained(b))
        .map(|(a, _)| a["id"].clone())
        .collect()
}

/// The run-time choices of the nodes `ids` that a replay repeats: the bytes
/// of a refused build follow what else the query held, and with `traversals`
/// above one a traversal's readiness follows the one that builds the CSR.
fn choices_of(report: &impl serde::Serialize, ids: &[Value], traversals: usize) -> Vec<Value> {
    let of_a_traversal = |choice: &Value| {
        choice["switch"]
            .as_str()
            .is_some_and(|place| place.starts_with("expand_"))
    };
    serde_json::to_value(report).unwrap()["switches"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|choice| ids.contains(&choice["id"]))
        .filter(|choice| traversals <= 1 || !of_a_traversal(choice))
        .cloned()
        .map(|mut choice| {
            if let Some(record) = choice.as_object_mut() {
                record.remove("refused_bytes");
            }
            choice
        })
        .collect()
}

/// The rule a replay's trace is held to: `id`, `operator`, `status`, `rung`
/// and `ran` repeat always; `actual_rows` repeats where both attempts were
/// drained; `drained` itself is a scheduling fact and is not compared.
fn assert_same_trace(first: &[Value], replay: &[Value]) {
    assert_eq!(first.len(), replay.len(), "one row per node on both runs");
    for (a, b) in first.iter().zip(replay) {
        for key in ["id", "operator", "status"] {
            assert_eq!(a[key], b[key], "row {}: {key}", a["id"]);
        }
        let (x, y) = (
            a["attempts"].as_array().unwrap(),
            b["attempts"].as_array().unwrap(),
        );
        assert_eq!(x.len(), y.len(), "row {}: attempts", a["id"]);
        for (p, q) in x.iter().zip(y) {
            for key in ["rung", "ran"] {
                assert_eq!(p[key], q[key], "row {}: {key}", a["id"]);
            }
            if p["drained"] == true && q["drained"] == true {
                assert_eq!(p["actual_rows"], q["actual_rows"], "row {}", a["id"]);
            }
        }
    }
}

fn sides(rows: &[Value]) -> Vec<String> {
    rows.iter()
        .filter_map(|row| {
            row["attempts"].as_array()?.last()?["ran"]
                .as_str()
                .map(str::to_string)
        })
        .collect()
}

/// The first run and its replays: the result rows and the bound plan of the
/// inspected run, its report rows and the search decisions it recorded.
struct Replayed {
    result: Vec<Value>,
    plan: omnigraph_planner::BoundPlan,
    rows: Vec<Value>,
    search: Vec<Value>,
    /// The run's replay envelope.
    envelope: Vec<u8>,
}

/// One inspected run and two replays of its plan through the door (the plan
/// read back through its mirrors); each returns the run's rows, trace and
/// search decisions (a gate re-establishes its verdict from the pins, and
/// the ladder takes the same probe rungs), the second one proving the
/// door's caches carry no state into a row.
async fn replayed(db: &Session, source: &str, name: &str, params: &ParamMap) -> Replayed {
    let run = db
        .query_inspected(ReadTarget::branch("main"), source, name, params)
        .await
        .unwrap();
    let envelope = run.replay_envelope(source, name);
    let read_back = omnigraph_planner::decode_replay(&envelope, Default::default()).unwrap();
    assert_eq!(read_back.plan, run.plan, "the bound plan reads back equal");
    let result = rows_of(&run.result);
    let rows = report_rows(&run.report);
    let search = search_decisions(&run.report);
    for _ in 0..2 {
        let replay = db
            .replay_bound_plan(ReadTarget::branch("main"), &envelope)
            .await
            .unwrap();
        assert_eq!(rows_of(&replay.result), result);
        // Value equality reads `-0.0` and `0.0` as equal; the text does not.
        assert_eq!(rows_text(&replay.result), rows_text(&run.result));
        assert_eq!(
            replay.result.ranking(),
            run.result.ranking(),
            "the replayed plan reports the run's ranking"
        );
        let replayed = report_rows(&replay.report);
        assert_same_trace(&rows, &replayed);
        assert_eq!(search_decisions(&replay.report), search);
        let settled = drained_by_both(&rows, &replayed);
        let traversals = rows
            .iter()
            .filter(|row| row["operator"] == "ExpandExec")
            .count();
        assert_eq!(
            choices_of(&replay.report, &settled, traversals),
            choices_of(&run.report, &settled, traversals),
            "a replay repeats the run-time choices of the nodes both runs drained"
        );
    }
    Replayed {
        result,
        plan: run.plan,
        rows,
        search,
        envelope,
    }
}

/// `envelope` with its plan replaced by `plan` (a serialized `BoundPlan`),
/// as a saved plan edited after its run arrives at the replay door: the
/// run's query, scope and schema with an edited plan.
fn with_plan(envelope: &[u8], plan: Value) -> Vec<u8> {
    let mut edited: Value = serde_json::from_slice(envelope).unwrap();
    edited["plan"] = plan;
    serde_json::to_vec(&edited).unwrap()
}

#[tokio::test]
async fn a_hash_join_traversal_replays_with_its_switches() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let Replayed { result, rows, .. } =
        replayed(&db, PEOPLE_QUERIES, "liked", &ParamMap::new()).await;
    assert_eq!(result.len(), 3);
    let sides = sides(&rows);
    assert!(sides.iter().any(|side| side == "hash_join"), "{sides:?}");
    assert!(
        sides
            .iter()
            .any(|side| side == "indexed_scan" || side == "csr"),
        "{sides:?}"
    );
    assert!(
        rows.iter().all(|row| row["attempts"][0]["drained"] == true),
        "a fully consumed run drains every operator: {rows:#?}"
    );
}

/// A two-hop plan must carry the pinned facts used to choose its traversal.
#[tokio::test]
async fn two_hop_plan_refuses_missing_or_assumed_coverage_before_execution() {
    let dir = tempfile::tempdir().unwrap();
    let db = docs(&dir).await;
    let query = r#"query two_hops() {
        match { $a: Doc { slug: "d00" } $a knows{1,2} $b }
        return { $b.slug }
    }"#;
    let run = db
        .query_inspected("main", query, "two_hops", &ParamMap::new())
        .await
        .unwrap();
    assert!(
        sides(&report_rows(&run.report))
            .iter()
            .any(|side| side == "csr")
    );
    let result = rows_of(&run.result);
    assert_eq!(result, vec![serde_json::json!({"b.slug":"d01"})]);
    let envelope = run.replay_envelope(query, "two_hops");
    let replay = db.replay_bound_plan("main", &envelope).await.unwrap();
    assert_eq!(rows_of(&replay.result), result);
    let plan = run.plan;
    for legacy in [None, Some("legacy_assumed")] {
        let mut encoded = serde_json::to_value(&plan).unwrap();
        let mut changed = 0;
        edit_objects(&mut encoded, &mut |object| {
            if object.contains_key("coverage_provenance") {
                changed += 1;
                object.insert("coverage".into(), serde_json::json!("Indexed"));
                if let Some(legacy) = legacy {
                    object.insert("coverage_provenance".into(), serde_json::json!(legacy));
                } else {
                    object.remove("coverage_provenance");
                }
            }
        });
        assert_eq!(changed, 1);
        let error = db
            .replay_bound_plan("main", &with_plan(&envelope, encoded))
            .await
            .err()
            .expect("retired coverage must not run");
        let message = error.to_string();
        assert!(
            message.contains(legacy.unwrap_or("coverage_provenance")),
            "{message}"
        );
    }
}

/// The plan carries the `ContainsJoin`, its residual and the right scan's
/// marker; the replay builds the same join over the same filled slot and
/// answers the same rows (`m1`'s pair with the passage named `m1` drops).
#[tokio::test]
async fn a_contains_join_with_a_residual_replays_through_its_marked_scan() {
    let dir = tempfile::tempdir().unwrap();
    let db = citations(&dir).await;
    let Replayed {
        result, plan, rows, ..
    } = replayed(&db, CITATION_QUERIES, "cited", &ParamMap::new()).await;
    assert_eq!(
        result,
        [
            serde_json::json!({"m.mid": "m1", "p.pid": "p0"}),
            serde_json::json!({"m.mid": "m2", "p.pid": "p1"}),
        ]
    );
    let (right, residual) = plan
        .plan
        .live()
        .find_map(|(_, node)| match node {
            PhysicalNode::ContainsJoin {
                right, residual, ..
            } => Some((*right, residual.len())),
            _ => None,
        })
        .expect("a ContainsJoin");
    assert_eq!(residual, 1, "`$m.mid != $p.pid` is the residual");
    let Some(PhysicalNode::Scan { spec, .. }) = plan.plan.node(right) else {
        panic!("the right side is a scan");
    };
    assert_eq!(
        spec.runtime_filter
            .as_ref()
            .map(|filter| filter.column.as_str()),
        Some("text")
    );
    assert!(
        rows.iter()
            .any(|row| row["operator"] == "ContainsJoinExec" && row["status"] == "executed"),
        "{rows:#?}"
    );
}

/// Every JSON object under `value`, each handed to `edit`.
fn edit_objects(value: &mut Value, edit: &mut impl FnMut(&mut serde_json::Map<String, Value>)) {
    match value {
        Value::Object(object) => {
            edit(object);
            for child in object.values_mut() {
                edit_objects(child, edit);
            }
        }
        Value::Array(items) => {
            for item in items {
                edit_objects(item, edit);
            }
        }
        _ => {}
    }
}

/// The refusal of the `cited` plan's replay once `edit` has rewritten its
/// serialized form.
async fn edited_replay_refusal(
    edit: &mut impl FnMut(&mut serde_json::Map<String, Value>),
) -> OmniError {
    let dir = tempfile::tempdir().unwrap();
    let db = citations(&dir).await;
    let run = db
        .query_inspected(
            ReadTarget::branch("main"),
            CITATION_QUERIES,
            "cited",
            &ParamMap::new(),
        )
        .await
        .unwrap();
    let mut serialized: Value =
        serde_json::from_slice(&run.replay_envelope(CITATION_QUERIES, "cited")).unwrap();
    edit_objects(&mut serialized["plan"], edit);
    match db
        .replay_bound_plan(
            ReadTarget::branch("main"),
            &serde_json::to_vec(&serialized).unwrap(),
        )
        .await
    {
        Ok(replay) => panic!("the edited plan replays: {:?}", rows_of(&replay.result)),
        Err(error) => error,
    }
}

/// A replayed plan whose scan marker sieves `pid`, or by `m.mid`, while its join
/// pairs `text` by `m.number` refuses at lowering, instead of dropping pairs.
#[tokio::test]
async fn a_marker_that_disagrees_with_its_contains_join_refuses_the_replay() {
    for (key, value) in [
        ("column", Value::from("pid")),
        ("needle", serde_json::json!(["m", "mid"])),
    ] {
        let error = edited_replay_refusal(&mut |object| {
            if let Some(Value::Object(filter)) = object.get_mut("runtime_filter") {
                filter.insert(key.to_string(), value.clone());
            }
        })
        .await;
        assert!(
            error
                .to_string()
                .contains("pairs `text` by `m.number`, but its right scan"),
            "{key}: {error}"
        );
    }
}

/// A replayed plan whose `ContainsJoin` became a `CrossJoin` testing the same
/// conjuncts passes acceptance but leaves a marked scan no join fills: the
/// lowering refuses it instead of running it. The same rewrite dropping the
/// conjunct is refused by acceptance, which finds the predicate gone.
#[tokio::test]
async fn a_marker_with_no_contains_join_refuses_the_replay() {
    for keep_conjunct in [true, false] {
        let error = edited_replay_refusal(&mut |object| {
            if object.get("node") != Some(&Value::from("ContainsJoin")) {
                return;
            }
            let mut filters = Vec::new();
            if keep_conjunct {
                filters.push(object["conjunct"].clone());
            }
            filters.extend(object["residual"].as_array().cloned().unwrap_or_default());
            object.retain(|key, _| matches!(key.as_str(), "node" | "left" | "right"));
            object.insert("node".to_string(), Value::from("FilteredCrossJoin"));
            object.insert("filters".to_string(), Value::from(filters));
        })
        .await;
        let expected = if keep_conjunct {
            "carries a runtime filter no contains join fills"
        } else {
            "predicate retention: the plan tests no conjunct for"
        };
        assert!(error.to_string().contains(expected), "{error}");
    }
}

/// A matcher may skip the contains conjunct only when its stored expression
/// agrees with the join's pairing columns and their compiler-owned types.
#[tokio::test]
async fn saved_contains_conjunct_refuses_pairing_and_leaf_type_drift() {
    use omnigraph_compiler::ir::IRExpr;
    use omnigraph_compiler::query::ast::CompOp;
    use omnigraph_compiler::{ExprType, PropType, ScalarType};

    let dir = tempfile::tempdir().unwrap();
    let db = citations(&dir).await;
    let first = db
        .query_inspected("main", CITATION_QUERIES, "cited", &ParamMap::new())
        .await
        .unwrap();
    let property = |variable: &str, name: &str, scalar, list, nullable| IRExpr::PropAccess {
        variable: variable.into(),
        property: name.into(),
        ty: ExprType::Value {
            scalar,
            list,
            nullable,
        },
    };
    let haystack = property("p", "text", ScalarType::String, false, true);
    let needle = property("m", "number", ScalarType::String, false, true);
    let expected = IRExpr::comparison(haystack.clone(), CompOp::StringContains, needle.clone());
    let restored: omnigraph_planner::BoundPlan =
        serde_json::from_value(serde_json::to_value(&first.plan).unwrap()).unwrap();
    let join = restored
        .plan
        .live()
        .find_map(|(id, node)| match node {
            PhysicalNode::ContainsJoin { conjunct, .. } => {
                assert_eq!(conjunct, &expected, "the mirror retains both leaf types");
                Some(id)
            }
            _ => None,
        })
        .expect("the fixture plans a ContainsJoin");
    let envelope = first.replay_envelope(CITATION_QUERIES, "cited");
    let replay = db
        .replay_bound_plan(
            "main",
            &with_plan(&envelope, serde_json::to_value(&restored).unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(rows_of(&replay.result), rows_of(&first.result));
    assert_eq!(first.result.num_rows(), 2);

    for (label, conjunct) in [
        (
            "operator",
            IRExpr::comparison(haystack.clone(), CompOp::StartsWith, needle.clone()),
        ),
        (
            "swapped columns",
            IRExpr::comparison(needle.clone(), CompOp::StringContains, haystack.clone()),
        ),
        (
            "other haystack",
            IRExpr::comparison(
                property("p", "pid", ScalarType::String, false, false),
                CompOp::StringContains,
                needle.clone(),
            ),
        ),
        (
            "other needle",
            IRExpr::comparison(
                haystack.clone(),
                CompOp::StringContains,
                property("m", "mid", ScalarType::String, false, false),
            ),
        ),
        (
            "haystack scalar",
            IRExpr::comparison(
                property("p", "text", ScalarType::F32, false, true),
                CompOp::StringContains,
                needle.clone(),
            ),
        ),
        (
            "needle list",
            IRExpr::comparison(
                haystack.clone(),
                CompOp::StringContains,
                property("m", "number", ScalarType::String, true, true),
            ),
        ),
        (
            "haystack nullability",
            IRExpr::comparison(
                property("p", "text", ScalarType::String, false, false),
                CompOp::StringContains,
                needle,
            ),
        ),
        (
            "non-comparison",
            IRExpr::Literal(
                Literal::Bool(true),
                ExprType::from_prop(&PropType::scalar(ScalarType::Bool, false)),
            ),
        ),
    ] {
        let mut altered = restored.clone();
        let Some(PhysicalNode::ContainsJoin {
            conjunct: saved, ..
        }) = altered.plan.node_mut(join)
        else {
            panic!("the saved join exists");
        };
        *saved = conjunct;
        let error = match db
            .replay_bound_plan(
                "main",
                &with_plan(&envelope, serde_json::to_value(altered).unwrap()),
            )
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("{label}: inconsistent ContainsJoin conjunct replayed"),
        };
        // Acceptance refuses every corruption at the envelope door, before
        // execution: whatever replaced it, the written conjunct is gone.
        let check = "predicate retention";
        assert!(
            matches!(&error, OmniError::Manifest(error) if error.kind == ManifestErrorKind::BadRequest),
            "{label}: {error}"
        );
        assert!(
            error.to_string().contains("the saved plan is not accepted")
                && error.to_string().contains(check),
            "{label}: {error}"
        );
    }
}

/// A ranked scan's stored score is the exact synthetic column it emits,
/// including in fusion arms whose score is otherwise not directly projected.
#[tokio::test]
async fn saved_ranked_score_refuses_owner_and_type_drift() {
    use omnigraph_compiler::ir::IRExpr;
    use omnigraph_compiler::{ExprType, PropType, ScalarType};
    use omnigraph_planner::RankKind;

    let dir = tempfile::tempdir().unwrap();
    let db = docs(&dir).await;
    let params = ParamMap::from([
        ("t".into(), Literal::String("needle".into())),
        ("q".into(), Literal::List(vec![Literal::Float(0.0); 4])),
    ]);
    let first = db
        .query_inspected("main", DOC_QUERIES, "fused", &params)
        .await
        .unwrap();
    let restored: omnigraph_planner::BoundPlan =
        serde_json::from_value(serde_json::to_value(&first.plan).unwrap()).unwrap();
    let scans: Vec<_> = restored
        .plan
        .live()
        .filter_map(|(id, node)| node.ranked().map(|ranked| (id, ranked.kind)))
        .collect();
    assert_eq!(scans.len(), 2);
    let envelope = first.replay_envelope(DOC_QUERIES, "fused");
    let replay = db
        .replay_bound_plan(
            "main",
            &with_plan(&envelope, serde_json::to_value(&restored).unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(rows_of(&replay.result), rows_of(&first.result));
    assert_eq!(first.result.num_rows(), 3);
    let score = |variable: &str, property: &str, scalar, nullable| IRExpr::PropAccess {
        variable: variable.into(),
        property: property.into(),
        ty: ExprType::from_prop(&PropType::scalar(scalar, nullable)),
    };
    for (scan, kind) in scans {
        let (column, other_column) = match kind {
            RankKind::Nearest => ("_distance", "_score"),
            RankKind::Bm25 => ("_score", "_distance"),
        };
        assert_eq!(
            restored.plan.node(scan).unwrap().ranked().unwrap().score,
            score("d", column, ScalarType::F32, false),
            "the mirror retains the synthetic score type"
        );
        for (label, replacement) in [
            ("scalar", score("d", column, ScalarType::I64, false)),
            ("nullable", score("d", column, ScalarType::F32, true)),
            ("column", score("d", other_column, ScalarType::F32, false)),
            ("binding", score("other", column, ScalarType::F32, false)),
            (
                "non-property",
                IRExpr::Literal(
                    Literal::Float(0.0),
                    ExprType::from_prop(&PropType::scalar(ScalarType::F32, false)),
                ),
            ),
        ] {
            let mut altered = restored.clone();
            let Some(PhysicalNode::Scan {
                ranked: Some(ranked),
                ..
            }) = altered.plan.node_mut(scan)
            else {
                panic!("the saved ranked scan exists");
            };
            ranked.score = replacement;
            let error = match db
                .replay_bound_plan(
                    "main",
                    &with_plan(&envelope, serde_json::to_value(altered).unwrap()),
                )
                .await
            {
                Err(error) => error,
                Ok(_) => panic!("{kind:?} {label}: inconsistent ranked score replayed"),
            };
            assert!(
                matches!(&error, OmniError::Manifest(error) if error.kind == ManifestErrorKind::Internal),
                "{kind:?} {label}: {error}"
            );
        }
    }
}

#[tokio::test]
async fn a_nearest_ladder_replays_the_same_rungs() {
    let dir = tempfile::tempdir().unwrap();
    let db = docs(&dir).await;
    let params = ParamMap::from([("q".to_string(), Literal::List(vec![Literal::Float(0.0); 4]))]);
    let Replayed {
        result,
        plan,
        rows,
        search,
        ..
    } = replayed(&db, DOC_QUERIES, "nearest_with_edge", &params).await;
    assert_eq!(result.len(), 3);
    let decided: Vec<(&str, u64)> = search
        .iter()
        .map(|decision| {
            (
                decision["decision"].as_str().unwrap(),
                decision["rung"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        decided.first(),
        Some(&("gate", 0)),
        "the edge's pre-pass gate decides first: {search:#?}"
    );
    assert!(
        decided.iter().filter(|(kind, _)| *kind == "probes").count() == 2,
        "every rung records its probe attempts: {search:#?}"
    );
    let rungs: Vec<usize> = rows[0]["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|attempt| attempt["rung"].as_u64().unwrap() as usize)
        .collect();
    assert_eq!(rungs.len(), 2, "the fixture reruns once: {rows:#?}");
    let ladder = plan
        .plan
        .live()
        .filter_map(|(_, node)| node.ranked())
        .map(|ranked| ranked.overfetch.len())
        .max()
        .unwrap();
    assert_eq!(rungs, [0, ladder]);
}

#[tokio::test]
async fn a_fusion_replays() {
    let dir = tempfile::tempdir().unwrap();
    let db = docs(&dir).await;
    let mut params = ParamMap::from([("t".to_string(), Literal::String("needle".to_string()))]);
    params.insert("q".to_string(), Literal::List(vec![Literal::Float(0.0); 4]));
    let Replayed {
        result,
        search,
        plan,
        envelope,
        ..
    } = replayed(&db, DOC_QUERIES, "fused", &params).await;
    assert_eq!(result.len(), 3);
    let kinds: Vec<&str> = search
        .iter()
        .map(|decision| decision["decision"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        ["gate", "probes"],
        "the fusion's gate records one verdict, then its nearest arm its probe attempts: {search:#?}"
    );

    // Replay rechecks the source, including targets that an earlier compiler
    // admitted. A valid plan in the envelope cannot bypass that check.
    let mut edited = omnigraph_planner::decode_replay(&envelope, Default::default()).unwrap();
    edited.query.source = r#"query fused($t: String, $q: Vector(4)) {
        match { $d: Doc $e: Doc }
        return { $d.slug }
        order { rrf(nearest($d.embedding, $q), bm25($e.text, $t)) }
        limit 3
    }"#
    .to_string();
    let refused = db
        .replay_bound_plan("main", &edited.to_bytes())
        .await
        .err()
        .expect("replay must refuse two fusion targets");
    assert_eq!(refused.diagnostic().unwrap().code.as_str(), "T21");

    // A predicate the query never wrote, placed above the fusion rather than
    // in an arm, is refused at the replay door instead of dropping rows.
    let mut forged = plan.clone();
    let fuse = forged
        .plan
        .live()
        .find(|(_, node)| matches!(node, PhysicalNode::RankFuse { .. }))
        .map(|(id, _)| id)
        .expect("the fused query plans a RankFuse");
    let parent = forged
        .plan
        .live()
        .find(|(_, node)| node.inputs().contains(&fuse))
        .map(|(id, _)| id)
        .expect("the fusion feeds a parent");
    let properties = forged.plan.properties(fuse).cloned().unwrap();
    let never = forged.plan.add(PhysicalNode::Filter {
        input: fuse,
        filters: vec![omnigraph_compiler::ir::IRExpr::Literal(
            Literal::Bool(false),
            omnigraph_compiler::ExprType::from_prop(&omnigraph_compiler::PropType::scalar(
                omnigraph_compiler::ScalarType::Bool,
                false,
            )),
        )],
    });
    forged.plan.set_properties(never, properties);
    match forged.plan.node_mut(parent) {
        Some(
            PhysicalNode::Projection { input, .. }
            | PhysicalNode::Sort { input, .. }
            | PhysicalNode::Limit { input, .. },
        ) => *input = never,
        other => panic!("the fusion feeds a single-input node: {other:?}"),
    }
    let error = match db
        .replay_bound_plan(
            "main",
            &with_plan(&envelope, serde_json::to_value(&forged).unwrap()),
        )
        .await
    {
        Err(error) => error,
        Ok(replay) => panic!(
            "a filter above the fusion replayed: {:?}",
            rows_of(&replay.result)
        ),
    };
    assert!(
        matches!(&error, OmniError::Manifest(error) if error.kind == ManifestErrorKind::BadRequest),
        "{error}"
    );
    assert!(error.to_string().contains("predicate origin"), "{error}");

    // Two nearest arms record their attempts apart, one decision per scan.
    let mut params =
        ParamMap::from([("q".to_string(), Literal::List(vec![Literal::Float(0.0); 4]))]);
    params.insert("r".to_string(), Literal::List(vec![Literal::Float(9.0); 4]));
    let Replayed { result, search, .. } =
        replayed(&db, DOC_QUERIES, "fused_vectors", &params).await;
    assert_eq!(result.len(), 3);
    let probed: Vec<u64> = search
        .iter()
        .filter(|decision| decision["decision"] == "probes")
        .map(|decision| decision["id"].as_u64().unwrap())
        .collect();
    assert_eq!(probed.len(), 2, "{search:#?}");
    assert_ne!(
        probed[0], probed[1],
        "each arm records under its own scan: {search:#?}"
    );
}

/// A read reports the ranking its order names: the search function, whether
/// the run's search was exhaustive, and every returned column holding the
/// ranking's own score, including two columns that read one fused score and
/// a `distinct` group key, while a column computed from a score is none. The
/// fixture's vectors carry no index, so Lance scores every row and each
/// `nearest` is exhaustive; the partitioned-index cases in `search.rs` own
/// the inexact run. An inspected run, an ordinary run and a replay report
/// one ranking alike.
#[tokio::test]
async fn a_read_reports_its_ranking() {
    use omnigraph_compiler::result::{Ranking, SearchFunction};

    const RANKED: &str = r#"
query two_texts($a: String, $b: String) {
    match { $d: Doc }
    return {
        $d.slug,
        rrf(bm25($d.text, $a), bm25($d.text, $b)) as fused,
        rrf(bm25($d.text, $a), bm25($d.text, $b)) as again
    }
    order { rrf(bm25($d.text, $a), bm25($d.text, $b)) }
    limit 3
}
query closest($q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug, nearest($d.embedding, $q) }
    order { nearest($d.embedding, $q) }
    limit 2
}
query distinct_scores($a: String) {
    match { $d: Doc }
    return distinct { $d.slug, bm25($d.text, $a) as relevance }
    order { bm25($d.text, $a) }
    limit 3
}
query computed_score($a: String) {
    match { $d: Doc }
    return { $d.slug, bm25($d.text, $a) as relevance, bm25($d.text, $a) > 0.0 as hit }
    order { bm25($d.text, $a) }
    limit 3
}
query unranked() {
    match { $d: Doc }
    return { $d.slug }
    order { $d.slug }
    limit 2
}
"#;
    let ranking = |by, score_columns: &[&str]| {
        Some(Ranking {
            by,
            exhaustive: true,
            score_columns: score_columns.iter().map(ToString::to_string).collect(),
        })
    };

    let dir = tempfile::tempdir().unwrap();
    let db = docs(&dir).await;
    let vector = Literal::List(vec![Literal::Float(0.0); 4]);
    let texts = ParamMap::from([
        ("a".to_string(), Literal::String("needle".to_string())),
        ("b".to_string(), Literal::String("3".to_string())),
    ]);
    let needle = ParamMap::from([("a".to_string(), Literal::String("needle".to_string()))]);
    let closest = ParamMap::from([("q".to_string(), vector.clone())]);
    let mixed = ParamMap::from([
        ("t".to_string(), Literal::String("needle".to_string())),
        ("q".to_string(), vector),
    ]);
    for (source, name, params, expected) in [
        (
            RANKED,
            "two_texts",
            &texts,
            ranking(SearchFunction::Rrf, &["fused", "again"]),
        ),
        (
            RANKED,
            "closest",
            &closest,
            ranking(SearchFunction::Nearest, &["d._distance"]),
        ),
        (
            DOC_QUERIES,
            "fused",
            &mixed,
            ranking(SearchFunction::Rrf, &[]),
        ),
        (
            RANKED,
            "distinct_scores",
            &needle,
            ranking(SearchFunction::Bm25, &["relevance"]),
        ),
        // A column computed from a score is no score column; the score is.
        (
            RANKED,
            "computed_score",
            &needle,
            ranking(SearchFunction::Bm25, &["relevance"]),
        ),
        (RANKED, "unranked", &ParamMap::new(), None),
    ] {
        let run = db
            .query_inspected(ReadTarget::branch("main"), source, name, params)
            .await
            .unwrap();
        assert_eq!(run.result.ranking(), expected.as_ref(), "{name}");
        let ordinary = db
            .query(ReadTarget::branch("main"), source, name, params)
            .await
            .unwrap();
        assert_eq!(
            ordinary.ranking(),
            expected.as_ref(),
            "{name}: the ordinary door"
        );
        replayed(&db, source, name, params).await;
    }
}

/// A top-k whose output alone reads `text` replays with its `HydrateColumns`
/// node: the bound plan carries the hydrated binding and its table, and the
/// replay takes the same rows' text by address from the pinned snapshot.
#[tokio::test]
async fn a_hydrating_top_k_replays() {
    let dir = tempfile::tempdir().unwrap();
    let db = docs(&dir).await;
    let source = r#"query two_texts() {
        match { $d: Doc }
        return { $d.slug, $d.text }
        order { $d.slug desc }
        limit 2
    }"#;
    let Replayed {
        result, plan, rows, ..
    } = replayed(&db, source, "two_texts", &ParamMap::new()).await;
    assert_eq!(
        result,
        [
            serde_json::json!({"d.slug": "d09", "d.text": "needle 9"}),
            serde_json::json!({"d.slug": "d08", "d.text": "needle 8"}),
        ]
    );
    assert_eq!(
        plan.plan.node(plan.plan.root()).map(|node| node.name()),
        Some("HydrateColumns")
    );
    assert!(
        rows.iter().any(|row| row["operator"] == "HydrateExec"),
        "{rows:#?}"
    );
}

#[tokio::test]
async fn the_skip_shapes_and_the_aggregate_replay() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let Replayed { rows, .. } =
        replayed(&db, PEOPLE_QUERIES, "none_ordered", &ParamMap::new()).await;
    assert!(
        rows.iter().any(|row| row["status"] == "skipped"),
        "a zero limit skips everything below it: {rows:#?}"
    );
    let Replayed { rows, .. } =
        replayed(&db, PEOPLE_QUERIES, "likes_nothing", &ParamMap::new()).await;
    assert!(
        rows.iter()
            .any(|row| row["operator"] == "AntiJoinMaskExec" && row["status"] == "executed"),
        "the anti-join mask answers the bulk check: {rows:#?}"
    );
    let Replayed { result, rows, .. } =
        replayed(&db, PEOPLE_QUERIES, "count_by_age", &ParamMap::new()).await;
    assert_eq!(result.len(), 3);
    assert!(rows.iter().any(|row| row["operator"] == "AggregateExec"));
    // An integer `sum` and `avg` record the same exact accumulator; a saved
    // plan that records another one for either is refused, never replayed.
    for (query, func, value) in [("sum_ages", "sum", 120.0), ("mean_age", "avg", 40.0)] {
        let Replayed {
            result,
            plan,
            envelope,
            ..
        } = replayed(&db, PEOPLE_QUERIES, query, &ParamMap::new()).await;
        assert_eq!(result, vec![serde_json::json!({"total": value})]);
        let explain = plan.plan.to_json();
        assert_eq!(
            explain["aggregates"][0],
            serde_json::json!({
                "column": "total", "func": func, "distinct": false, "input": "I64", "accumulator": "exact_integer",
                "overflow": "round_to_nearest", "result": "F64?"
            })
        );
        let encoded = serde_json::to_value(plan).unwrap();
        for (label, replacement) in [
            (
                "wrong accumulator",
                serde_json::json!([{"accumulator":"float64","overflow":"round_to_nearest"}]),
            ),
            (
                "wrong overflow",
                serde_json::json!([{"accumulator":"exact_integer","overflow":"error"}]),
            ),
            ("missing spec", serde_json::json!([null])),
            ("missing slot", serde_json::json!([])),
            ("extra slot", serde_json::json!([null, null])),
        ] {
            let mut altered = encoded.clone();
            let node = altered["body"]["plan"]["slots"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|node| node["node"] == "Aggregate")
                .unwrap();
            node["aggregates"] = replacement;
            let error = match db
                .replay_bound_plan("main", &with_plan(&envelope, altered))
                .await
            {
                Err(error) => error,
                Ok(_) => panic!("{query}, {label}: malformed aggregate specification replayed"),
            };
            assert!(
                error.to_string().contains("aggregate specification"),
                "{query}, {label}: {error}"
            );
        }
    }
}

#[tokio::test]
async fn invalid_aggregate_vector_dimensions_refuse_replay_issue_858() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let first = db
        .query_inspected("main", PEOPLE_QUERIES, "count_by_age", &ParamMap::new())
        .await
        .unwrap();
    let envelope = first.replay_envelope(PEOPLE_QUERIES, "count_by_age");
    let encoded = serde_json::to_value(first.plan).unwrap();
    for dimension in [0_u32, i32::MAX as u32 + 1, u32::MAX] {
        let mut altered = encoded.clone();
        let node = altered["body"]["plan"]["slots"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|node| node["node"] == "Aggregate")
            .unwrap();
        node["return_exprs"][0]["expr"]["signature"]["arg"] = serde_json::json!({
            "kind": "value", "scalar": {"Vector": dimension}, "list": false, "nullable": false
        });
        let error = match db
            .replay_bound_plan("main", &with_plan(&envelope, altered))
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("invalid vector dimension {dimension} replayed"),
        };
        assert!(error.to_string().contains("aggregate argument"), "{error}");
    }
}

#[tokio::test]
async fn metadata_count_with_an_aggregate_signature_refuses_replay_issue_858() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let count = db
        .query_inspected("main", PEOPLE_QUERIES, "count_people", &ParamMap::new())
        .await
        .unwrap();
    let sum = db
        .query_inspected("main", PEOPLE_QUERIES, "sum_ages", &ParamMap::new())
        .await
        .unwrap();
    let replacement = sum
        .plan
        .plan
        .live()
        .find_map(|(_, node)| match node {
            PhysicalNode::Aggregate { return_exprs, .. } => Some(return_exprs.clone()),
            _ => None,
        })
        .unwrap();
    let envelope = count.replay_envelope(PEOPLE_QUERIES, "count_people");
    let mut bound = count.plan;
    let root = bound.plan.root();
    let Some(PhysicalNode::MetadataCount { return_exprs, .. }) = bound.plan.node_mut(root) else {
        panic!("count_people must use MetadataCount");
    };
    *return_exprs = replacement;
    let error = match db
        .replay_bound_plan(
            "main",
            &with_plan(&envelope, serde_json::to_value(&bound).unwrap()),
        )
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("MetadataCount accepted a sum signature"),
    };
    assert!(
        error.to_string().contains("metadata count requires count"),
        "{error}"
    );
}

#[tokio::test]
async fn a_limit_leaves_the_producer_below_it_undrained_and_the_replay_still_matches() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let Replayed { result, rows, .. } =
        replayed(&db, PEOPLE_QUERIES, "first_liked", &ParamMap::new()).await;
    assert_eq!(result.len(), 1);
    let drained = |operator: &str| {
        let row = rows
            .iter()
            .find(|row| row["operator"] == operator)
            .unwrap_or_else(|| panic!("no {operator} row: {rows:#?}"));
        row["attempts"][0]["drained"] == true
    };
    assert!(
        drained("LimitExec"),
        "the limit ran to its own end: {rows:#?}"
    );
    for operator in ["HashJoinExec", "ProjectionExec"] {
        assert!(
            !drained(operator),
            "the limit stopped {operator} after its first batch: {rows:#?}"
        );
    }
}

#[tokio::test]
async fn an_edge_write_after_planning_refuses_the_replay() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let run = db
        .query_inspected(
            ReadTarget::branch("main"),
            PEOPLE_QUERIES,
            "liked",
            &ParamMap::new(),
        )
        .await
        .unwrap();
    let pinned = run
        .plan
        .plan
        .live()
        .find_map(|(_, node)| match node {
            PhysicalNode::Expand { versions, .. } => Some(versions.get("Likes").copied().flatten()),
            _ => None,
        })
        .unwrap();
    assert!(
        pinned.is_some(),
        "the traversal pins its edge table's version"
    );
    db.load_jsonl(
        r#"{"edge":"Likes","from":"cyd","to":"d1"}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let refused = db
        .replay_bound_plan(
            ReadTarget::branch("main"),
            &run.replay_envelope(PEOPLE_QUERIES, "liked"),
        )
        .await
        .err()
        .expect("the edge table moved");
    assert!(
        refused
            .to_string()
            .contains("`edge:Likes` was planned at dataset version"),
        "{refused}"
    );
}

/// The pin is per dataset: a write to a table the plan never reads leaves the
/// replay accepted.
#[tokio::test]
async fn a_write_to_an_unread_table_leaves_the_replay_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let run = db
        .query_inspected(
            ReadTarget::branch("main"),
            PEOPLE_QUERIES,
            "count_people",
            &ParamMap::new(),
        )
        .await
        .unwrap();
    db.load_jsonl(
        r#"{"edge":"Likes","from":"cyd","to":"d1"}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let replay = db
        .replay_bound_plan(
            ReadTarget::branch("main"),
            &run.replay_envelope(PEOPLE_QUERIES, "count_people"),
        )
        .await
        .expect("the counted table did not move");
    assert_eq!(rows_of(&replay.result), rows_of(&run.result));
}

/// A planner refusal is the caller's error, a bad request carrying a plan
/// diagnostic, on the ordinary door and the inspected one alike; the HTTP door
/// maps the kind, which no `.gqt` case observes. A search order on a traversal
/// destination is no longer one: the ranked binding roots its component.
#[tokio::test]
async fn a_plan_refusal_is_a_typed_bad_request_and_a_ranked_destination_replays_issue_786() {
    let dir = tempfile::tempdir().unwrap();
    let db = docs(&dir).await;
    let source = r#"
query nearest_destination($q: Vector(4)) {
    match { $d: Doc $d knows $t }
    return { $t.slug }
    order { nearest($t.embedding, $q) }
    limit 1
}
"#;
    let params = ParamMap::from([("q".to_string(), Literal::List(vec![Literal::Float(0.0); 4]))]);
    let inspected = db
        .query_inspected(
            ReadTarget::branch("main"),
            source,
            "nearest_destination",
            &params,
        )
        .await
        .expect("the ranked destination roots its component on the inspected door");
    let ordinary = db
        .query(
            ReadTarget::branch("main"),
            source,
            "nearest_destination",
            &params,
        )
        .await
        .expect("the ranked destination roots its component on the ordinary door");
    // `d00` is the nearest document but no traversal reaches it.
    let expected = vec![serde_json::json!({"t.slug": "d01"})];
    assert_eq!(rows_of(&inspected.result), expected);
    assert_eq!(rows_of(&ordinary), expected);
    let replay = db
        .replay_bound_plan(
            ReadTarget::branch("main"),
            &inspected.replay_envelope(source, "nearest_destination"),
        )
        .await
        .expect("the ranked-root plan replays");
    assert_eq!(rows_of(&replay.result), expected);

    // An `rrf()` whose arms rank two bindings one traversal connects is
    // refused at type checking whichever binding is declared first, with no
    // fix to follow: each arm would root the traversal at its own binding.
    for (name, first, second) in [("d_first", "$d", "$t"), ("t_first", "$t", "$d")] {
        let source = format!(
            "query {name}() {{\n    match {{ {first}: Doc {second}: Doc $d knows $t }}\n    return {{ $d.slug, $t.slug }}\n    order {{ rrf(bm25($d.text, \"needle\"), bm25($t.text, \"needle\")) }}\n    limit 1\n}}\n"
        );
        let refused = db
            .query(ReadTarget::branch("main"), &source, name, &ParamMap::new())
            .await
            .expect_err("both declaration orders refuse the fused shape");
        let diagnostic = refused.diagnostic().unwrap_or_else(|| {
            panic!("{name}: a type refusal carries its diagnostic: {refused:?}")
        });
        assert_eq!(diagnostic.code.as_str(), "T59", "{name}: {refused}");
        assert_eq!(
            diagnostic.fix, None,
            "{name}: no declaration order serves both arms"
        );
        assert_eq!(
            diagnostic
                .stage
                .as_ref()
                .and_then(|stage| stage.expression.as_deref()),
            Some(r#"rrf(bm25($d.text, "needle"), bm25($t.text, "needle"))"#),
            "{name}"
        );
    }

    // A refusal raised while the query is resolved, before lowering, keeps
    // its diagnostic on both doors: the statistics pass that resolves the
    // query first must not turn it into a planner defect. An edge wildcard
    // refuses CSR traversal mode, which only a session pin selects.
    let csr = with_traversal(&db, omnigraph_compiler::settings::Traversal::Csr);
    let wildcard = r#"
query wildcard() {
    match { $a: Doc $b: Doc $a * $b }
    return { $b.slug }
}
"#;
    let inspected = csr
        .query_inspected(
            ReadTarget::branch("main"),
            wildcard,
            "wildcard",
            &ParamMap::new(),
        )
        .await
        .err()
        .expect("an edge wildcard refuses CSR traversal mode on the inspected door");
    let ordinary = csr
        .query(
            ReadTarget::branch("main"),
            wildcard,
            "wildcard",
            &ParamMap::new(),
        )
        .await
        .expect_err("an edge wildcard refuses CSR traversal mode on the ordinary door");
    for refused in [&inspected, &ordinary] {
        let diagnostic = refused
            .diagnostic()
            .unwrap_or_else(|| panic!("a plan refusal carries its diagnostic: {refused:?}"));
        assert_eq!(diagnostic.code.as_str(), "P004", "{refused}");
        assert_eq!(
            diagnostic.stage.as_deref().map(|stage| stage.name),
            Some("plan"),
            "{refused}"
        );
    }
}

/// `now()` is bound at gather and rides in the value table, so the replay
/// reads the instant the plan carries, never the clock.
#[tokio::test]
async fn a_bound_now_replays_from_the_value_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let source = r#"
query instants() {
    match { $p: Person }
    return { $p.name, now() as instant }
    order { $p.name }
}
"#;
    let Replayed { result, plan, .. } = replayed(&db, source, "instants", &ParamMap::new()).await;
    assert_eq!(result.len(), 3, "{result:?}");
    assert!(
        !plan.values.params.is_empty(),
        "the bound instant rides in the value table, which is why every replay returned the run's own instants"
    );
}

/// A saved plan carrying a count cut the query does not require is invalid
/// evidence, wherever the cut sits: a `Limit(0)` over the unfiltered count
/// would replay as no rows where the query returns its one count row, and a
/// capped sort below `liked`'s final sort as no rows where it returns three.
#[tokio::test]
async fn an_unwritten_row_cut_refuses_the_replay() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    for query in ["count_people", "liked"] {
        let mut run = db
            .query_inspected(
                ReadTarget::branch("main"),
                PEOPLE_QUERIES,
                query,
                &ParamMap::new(),
            )
            .await
            .unwrap();
        assert!(!rows_of(&run.result).is_empty(), "{query} returns rows");
        let plan = &mut run.plan.plan;
        let final_sort = plan
            .live()
            .find(|(_, node)| matches!(node, PhysicalNode::Sort { .. }))
            .map(|(id, node)| (id, node.clone()));
        assert_eq!(final_sort.is_some(), query == "liked", "{query}");
        match final_sort {
            Some((
                id,
                PhysicalNode::Sort {
                    input,
                    order_by,
                    tiebreak,
                    ..
                },
            )) => {
                let properties = plan.properties(input).cloned();
                let capped = plan.add(PhysicalNode::Sort {
                    input,
                    order_by,
                    fetch: Some(0),
                    tiebreak,
                });
                if let Some(properties) = properties {
                    plan.set_properties(capped, properties);
                }
                if let Some(PhysicalNode::Sort { input, .. }) = plan.node_mut(id) {
                    *input = capped;
                }
            }
            _ => {
                let root = plan.root();
                let properties = plan.properties(root).cloned();
                let cut = plan.add(PhysicalNode::Limit {
                    input: root,
                    rows: 0,
                });
                if let Some(properties) = properties {
                    plan.set_properties(cut, properties);
                }
                plan.set_root(cut);
            }
        }
        let refused = db
            .replay_bound_plan(
                ReadTarget::branch("main"),
                &run.replay_envelope(PEOPLE_QUERIES, query),
            )
            .await
            .err()
            .unwrap_or_else(|| panic!("{query}: the added cut is refused"));
        assert!(
            refused.to_string().contains("row cut"),
            "{query}: {refused}"
        );
    }
}

#[tokio::test]
async fn an_insert_after_planning_refuses_the_replay_of_a_count() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let run = db
        .query_inspected(
            ReadTarget::branch("main"),
            PEOPLE_QUERIES,
            "count_people",
            &ParamMap::new(),
        )
        .await
        .unwrap();
    assert!(
        run.plan
            .plan
            .live()
            .any(|(_, node)| matches!(node, PhysicalNode::MetadataCount { .. })),
        "an unfiltered count is a MetadataCount"
    );
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"dee","age":60}}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let refused = db
        .replay_bound_plan(
            ReadTarget::branch("main"),
            &run.replay_envelope(PEOPLE_QUERIES, "count_people"),
        )
        .await
        .err()
        .expect("the counted table moved");
    assert!(
        refused
            .to_string()
            .contains("`node:Person` was planned at dataset version"),
        "{refused}"
    );
}

async fn sibling_plan_replay_is_refused(
    table_key: &str,
    query_name: &str,
    left_write: &str,
    right_write: &str,
) {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    for (branch, batch) in [("left", left_write), ("right", right_write)] {
        db.branch_create(branch).await.unwrap();
        db.load_with_receipt(branch, batch, LoadMode::Append)
            .await
            .unwrap();
    }
    let left = db.snapshot_of(ReadTarget::branch("left")).await.unwrap();
    let right = db.snapshot_of(ReadTarget::branch("right")).await.unwrap();
    let left_entry = left.dataset(table_key).unwrap();
    let right_entry = right.dataset(table_key).unwrap();
    assert_eq!(left_entry.dataset_path, right_entry.dataset_path);
    assert_eq!(
        left_entry.native_dataset_branch,
        right_entry.native_dataset_branch
    );
    assert_eq!(
        left_entry.published_dataset_version, right_entry.published_dataset_version,
        "sibling writes share a lineage counter"
    );
    assert_ne!(
        left.open_dataset(table_key)
            .await
            .unwrap()
            .published_dataset_version(),
        right
            .open_dataset(table_key)
            .await
            .unwrap()
            .published_dataset_version(),
        "the actual detached versions are distinct"
    );
    let run = db
        .query_inspected(
            ReadTarget::branch("left"),
            PEOPLE_QUERIES,
            query_name,
            &ParamMap::new(),
        )
        .await
        .unwrap();
    let other = db
        .query_inspected(
            ReadTarget::branch("right"),
            PEOPLE_QUERIES,
            query_name,
            &ParamMap::new(),
        )
        .await
        .unwrap();
    assert_ne!(rows_of(&run.result), rows_of(&other.result));
    let envelope = run.replay_envelope(PEOPLE_QUERIES, query_name);
    let same = db
        .replay_bound_plan(ReadTarget::branch("left"), &envelope)
        .await
        .unwrap();
    assert_eq!(rows_of(&same.result), rows_of(&run.result));
    let refused = db
        .replay_bound_plan(ReadTarget::branch("right"), &envelope)
        .await
        .err()
        .expect("equal lineage counters must not admit a different detached pin");
    assert!(
        refused
            .to_string()
            .contains(&format!("`{table_key}` was planned at dataset version")),
        "{refused}"
    );
}

#[tokio::test]
async fn sibling_detached_node_pins_refuse_count_plan_replay() {
    sibling_plan_replay_is_refused(
        "node:Person",
        "count_people",
        r#"{"type":"Person","data":{"name":"dee","age":60}}"#,
        r#"{"type":"Person","data":{"name":"eve","age":70}}
{"type":"Person","data":{"name":"fox","age":80}}"#,
    )
    .await;
}

#[tokio::test]
async fn sibling_detached_edge_pins_refuse_traversal_plan_replay() {
    sibling_plan_replay_is_refused(
        "edge:Likes",
        "liked",
        r#"{"edge":"Likes","from":"cyd","to":"d0"}"#,
        r#"{"edge":"Likes","from":"cyd","to":"d1"}"#,
    )
    .await;
}

/// A member of the exact fragment replays with its checked derivation; an
/// envelope whose derivation was dropped or edited is refused as invalid
/// evidence, before anything runs.
#[tokio::test]
async fn an_exact_subset_member_replays_only_with_its_derivation() {
    const SOURCE: &str = r#"query elders($min: I64) {
    match { $p: Person $p.age >= $min }
    return { $p.name, $p.age as age }
    order { $p.age desc }
    limit 2
}"#;
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let params = ParamMap::from([("min".to_string(), Literal::Integer(30))]);
    let run = db
        .query_inspected(ReadTarget::branch("main"), SOURCE, "elders", &params)
        .await
        .unwrap();
    assert_eq!(
        run.evidence.scope(),
        omnigraph_planner::ValidationScope::ExactSubset
    );
    let envelope = run.replay_envelope(SOURCE, "elders");
    let replay = db
        .replay_bound_plan(ReadTarget::branch("main"), &envelope)
        .await
        .unwrap();
    assert_eq!(rows_of(&replay.result), rows_of(&run.result));
    assert_eq!(
        replay.evidence.scope(),
        omnigraph_planner::ValidationScope::ExactSubset
    );
    let saved: Value = serde_json::from_slice(&envelope).unwrap();
    let mut dropped = saved.clone();
    dropped.as_object_mut().unwrap().remove("derivation");
    let mut edited = saved.clone();
    edited["derivation"]["steps"]
        .as_array_mut()
        .unwrap()
        .remove(0);
    for (case, altered) in [("dropped", dropped), ("edited", edited)] {
        let error = db
            .replay_bound_plan(
                ReadTarget::branch("main"),
                &serde_json::to_vec(&altered).unwrap(),
            )
            .await
            .err()
            .unwrap_or_else(|| panic!("{case}: the replay must be refused"));
        assert!(
            matches!(&error, OmniError::Manifest(manifest)
                if manifest.kind == omnigraph::error::ManifestErrorKind::BadRequest)
                && error.to_string().contains("exact subset"),
            "{case}: {error}"
        );
    }
}

/// An envelope of another format, rule catalogue or semantics version is
/// refused before its plan is read, as a conflict that asks for the query
/// again: a version change never reinterprets an old envelope.
#[tokio::test]
async fn an_envelope_of_another_version_asks_for_the_query_again() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let run = db
        .query_inspected(
            ReadTarget::branch("main"),
            PEOPLE_QUERIES,
            "liked",
            &ParamMap::new(),
        )
        .await
        .unwrap();
    let saved: Value =
        serde_json::from_slice(&run.replay_envelope(PEOPLE_QUERIES, "liked")).unwrap();
    for field in ["replay_version", "rules_version", "semantics_version"] {
        let version = saved[field].as_u64().unwrap();
        for other in [version - 1, version + 1] {
            let mut altered = saved.clone();
            altered[field] = serde_json::json!(other);
            let error = db
                .replay_bound_plan(
                    ReadTarget::branch("main"),
                    &serde_json::to_vec(&altered).unwrap(),
                )
                .await
                .err()
                .unwrap_or_else(|| panic!("{field} {other}: the replay must be refused"));
            assert!(
                matches!(&error, OmniError::Manifest(manifest)
                    if manifest.kind == omnigraph::error::ManifestErrorKind::Conflict)
                    && error.to_string().contains(field),
                "{field} {other}: {error}"
            );
        }
    }
    // Envelopes earlier binaries saved under semantics version 4, as written
    // (the planner's `validate` tests name their writers): one whose integer
    // `avg` the plan records in `F64`, one whose plan no change touched. The
    // door asks for either query again before it reads the plan, whose table
    // pins this graph does not hold.
    for (name, saved) in [
        (
            "integer mean",
            &include_bytes!(
                "../../../omnigraph-planner/tests/fixtures/replay/semantics-v4-integer-mean.json"
            )[..],
        ),
        (
            "filter",
            &include_bytes!(
                "../../../omnigraph-planner/tests/fixtures/replay/semantics-v4-filtered.json"
            )[..],
        ),
    ] {
        let error = db
            .replay_bound_plan(ReadTarget::branch("main"), saved)
            .await
            .err()
            .unwrap_or_else(|| panic!("{name}: the replay must be refused"));
        assert!(
            matches!(&error, OmniError::Manifest(manifest)
                if manifest.kind == omnigraph::error::ManifestErrorKind::Conflict)
                && error
                    .to_string()
                    .contains("plan.semantics version 4 is unsupported for replay")
                && error.to_string().contains("resubmit the query"),
            "{name}: {error}"
        );
    }
}

/// An integer mean planned now replays to the rows of its run, ungrouped,
/// grouped and in a block: the exact total of the three amounts is one,
/// where a sum in `F64` is zero.
#[tokio::test]
async fn an_integer_mean_replays_to_its_exact_quotient() {
    const SOURCE: &str = r#"query mean() {
    match { $a: Amount }
    return { avg($a.amount) as mean, count($a) as n }
}
query mean_by_side() {
    match { $a: Amount }
    return { $a.side, avg($a.amount) as mean }
    order { $a.side }
}
query sides_whose_mean_is_a_third() {
    match {
        $s: Side
        avg($a.amount) { $a onSide $s } = 0.3333333333333333
    }
    return { $s.name }
}"#;
    let dir = tempfile::tempdir().unwrap();
    let db = session(
        Omnigraph::init(
            dir.path().to_str().unwrap(),
            "node Side { name: String @key }\n\
             node Amount { key: String @key side: String amount: I64? }\n\
             edge OnSide: Amount -> Side",
        )
        .await
        .unwrap(),
    );
    db.load_jsonl(
        r#"{"type":"Side","data":{"name":"left"}}
{"type":"Side","data":{"name":"right"}}
{"type":"Amount","data":{"key":"a","side":"left","amount":9007199254740993}}
{"type":"Amount","data":{"key":"b","side":"left","amount":-9007199254740992}}
{"type":"Amount","data":{"key":"c","side":"left","amount":0}}
{"type":"Amount","data":{"key":"d","side":"left"}}
{"type":"Amount","data":{"key":"e","side":"right"}}
{"edge":"OnSide","from":"a","to":"left"}
{"edge":"OnSide","from":"b","to":"left"}
{"edge":"OnSide","from":"c","to":"left"}
{"edge":"OnSide","from":"d","to":"left"}
{"edge":"OnSide","from":"e","to":"right"}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    let db = with_setting(&db, "engine", "v2");
    let third = 1.0 / 3.0;
    let Replayed { result, .. } = replayed(&db, SOURCE, "mean", &ParamMap::new()).await;
    assert_eq!(result, vec![serde_json::json!({"mean": third, "n": 5})]);
    let Replayed { result, .. } = replayed(&db, SOURCE, "mean_by_side", &ParamMap::new()).await;
    assert_eq!(
        result,
        vec![
            serde_json::json!({"a.side": "left", "mean": third}),
            // A side with no amount has no mean: a null cell has no key.
            serde_json::json!({"a.side": "right"}),
        ]
    );
    let Replayed { result, .. } =
        replayed(&db, SOURCE, "sides_whose_mean_is_a_third", &ParamMap::new()).await;
    assert_eq!(result, vec![serde_json::json!({"s.name": "left"})]);
}

const ZEROS_SCHEMA: &str = r#"
node P {
    slug: String @key
    team: String
    wide: F64?
    narrow: F32?
}
"#;

/// Teams `a` and `b` store their zeros in opposite orders.
const ZEROS_SEED: &[&str] = &[
    r#"{"type":"P","data":{"slug":"a1","team":"a","wide":-0.0,"narrow":-0.0}}"#,
    r#"{"type":"P","data":{"slug":"a2","team":"a","wide":0.0,"narrow":0.0}}"#,
    r#"{"type":"P","data":{"slug":"b1","team":"b","wide":0.0,"narrow":0.0}}"#,
    r#"{"type":"P","data":{"slug":"b2","team":"b","wide":-0.0,"narrow":-0.0}}"#,
];

const ZEROS_QUERIES: &str = r#"
query grouped() {
    match { $p: P }
    return { $p.wide as wide, count($p) as rows }
    order { wide }
}
query distinct_keys() {
    match { $p: P }
    return distinct { $p.wide }
    order { $p.wide }
}
query extrema() {
    match { $p: P }
    return { $p.team as team, min($p.wide) as low, max($p.narrow) as high }
    order { team }
}
query block() {
    match {
        $p: P
        $p.slug in ["a1", "b1"]
        min($q.wide) { $q: P $q.team = $p.team } < 0.0
    }
    return { $p.team }
    order { $p.team }
}
"#;

/// Semantics version 4 grouped both signs of zero under one key and kept a
/// group's first zero as its extremum. The envelopes and rows under
/// `fixtures/replay-semantics-4/` are what a version 4 writer saved for these
/// queries over this seed (its README names the writer). Each is refused on
/// its version, before its plan or the target's pins are read, also when the
/// plan is unreadable. The query run again answers with other rows, and its
/// own envelope replays to them.
#[tokio::test]
async fn a_semantics_4_envelope_asks_for_the_query_again_and_the_new_run_replays() {
    let dir = tempfile::tempdir().unwrap();
    let db = session(
        Omnigraph::init(dir.path().to_str().unwrap(), ZEROS_SCHEMA)
            .await
            .unwrap(),
    );
    db.load_jsonl(&ZEROS_SEED.join("\n"), LoadMode::Overwrite)
        .await
        .unwrap();
    let saved =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/replay-semantics-4");
    for (name, now) in [
        (
            "grouped",
            r#"[{"wide":-0.0,"rows":2},{"wide":0.0,"rows":2}]"#,
        ),
        ("distinct_keys", r#"[{"p.wide":-0.0},{"p.wide":0.0}]"#),
        (
            "extrema",
            r#"[{"team":"a","low":-0.0,"high":0.0},{"team":"b","low":-0.0,"high":0.0}]"#,
        ),
        ("block", r#"[{"p.team":"a"},{"p.team":"b"}]"#),
    ] {
        let envelope = std::fs::read(saved.join(format!("{name}.envelope.json"))).unwrap();
        let header: Value = serde_json::from_slice(&envelope).unwrap();
        assert_eq!(header["semantics_version"], 4, "{name}");
        assert_eq!(header["query"]["source"], ZEROS_QUERIES, "{name}");
        assert_eq!(header["query"]["name"], name);
        for (case, envelope) in [
            ("as saved", envelope.clone()),
            (
                "with an unreadable plan",
                with_plan(&envelope, serde_json::json!("not a plan")),
            ),
        ] {
            let error = match db
                .replay_bound_plan(ReadTarget::branch("main"), &envelope)
                .await
            {
                Err(error) => error,
                Ok(replay) => panic!(
                    "{name} {case}: a semantics 4 envelope must not replay; it returned {}",
                    rows_text(&replay.result)
                ),
            };
            assert!(
                matches!(&error, OmniError::Manifest(manifest)
                    if manifest.kind == ManifestErrorKind::Conflict)
                    && error.to_string().contains("plan.semantics version 4")
                    && error.to_string().contains("resubmit the query"),
                "{name} {case}: {error}"
            );
        }
        let formerly = std::fs::read_to_string(saved.join(format!("{name}.rows.json"))).unwrap();
        let run = db
            .query_inspected(
                ReadTarget::branch("main"),
                ZEROS_QUERIES,
                name,
                &ParamMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(rows_text(&run.result), now, "{name}");
        assert_ne!(
            formerly, now,
            "{name}: the saved plan answered as the query run again does"
        );
        let Replayed { envelope, .. } = replayed(&db, ZEROS_QUERIES, name, &ParamMap::new()).await;
        let rerun: Value = serde_json::from_slice(&envelope).unwrap();
        assert_ne!(
            rerun["semantics_version"], header["semantics_version"],
            "{name}: rows that differ are saved under another semantics version"
        );
    }
}

/// A replay re-establishes the full-text coverage its plan records from the
/// pinned snapshot instead of trusting the envelope: an envelope claiming
/// full coverage of a partially indexed property, with its bm25 scan and
/// derivation switched to filter before scoring, is refused, since that run
/// would change BM25 scores.
#[tokio::test]
async fn a_replay_rechecks_recorded_full_text_coverage() {
    const SOURCE: &str = r#"query recent($t: String) {
    match { $d: Doc $d.year >= 2000 }
    return { $d.slug, bm25($d.text, $t) as score }
    order { bm25($d.text, $t) }
}"#;
    let dir = tempfile::tempdir().unwrap();
    let db = session(
        Omnigraph::init(
            dir.path().to_str().unwrap(),
            "node Doc { slug: String @key text: String @index year: I64 }",
        )
        .await
        .unwrap(),
    );
    db.load_jsonl(
        r#"{"type":"Doc","data":{"slug":"d1","text":"graph engines","year":2020}}
{"type":"Doc","data":{"slug":"d2","text":"databases","year":2019}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    db.load_jsonl(
        r#"{"type":"Doc","data":{"slug":"t1","text":"graph","year":2022}}
{"type":"Doc","data":{"slug":"t2","text":"graph graph graph graph","year":1990}}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let params = ParamMap::from([("t".to_string(), Literal::String("graph".to_string()))]);
    let run = db
        .query_inspected(ReadTarget::branch("main"), SOURCE, "recent", &params)
        .await
        .unwrap();
    let envelope = run.replay_envelope(SOURCE, "recent");
    let honest = db
        .replay_bound_plan(ReadTarget::branch("main"), &envelope)
        .await
        .unwrap();
    assert_eq!(rows_of(&honest.result), rows_of(&run.result));
    let mut forged: Value = serde_json::from_slice(&envelope).unwrap();
    let mut placements = 0;
    edit_objects(&mut forged, &mut |object| {
        if object.get("eligibility") == Some(&Value::from("after_scoring")) {
            object.insert("eligibility".to_string(), Value::from("before_scoring"));
            placements += 1;
        }
        if let Some(Value::Object(coverage)) = object.get_mut("full_text") {
            for recorded in coverage.values_mut() {
                *recorded = Value::from("full");
            }
        }
    });
    assert_eq!(placements, 2, "the scan and its derivation step");
    let error = db
        .replay_bound_plan(
            ReadTarget::branch("main"),
            &serde_json::to_vec(&forged).unwrap(),
        )
        .await
        .err()
        .expect("a forged coverage claim must be refused");
    assert!(
        matches!(&error, OmniError::Manifest(manifest)
            if manifest.kind == omnigraph::error::ManifestErrorKind::BadRequest)
            && error.to_string().contains("full-text coverage"),
        "{error}"
    );
}

#[tokio::test]
async fn saved_result_schemas_and_node_declarations_refuse_drift() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let query =
        "query nodes() { match { $p: Person } return { $p as person } order { $p.name } limit 2 }";
    let run = db
        .query_inspected("main", query, "nodes", &ParamMap::new())
        .await
        .unwrap();
    let envelope = run.replay_envelope(query, "nodes");
    let expected = rows_of(&run.result);
    let encoded = serde_json::to_value(&run.plan).unwrap();
    let replay = db
        .replay_bound_plan("main", &with_plan(&envelope, encoded.clone()))
        .await
        .unwrap();
    assert_eq!(rows_of(&replay.result), expected);
    let result_node = encoded["body"]["plan"]["slots"]
        .as_array()
        .unwrap()
        .iter()
        .position(|node| node["node"] == "Projection")
        .unwrap();
    let root = run.plan.plan.root();
    for label in [
        "missing",
        "duplicate",
        "unused",
        "member type",
        "member nullability",
        "member order",
        "column name",
        "result type",
        "root nullability",
    ] {
        let mut altered = encoded.clone();
        if label == "root nullability" {
            altered["body"]["plan"]["properties"][root]["schema"][0]["nullable"] =
                serde_json::json!(true);
        } else {
            let node = &mut altered["body"]["plan"]["slots"][result_node];
            match label {
                "missing" => node["node_objects"] = serde_json::json!([]),
                "duplicate" => {
                    let object = node["node_objects"][0].clone();
                    node["node_objects"].as_array_mut().unwrap().push(object);
                }
                "unused" => {
                    let mut object = node["node_objects"][0].clone();
                    object["type_name"] = serde_json::json!("Unused");
                    node["node_objects"].as_array_mut().unwrap().push(object);
                }
                "member type" => {
                    node["node_objects"][0]["fields"][0]["data_type"] =
                        serde_json::json!({"type":"int64"})
                }
                "member nullability" => {
                    node["node_objects"][0]["fields"][0]["nullable"] = serde_json::json!(true)
                }
                "member order" => node["node_objects"][0]["fields"]
                    .as_array_mut()
                    .unwrap()
                    .swap(0, 1),
                "column name" => node["return_exprs"][0]["column"] = serde_json::json!("other"),
                "result type" => {
                    node["return_exprs"][0]["ty"]["type_name"] = serde_json::json!("Missing")
                }
                _ => unreachable!(),
            }
        }
        let error = match db
            .replay_bound_plan("main", &with_plan(&envelope, altered))
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("{label}: altered result declaration replayed"),
        };
        assert!(
            error.to_string().contains("output schema")
                || error.to_string().contains("node object declaration")
                || label == "result type"
                    && error
                        .to_string()
                        .contains("result column `person` differs from its expression type"),
            "{label}: {error}"
        );
    }
    let run = db
        .query_inspected("main", PEOPLE_QUERIES, "count_people", &ParamMap::new())
        .await
        .unwrap();
    let envelope = run.replay_envelope(PEOPLE_QUERIES, "count_people");
    let root = run.plan.plan.root();
    assert!(
        run.plan
            .plan
            .properties(root)
            .unwrap()
            .schema
            .field(0)
            .is_nullable()
    );
    let mut encoded = serde_json::to_value(run.plan).unwrap();
    encoded["body"]["plan"]["properties"][root]["schema"][0]["nullable"] = serde_json::json!(false);
    let error = match db
        .replay_bound_plan("main", &with_plan(&envelope, encoded))
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("MetadataCount accepted a different declared nullability"),
    };
    assert!(error.to_string().contains("output schema"), "{error}");
}

fn replace_saved_leaf_type(
    value: &mut Value,
    expr: &str,
    member: &str,
    name: &str,
    ty: &Value,
) -> usize {
    if value.get("expr").and_then(Value::as_str) == Some(expr)
        && value.get(member).and_then(Value::as_str) == Some(name)
    {
        assert!(value["ty"].is_object(), "the leaf has a saved type");
        value["ty"] = ty.clone();
        return 1;
    }
    match value {
        Value::Object(fields) => fields
            .values_mut()
            .map(|value| replace_saved_leaf_type(value, expr, member, name, ty))
            .sum(),
        Value::Array(values) => values
            .iter_mut()
            .map(|value| replace_saved_leaf_type(value, expr, member, name, ty))
            .sum(),
        _ => 0,
    }
}

#[tokio::test]
async fn saved_property_leaf_types_refuse_drift_before_pushdown_or_empty_input() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let queries = r#"
query pushed() {
    match { $p: Person $p.age > 35 }
    return { $p.name }
}
query no_matches() {
    match { $p: Person $p.age > 100 }
    return { $p.name }
}
query skipped() {
    match { $p: Person $p.age > 35 }
    return { $p.name }
    limit 0
}
"#;
    for (name, rows) in [("pushed", 2), ("no_matches", 0), ("skipped", 0)] {
        let run = db
            .query_inspected("main", queries, name, &ParamMap::new())
            .await
            .unwrap();
        let envelope = run.replay_envelope(queries, name);
        assert_eq!(run.result.num_rows(), rows, "{name}");
        let encoded = serde_json::to_value(&run.plan).unwrap();
        let replay = db
            .replay_bound_plan("main", &with_plan(&envelope, encoded.clone()))
            .await
            .unwrap();
        assert_eq!(rows_of(&replay.result), rows_of(&run.result), "{name}");
        for (label, ty) in [
            (
                "scalar",
                serde_json::json!({"kind":"value","scalar":"F64","list":false,"nullable":false}),
            ),
            (
                "nullability",
                serde_json::json!({"kind":"value","scalar":"I64","list":false,"nullable":true}),
            ),
        ] {
            for coherent in [false, true] {
                let mut altered = encoded.clone();
                let changed: usize = altered["body"]["plan"]["slots"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .filter(|node| node["node"] == "Scan")
                    .map(|node| {
                        let predicate = &mut node["spec"]["filter"];
                        let changed = replace_saved_leaf_type(
                            predicate,
                            "prop_access",
                            "property",
                            "age",
                            &ty,
                        );
                        if coherent && changed != 0 {
                            assert_eq!(predicate["kind"], "gq");
                            let comparison = &mut predicate["filter"];
                            assert_eq!(comparison["expr"], "binary");
                            assert_eq!(comparison["left"]["expr"], "prop_access");
                            assert_eq!(comparison["left"]["property"], "age");
                            assert_eq!(comparison["right"]["expr"], "literal");
                            match label {
                                "scalar" => comparison["right"]["ty"] = ty.clone(),
                                "nullability" => {
                                    comparison["ty"]["nullable"] = serde_json::json!(true)
                                }
                                other => panic!("unclassified corruption {other}"),
                            }
                            let expression = omnigraph_compiler::ir::IRExpr::from(
                                serde_json::from_value::<omnigraph_planner::mirror::ExprMirror>(
                                    comparison.clone(),
                                )
                                .unwrap(),
                            );
                            expression
                                .check_types()
                                .expect("coherent local types must reach the catalog check");
                        }
                        changed
                    })
                    .sum();
                assert_eq!(changed, 1, "{name}: the age predicate must reach the scan");
                let error = db
                    .replay_bound_plan("main", &with_plan(&envelope, altered))
                    .await
                    .err()
                    .unwrap_or_else(|| {
                        panic!(
                            "{name}: replay accepted forged property {label}, coherent={coherent}"
                        )
                    });
                // Acceptance refuses the forged leaf at the envelope door,
                // whether or not its local types cohere: the stored conjunct
                // is not the query's typed lowering.
                assert!(
                    matches!(&error, OmniError::Manifest(error) if error.kind == ManifestErrorKind::BadRequest),
                    "{name}/{label}, coherent={coherent}: {error}"
                );
                assert!(
                    error.to_string().contains(
                        "the saved plan is not accepted: predicate retention: the plan tests `$p.age >"
                    ) && error
                        .to_string()
                        .contains("with stored types the query does not give it"),
                    "{name}/{label}, coherent={coherent}: {error}"
                );
            }
        }
    }
}

#[tokio::test]
async fn saved_count_variable_types_refuse_drift_with_metadata_or_empty_aggregate() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let empty = r#"query empty_count() {
        match { $p: Person $p.age > 100 }
        return { count($p) as n }
    }"#;
    for (source, name, kind) in [
        (PEOPLE_QUERIES, "count_people", "MetadataCount"),
        (PEOPLE_QUERIES, "count_by_age", "Aggregate"),
        (empty, "empty_count", "Aggregate"),
    ] {
        let run = db
            .query_inspected("main", source, name, &ParamMap::new())
            .await
            .unwrap();
        let envelope = run.replay_envelope(source, name);
        if name == "empty_count" {
            assert_eq!(rows_of(&run.result), vec![serde_json::json!({"n":0})]);
        }
        let mut altered = serde_json::to_value(&run.plan).unwrap();
        let replay = db
            .replay_bound_plan("main", &with_plan(&envelope, altered.clone()))
            .await
            .unwrap();
        assert_eq!(rows_of(&replay.result), rows_of(&run.result), "{name}");
        let node = altered["body"]["plan"]["slots"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|node| node["node"] == kind)
            .unwrap_or_else(|| panic!("{name}: missing {kind}"));
        let signature = node["return_exprs"][0]["expr"]["signature"].clone();
        assert_eq!(
            replace_saved_leaf_type(
                &mut node["return_exprs"][0]["expr"]["arg"],
                "variable",
                "name",
                "p",
                &serde_json::json!({"kind":"node","type_name":"Doc"}),
            ),
            1
        );
        assert_eq!(node["return_exprs"][0]["expr"]["signature"], signature);
        let error = db
            .replay_bound_plan("main", &with_plan(&envelope, altered))
            .await
            .err()
            .unwrap_or_else(|| panic!("{name}: replay accepted a count of a different node type"));
        let text = error.to_string();
        assert!(
            text.contains("variable")
                || text.contains("binding")
                || text.contains("aggregate")
                || text.contains("argument leaf"),
            "{name}: {text}"
        );
    }
}

#[tokio::test]
async fn saved_sort_alias_type_refuses_drift_even_when_limit_skips_input() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let source = r#"query sorted() {
        match { $p: Person }
        return { $p.age as years }
        order { years desc }
        limit 0
    }"#;
    let run = db
        .query_inspected("main", source, "sorted", &ParamMap::new())
        .await
        .unwrap();
    let envelope = run.replay_envelope(source, "sorted");
    assert_eq!(run.result.num_rows(), 0);
    let mut altered = serde_json::to_value(&run.plan).unwrap();
    assert_eq!(
        db.replay_bound_plan("main", &with_plan(&envelope, altered.clone()))
            .await
            .unwrap()
            .result
            .num_rows(),
        0
    );
    let node = altered["body"]["plan"]["slots"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|node| node["node"] == "Sort")
        .expect("the declared ordering retains a Sort");
    assert_eq!(
        replace_saved_leaf_type(
            &mut node["order_by"],
            "alias_ref",
            "alias",
            "years",
            &serde_json::json!({"kind":"value","scalar":"F64","list":false,"nullable":false}),
        ),
        1
    );
    let error = db
        .replay_bound_plan("main", &with_plan(&envelope, altered))
        .await
        .err()
        .expect("a sort alias must agree with its retained return type");
    assert!(
        matches!(&error, OmniError::Manifest(error) if error.kind == ManifestErrorKind::BadRequest),
        "{error}"
    );
    assert!(
        error.to_string().contains(
            "the saved plan is not accepted: order: the final sort orders by years desc with stored types"
        ),
        "{error}"
    );
}

#[tokio::test]
async fn saved_temporal_params_keep_fresh_shape_refusals_on_empty_input() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    for (type_name, valid) in [
        (
            "[DateTime]?",
            Literal::DateTime("2024-03-04T12:34:56.000Z".into()),
        ),
        ("[Date]", Literal::Date("2024-03-04".into())),
    ] {
        for predicate in ["$p.age > 0", "$p.age > 100"] {
            let source = format!(
                "query temporal($values: {type_name}) {{ match {{ $p: Person {predicate} }} return {{ $values as values }} }}"
            );
            let params = ParamMap::from([("values".into(), Literal::List(vec![valid.clone()]))]);
            let run = db
                .query_inspected("main", &source, "temporal", &params)
                .await
                .unwrap();
            let envelope = run.replay_envelope(&source, "temporal");
            assert_eq!(
                run.result.num_rows(),
                if predicate.ends_with("100") { 0 } else { 3 }
            );
            let replay = db
                .replay_bound_plan(
                    "main",
                    &with_plan(&envelope, serde_json::to_value(&run.plan).unwrap()),
                )
                .await
                .unwrap();
            assert_eq!(rows_of(&replay.result), rows_of(&run.result));
            let invalid = Literal::List(vec![Literal::Null]);
            let fresh = db
                .query_inspected(
                    "main",
                    &source,
                    "temporal",
                    &ParamMap::from([("values".into(), invalid.clone())]),
                )
                .await
                .err()
                .expect("fresh binding refuses the invalid temporal list");
            let mut altered = run.plan;
            std::sync::Arc::make_mut(&mut altered.values.params).insert("values".into(), invalid);
            let replay = db
                .replay_bound_plan(
                    "main",
                    &with_plan(&envelope, serde_json::to_value(altered).unwrap()),
                )
                .await
                .err()
                .expect("replay must preserve the fresh temporal parameter contract");
            let expected = format!("expected {}", type_name.trim_end_matches('?'));
            for error in [fresh, replay] {
                let text = error.to_string();
                assert!(
                    text.contains("param 'values':") && text.contains(&expected),
                    "{text}"
                );
            }
        }
    }
}

#[tokio::test]
async fn saved_return_leaf_types_refuse_drift_when_limit_skips_input() {
    let dir = tempfile::tempdir().unwrap();
    let db = people(&dir).await;
    let source = r#"query returned($x: I32) {
        match { $p: Person }
        return { $x as parameter, 1 as literal }
        limit 0
    }"#;
    let params = ParamMap::from([("x".into(), Literal::Integer(1))]);
    let run = db
        .query_inspected("main", source, "returned", &params)
        .await
        .unwrap();
    let envelope = run.replay_envelope(source, "returned");
    assert_eq!(run.result.num_rows(), 0);
    let encoded = serde_json::to_value(&run.plan).unwrap();
    assert_eq!(
        db.replay_bound_plan("main", &with_plan(&envelope, encoded.clone()))
            .await
            .unwrap()
            .result
            .num_rows(),
        0
    );
    for (column, kind, original) in [("parameter", "param", "I32"), ("literal", "literal", "I64")] {
        let mut altered = encoded.clone();
        let node = altered["body"]["plan"]["slots"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|node| node["node"] == "Projection")
            .expect("the skipped return retains its declared projection");
        let projection = node["return_exprs"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|projection| projection["column"] == column)
            .unwrap();
        assert_eq!(projection["expr"]["expr"], kind);
        assert_eq!(projection["expr"]["ty"], projection["ty"]);
        assert_eq!(projection["ty"]["scalar"], original);
        let declared = projection["ty"].clone();
        projection["expr"]["ty"]["scalar"] = serde_json::json!("F64");
        assert_eq!(
            projection["ty"], declared,
            "only the expression leaf changes"
        );
        match serde_json::from_value::<omnigraph_planner::BoundPlan>(altered.clone()) {
            Err(_) => {}
            Ok(_) => {
                db.replay_bound_plan("main", &with_plan(&envelope, altered))
                    .await
                    .err()
                    .unwrap_or_else(|| panic!("{column}: a skipped return accepted a leaf type different from its result type"));
            }
        }
    }
}
