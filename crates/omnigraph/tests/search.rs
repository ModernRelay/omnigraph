#![recursion_limit = "512"]

mod helpers;

use std::env;

use arrow_array::{Array, Int64Array, StringArray};
use lance_index::is_system_index;
use serial_test::serial;

use omnigraph::Session;
use omnigraph::db::Omnigraph;
use omnigraph::loader::LoadMode;
use omnigraph_compiler::query::ast::Literal;
use omnigraph_compiler::result::QueryResult;

use helpers::*;

const SEARCH_SCHEMA: &str = include_str!("fixtures/search.pg");
const SEARCH_DATA: &str = include_str!("fixtures/search.jsonl");
const SEARCH_QUERIES: &str = include_str!("fixtures/search.gq");
const MOCK_SEARCH_SCHEMA: &str = r#"
node Doc {
    slug: String @key
    title: String @index
    embedding: Vector(4) @index
}
"#;
const MOCK_SEARCH_QUERIES: &str = r#"
query vector_search_vector($q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug, $d.title }
    order { nearest($d.embedding, $q) }
    limit 3
}

query vector_search_string($q: String) {
    match { $d: Doc }
    return { $d.slug, $d.title }
    order { nearest($d.embedding, $q) }
    limit 3
}

query vector_search_literal() {
    match { $d: Doc }
    return { $d.slug, $d.title }
    order { nearest($d.embedding, "alpha") }
    limit 3
}

query hybrid_search_vector($vq: Vector(4), $tq: String) {
    match { $d: Doc }
    return { $d.slug, $d.title }
    order { rrf(nearest($d.embedding, $vq), bm25($d.title, $tq)) }
    limit 3
}

query hybrid_search_string($vq: String, $tq: String) {
    match { $d: Doc }
    return { $d.slug, $d.title }
    order { rrf(nearest($d.embedding, $vq), bm25($d.title, $tq)) }
    limit 3
}
"#;
// Same shape as MOCK_SEARCH_SCHEMA but the vector records the model that
// produced its stored vectors, opting into the query-time same-space check.
const MODEL_RECORDED_SCHEMA: &str = r#"
node Doc {
    slug: String @key
    title: String @index
    embedding: Vector(4) @embed("title", model="test-model-a") @index
}
"#;
const SEARCH_MUTATIONS: &str = r#"
query insert_doc($slug: String, $title: String, $body: String, $embedding: Vector(4)) {
    insert Doc {
        slug: $slug,
        title: $title,
        body: $body,
        embedding: $embedding
    }
}
"#;

// A deliberately reverse-loaded edge table over a trivially ranked vector
// corpus.  The source search order is rank-1, rank-2, rank-3, while physical
// edge scan order starts at rank-3.  rank-1 has two parallel edges so the RRF
// assertion also catches row loss/duplication within one fused entity rank.
const RANKED_EDGE_SCHEMA: &str = r#"
node RankedDoc {
    slug: String @key
    embedding: Vector(4)
}

edge RankedLink: RankedDoc -> RankedDoc {
    label: String
}
"#;

const RANKED_EDGE_DATA: &str = r#"{"type":"RankedDoc","data":{"slug":"rank-1","embedding":[0.0,0.0,0.0,0.0]}}
{"type":"RankedDoc","data":{"slug":"rank-2","embedding":[1.0,0.0,0.0,0.0]}}
{"type":"RankedDoc","data":{"slug":"rank-3","embedding":[2.0,0.0,0.0,0.0]}}
{"type":"RankedDoc","data":{"slug":"sink","embedding":[9.0,0.0,0.0,0.0]}}
{"edge":"RankedLink","id":"edge-c","from":"rank-3","to":"sink","data":{"label":"C"}}
{"edge":"RankedLink","id":"edge-b","from":"rank-2","to":"sink","data":{"label":"B"}}
{"edge":"RankedLink","id":"edge-a2","from":"rank-1","to":"sink","data":{"label":"A2"}}
{"edge":"RankedLink","id":"edge-a1","from":"rank-1","to":"sink","data":{"label":"A1"}}
{"edge":"RankedLink","id":"edge-d","from":"sink","to":"rank-3","data":{"label":"D"}}"#;

const RANKED_EDGE_QUERIES: &str = r#"
query nearest_edges($q: Vector(4)) {
    match {
        $d: RankedDoc
        $d $w:rankedLink $target
    }
    return { $d.slug, $w.label }
    order { nearest($d.embedding, $q) }
    limit 4
}

query rrf_edges($q1: Vector(4), $q2: Vector(4)) {
    match {
        $d: RankedDoc
        $d $w:rankedLink $target
    }
    return { $d.slug, $w.label }
    order { rrf(nearest($d.embedding, $q1), nearest($d.embedding, $q2)) }
    limit 4
}

query nearest_hops($q: Vector(4)) {
    match {
        $d: RankedDoc
        $d rankedLink{1,2} $target
    }
    return { $d.slug, $target.slug }
    order { nearest($d.embedding, $q) }
    limit 2
}
"#;

/// Issue #563 mechanism fixture (symptom twin: `tests/integration/repro_issue_563.rs`): every
/// chunk matches, but only chunks 8..=11, mid score order, have an edge, so a
/// BM25 scan capped near `limit` could not fill the join.
const UNDERFILL_SCHEMA: &str = r#"
node Chunk {
    slug: String @key
    text: String @index
}

node Artifact {
    slug: String @key
}

edge ChunkOfArtifact: Chunk -> Artifact {
    label: String
}
"#;

const UNDERFILL_AGG_QUERY: &str = r#"
query recall_count($q: String) {
    match {
        $c: Chunk
        search($c.text, $q)
    }
    return { count($c) as total }
    order { bm25($c.text, $q) }
    limit 2
}
"#;

const UNDERFILL_RRF_QUERY: &str = r#"
query recall_rrf($q: String) {
    match {
        $c: Chunk
        $c chunkOfArtifact $a
        search($c.text, $q)
    }
    return { $c.slug, $a.slug }
    order { rrf(bm25($c.text, $q), bm25($c.text, $q)) }
    limit 2
}
"#;

const UNDERFILL_CHUNKS: usize = 20;
const UNDERFILL_LINKED: std::ops::RangeInclusive<usize> = 8..=11;

fn underfill_seed_data() -> String {
    let mut rows = vec![r#"{"type":"Artifact","data":{"slug":"art-0"}}"#.to_string()];
    for chunk in 0..UNDERFILL_CHUNKS {
        // Vary term frequency so the corpus has a real BM25 order rather than
        // a tie the engine could resolve arbitrarily.
        let needle = vec!["needle"; UNDERFILL_CHUNKS - chunk].join(" ");
        rows.push(format!(
            r#"{{"type":"Chunk","data":{{"slug":"chunk-{chunk:02}","text":"{needle} filler"}}}}"#
        ));
    }
    for chunk in UNDERFILL_LINKED {
        rows.push(format!(
            r#"{{"edge":"ChunkOfArtifact","id":"e-{chunk:02}","from":"chunk-{chunk:02}","to":"art-0","data":{{"label":"of"}}}}"#
        ));
    }
    rows.join("\n")
}

async fn init_search_db(dir: &tempfile::TempDir) -> Session {
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, SEARCH_SCHEMA).await.unwrap());
    db.load_jsonl(SEARCH_DATA, LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    db
}

async fn init_ranked_edge_db(dir: &tempfile::TempDir) -> Session {
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, RANKED_EDGE_SCHEMA).await.unwrap());
    db.load_jsonl(RANKED_EDGE_DATA, LoadMode::Overwrite)
        .await
        .unwrap();
    db
}

async fn init_mock_embedding_search_db(dir: &tempfile::TempDir) -> Session {
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, MOCK_SEARCH_SCHEMA).await.unwrap());
    db.load_jsonl(&mock_embedding_seed_data(), LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    db
}

async fn init_model_recorded_search_db(dir: &tempfile::TempDir) -> Session {
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, MODEL_RECORDED_SCHEMA).await.unwrap());
    db.load_jsonl(&mock_embedding_seed_data(), LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    db
}

fn mock_embedding_seed_data() -> String {
    [
        ("alpha-doc", "alpha guide", mock_embedding("alpha", 4)),
        ("beta-doc", "beta guide", mock_embedding("beta", 4)),
        ("gamma-doc", "gamma handbook", mock_embedding("gamma", 4)),
    ]
    .into_iter()
    .map(|(slug, title, embedding)| {
        format!(
            r#"{{"type":"Doc","data":{{"slug":"{}","title":"{}","embedding":[{}]}}}}"#,
            slug,
            title,
            format_vector(&embedding)
        )
    })
    .collect::<Vec<_>>()
    .join("\n")
}

fn format_vector(values: &[f32]) -> String {
    values
        .iter()
        .map(|value| format!("{:.8}", value))
        .collect::<Vec<_>>()
        .join(", ")
}

fn mock_embedding(input: &str, dim: usize) -> Vec<f32> {
    let mut seed = fnv1a64(input.as_bytes());
    let mut out = Vec::with_capacity(dim);
    for _ in 0..dim {
        seed = xorshift64(seed);
        let ratio = (seed as f64 / u64::MAX as f64) as f32;
        out.push((ratio * 2.0) - 1.0);
    }
    normalize_vector(out)
}

fn normalize_vector(mut values: Vec<f32>) -> Vec<f32> {
    let norm = values
        .iter()
        .map(|value| (*value as f64) * (*value as f64))
        .sum::<f64>()
        .sqrt() as f32;
    if norm > f32::EPSILON {
        for value in &mut values {
            *value /= norm;
        }
    }
    values
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = 14695981039346656037u64;
    for byte in bytes {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(1099511628211u64);
    }
    hash
}

fn xorshift64(mut x: u64) -> u64 {
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    x
}

fn result_slugs(result: &QueryResult) -> Vec<String> {
    let batch = result.concat_batches().unwrap();
    let slugs = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (0..slugs.len())
        .map(|index| slugs.value(index).to_string())
        .collect()
}

fn first_two_strings(result: &QueryResult) -> Vec<(String, String)> {
    let batch = result.concat_batches().unwrap();
    let first = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let second = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (0..batch.num_rows())
        .map(|row| (first.value(row).to_string(), second.value(row).to_string()))
        .collect()
}

/// The user indexes on `node:Doc` that hold postings. A full-text declaration
/// (an untrained segment, an empty fragment bitmap) holds none.
async fn doc_user_index_count(db: &Omnigraph) -> usize {
    let ds = snapshot_main(db)
        .await
        .unwrap()
        .open_dataset("node:Doc")
        .await
        .unwrap();
    ds.load_indices()
        .await
        .unwrap()
        .iter()
        .filter(|idx| {
            !is_system_index(idx)
                && idx
                    .fragment_bitmap
                    .as_ref()
                    .is_none_or(|bitmap| !bitmap.is_empty())
        })
        .count()
}

/// RFC-022 data writes publish only their exact table effects. Declared FTS
/// and vector indexes may therefore still be pending immediately after load;
/// both retrieval modes (and their RRF composition) must remain logically
/// correct through Lance's flat-search paths.
#[tokio::test]
#[serial]
async fn deferred_indexes_do_not_block_hybrid_reads() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, MOCK_SEARCH_SCHEMA).await.unwrap());
    db.load_jsonl(&mock_embedding_seed_data(), LoadMode::Overwrite)
        .await
        .unwrap();

    assert_eq!(
        doc_user_index_count(&db).await,
        0,
        "load must leave declared physical indexes to the reconciler"
    );
    let result = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "hybrid_search_vector",
        &vector_and_string_params("$vq", &mock_embedding("alpha", 4), "$tq", "alpha"),
    )
    .await
    .expect("pending FTS/vector indexes must degrade to flat search");
    assert_eq!(result_slugs(&result)[0], "alpha-doc");
}

struct EnvGuard {
    saved: Vec<(&'static str, Option<String>)>,
}

impl EnvGuard {
    fn set(vars: &[(&'static str, Option<&str>)]) -> Self {
        let saved = vars
            .iter()
            .map(|(name, _)| (*name, env::var(name).ok()))
            .collect::<Vec<_>>();
        for (name, value) in vars {
            unsafe {
                match value {
                    Some(value) => env::set_var(name, value),
                    None => env::remove_var(name),
                }
            }
        }
        Self { saved }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (name, value) in self.saved.drain(..) {
            unsafe {
                match value {
                    Some(value) => env::set_var(name, value),
                    None => env::remove_var(name),
                }
            }
        }
    }
}

// ─── Vector search (nearest) ────────────────────────────────────────────────

/// The #567 fixture shared by the `issue_567_*` probe-ladder tests: 20,000
/// docs on a line, `keep` on the last thousand, 3,000 deleted rows,
/// and an IVF_FLAT index with evenly spaced centroids.
#[cfg(feature = "failpoints")]
const ISSUE_567_ROWS: usize = 20_000;
#[cfg(feature = "failpoints")]
const ISSUE_567_DELETED: usize = 3_000;
#[cfg(feature = "failpoints")]
const ISSUE_567_EDGE_DOCS: usize = 5;
/// The five rows admitted by either the `Far` edges or `far: true`.
#[cfg(feature = "failpoints")]
const ISSUE_567_FAR_DOCS: [usize; 5] = [0, 2_000, 4_000, 6_000, 15_000];
/// Far from the low-numbered admitted rows, so id order differs from distance
/// order and an initial probe of nearby partitions can miss admitted rows.
#[cfg(feature = "failpoints")]
const ISSUE_567_FAR_QUERY: [f32; 4] = [13_300.0, 0.0, 0.0, 0.0];
#[cfg(feature = "failpoints")]
const ISSUE_567_QUERIES: &str = r#"
query filtered_nearest($q: Vector(4)) {
    match { $d: Doc { keep: true } }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 10
}

query rrf_all($q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug }
    order { rrf(nearest($d.embedding, $q), nearest($d.embedding, $q)) }
    limit 17000
}

query nearest_friends($q: Vector(4)) {
    match {
        $d: Doc
        $d knows $t
    }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 10
}

query nearest_all($q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 10
}

query rrf_keep($q: Vector(4)) {
    match { $d: Doc { keep: true } }
    return { $d.slug }
    order { rrf(nearest($d.embedding, $q), nearest($d.embedding, $q)) }
    limit 10
}

query nearest_far_friends($q: Vector(4)) {
    match {
        $d: Doc
        $d far $t
    }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 10
}

query nearest_far_flag($q: Vector(4)) {
    match { $d: Doc { far: true } }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 10
}

query nearest_all_17000($q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 17000
}
"#;

/// Replaces the vector index on `column` of `table_key` with one built from
/// `params` directly on the Lance dataset (an index the engine does not build
/// itself), on the pin restored onto the linear HEAD, and publishes that head
/// through the failpoint hook without an index rebuild.
#[cfg(feature = "failpoints")]
async fn publish_foreign_vector_index(
    db: &Session,
    uri: &str,
    table_key: &str,
    column: &str,
    params: &lance::index::vector::VectorIndexParams,
) {
    use lance::index::DatasetIndexExt;
    helpers::forge_linear_head_from_pin(db, "main", table_key, 0).await;
    let table_path = db
        .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset(table_key)
        .unwrap()
        .dataset_path
        .clone();
    let table_uri = format!("{}/{}", uri.trim_end_matches('/'), table_path);
    // forbidden-api-allow: test builds a foreign vector index directly on the Lance dataset.
    let mut ds = lance::Dataset::open(&table_uri).await.unwrap();
    ds.create_index(
        &[column],
        lance_index::IndexType::Vector,
        Some(format!("{column}_idx")),
        params,
        true,
    )
    .await
    .unwrap();
    db.failpoint_publish_table_head_without_index_rebuild_for_test("main", table_key, None)
        .await
        .unwrap();
}

/// An IVF index on fixed centroids (the engine builds one-partition
/// flat ones), built on the `node:Doc` pin restored onto the linear HEAD and
/// published through the failpoint hook; a delete then tombstones rows under it.
#[cfg(feature = "failpoints")]
async fn issue_567_partitioned_docs(uri: &str, partitions: usize) -> Session {
    let mut lines = (0..ISSUE_567_ROWS)
        .map(|row| {
            let keep = row >= 19_000;
            let drop = (16_000..19_000).contains(&row);
            let far = ISSUE_567_FAR_DOCS.contains(&row);
            format!(
                r#"{{"type":"Doc","data":{{"slug":"n{row:05}","keep":{keep},"drop":{drop},"far":{far},"embedding":[{row}.0,0.0,0.0,0.0]}}}}"#
            )
        })
        .collect::<Vec<_>>();
    for row in 0..ISSUE_567_EDGE_DOCS {
        lines.push(format!(
            r#"{{"edge":"Knows","id":"e{row:05}","from":"n{row:05}","to":"n{next:05}","data":{{}}}}"#,
            next = row + 1
        ));
    }
    for row in ISSUE_567_FAR_DOCS {
        lines.push(format!(
            r#"{{"edge":"Far","id":"f{row:05}","from":"n{row:05}","to":"n{next:05}","data":{{}}}}"#,
            next = row + 1
        ));
    }
    let seed = lines.join("\n");
    let schema = r#"
node Doc {
    slug: String @key
    keep: Bool @index
    drop: Bool @index
    far: Bool @index
    embedding: Vector(4) @index
}

edge Knows: Doc -> Doc {
}

edge Far: Doc -> Doc {
}
"#;
    let delete_query = r#"
query delete_middle() {
    delete Doc where drop = true
}
"#;
    let db = session(Omnigraph::init(uri, schema).await.unwrap());
    db.load_jsonl(&seed, LoadMode::Overwrite).await.unwrap();
    db.ensure_indices_as(None).await.unwrap();
    let step = ISSUE_567_ROWS as f32 / partitions as f32;
    let mut values = Vec::with_capacity(partitions * 4);
    for partition in 0..partitions {
        values.extend([step * (partition as f32 + 0.5), 0.0, 0.0, 0.0]);
    }
    let centroids = arrow_array::FixedSizeListArray::try_new(
        std::sync::Arc::new(arrow_schema::Field::new(
            "item",
            arrow_schema::DataType::Float32,
            true,
        )),
        4,
        std::sync::Arc::new(arrow_array::Float32Array::from(values)),
        None,
    )
    .unwrap();
    let ivf = lance_index::vector::ivf::IvfBuildParams::try_with_centroids(
        partitions,
        std::sync::Arc::new(centroids),
    )
    .unwrap();
    publish_foreign_vector_index(
        &db,
        uri,
        "node:Doc",
        "embedding",
        &lance::index::vector::VectorIndexParams::with_ivf_flat_params(
            lance_linalg::distance::MetricType::L2,
            ivf,
        ),
    )
    .await;
    // The delete leaves the partitioned index with tombstoned rows: the
    // underfilled partitions the ladder and rescan cases exercise.
    let deleted = mutate_main(&db, delete_query, "delete_middle", &params(&[]))
        .await
        .unwrap();
    assert_eq!(deleted.affected_nodes, ISSUE_567_DELETED);
    db
}

/// The engine's maximum-only IVF guard must not lower the requested candidate
/// count. Under a pushed prefilter and `ann_nprobes = 1` the capped
/// scan is short of `k` and the scan-site ladder widens it until `limit` fills.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_bounded_nearest_and_rrf_retry_after_partitioned_ivf_underfill() {
    const ROWS: usize = ISSUE_567_ROWS;
    let queries = ISSUE_567_QUERIES;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = issue_567_partitioned_docs(uri, 4).await;
    let db = with_setting(&db, "ann_nprobes", "1");

    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    let probes = QueryIoProbes::default();
    let run = with_query_io_probes(probes.clone(), async {
        db.query_inspected(
            omnigraph::db::ReadTarget::branch("main"),
            queries,
            "filtered_nearest",
            &vector_param("$q", &[0.0, 0.0, 0.0, 0.0]),
        )
        .await
    })
    .await
    .unwrap();

    let report = serde_json::to_value(&run.report).unwrap();
    let metrics = report["ann_metrics"].as_array().unwrap();
    let profile = run.profile().unwrap().concat_batches().unwrap();
    let nodes = profile["node"]
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let details = profile["detail"]
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let profiled: Vec<serde_json::Value> = (0..profile.num_rows())
        .filter(|row| nodes.value(*row) == "ann_metrics")
        .map(|row| serde_json::from_str(details.value(row)).unwrap())
        .collect();
    assert_eq!(
        &profiled, metrics,
        "profile carries the same native attempt diagnostics"
    );
    let result = run.result;
    assert_eq!(result.num_rows(), 10);
    let rescans = probes
        .ann_rescans
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        rescans >= 1,
        "a prefiltered scan capped at 1 partition is short of k and must climb; got {rescans}"
    );
    assert_eq!(
        probes
            .ann_flat_rescans
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the cap, not a `+inf` row, left the scan short: the widening is the ladder's, not the flat rescan"
    );
    let rungs = probes.ann_rung_partitions_searched.lock().unwrap().clone();
    assert_eq!(
        rungs.len() as u64,
        rescans + 1,
        "one rung per scan: {rungs:?}"
    );
    assert_rungs_climb(&rungs, 1, "filtered_nearest");
    assert_eq!(
        metrics.len(),
        rungs.len(),
        "every native retry has its own diagnostics"
    );
    let decision = report["search"]
        .as_array()
        .unwrap()
        .iter()
        .find(|decision| decision["decision"] == "probes")
        .unwrap();
    assert_eq!(
        metrics.len(),
        decision["attempts"].as_array().unwrap().len()
    );
    for (attempt, (metrics, searched)) in metrics.iter().zip(&rungs).enumerate() {
        assert_eq!(metrics["id"], decision["id"]);
        assert_eq!(metrics["rung"], 0);
        assert_eq!(metrics["attempt"], attempt);
        assert_eq!(metrics["counts"]["partitions_searched"], *searched);
        let times = metrics["cumulative_times_ns"].as_object().unwrap();
        for stage in ["index_partition_load_time", "index_search_time"] {
            assert!(
                times[stage].as_u64().is_some(),
                "native stage is recorded, without a wall-time assertion"
            );
        }
        assert!(times.len() <= 12, "only curated native stages are reported");
        assert!(metrics["counts"].as_object().unwrap().len() <= 6);
    }
    assert_eq!(
        probes
            .ann_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        10,
        "the last rung fills k"
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "a full scan that fills limit never enters the overfetch loop"
    );
    assert_eq!(
        result_slugs(&result),
        (19_000..19_010)
            .map(|row| format!("n{row:05}"))
            .collect::<Vec<_>>()
    );

    let rrf_keep_probes = QueryIoProbes::default();
    let rrf_keep_run = with_query_io_probes(rrf_keep_probes.clone(), async {
        db.query_inspected(
            omnigraph::db::ReadTarget::branch("main"),
            queries,
            "rrf_keep",
            &vector_param("$q", &[0.0, 0.0, 0.0, 0.0]),
        )
        .await
    })
    .await
    .unwrap();
    let rrf_report = serde_json::to_value(&rrf_keep_run.report).unwrap();
    let rrf_keep = rrf_keep_run.result;
    assert_eq!(rrf_keep.num_rows(), 10);
    assert_eq!(
        result_slugs(&rrf_keep),
        (19_000..19_010)
            .map(|row| format!("n{row:05}"))
            .collect::<Vec<_>>()
    );
    let keep_rescans = rrf_keep_probes
        .ann_rescans
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        keep_rescans >= 2,
        "both prefiltered nearest arms are short under cap 1 and must climb independently; got {keep_rescans}"
    );
    let keep_rungs = rrf_keep_probes
        .ann_rung_partitions_searched
        .lock()
        .unwrap()
        .clone();
    assert_eq!(
        keep_rungs.len() as u64,
        keep_rescans + 2,
        "one rung per scan: {keep_rungs:?}"
    );
    assert_rungs_climb(&keep_rungs, 2, "rrf_keep");
    let rrf_metrics = rrf_report["ann_metrics"].as_array().unwrap();
    assert_eq!(rrf_metrics.len(), keep_rungs.len());
    let arms: std::collections::BTreeSet<u64> = rrf_metrics
        .iter()
        .map(|metrics| metrics["id"].as_u64().unwrap())
        .collect();
    assert_eq!(arms.len(), 2, "each RRF arm retains its own diagnostics");
    for id in arms {
        for (attempt, metrics) in rrf_metrics
            .iter()
            .filter(|metrics| metrics["id"] == id)
            .enumerate()
        {
            assert_eq!(metrics["rung"], 0);
            assert_eq!(
                metrics["attempt"], attempt,
                "each arm starts its own probe ladder"
            );
        }
    }

    let rrf_probes = QueryIoProbes::default();
    let rrf = with_query_io_probes(rrf_probes.clone(), async {
        query_main(
            &db,
            queries,
            "rrf_all",
            &vector_param("$q", &[0.0, 0.0, 0.0, 0.0]),
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!(
        rrf.num_rows(),
        ROWS - ISSUE_567_DELETED,
        "RRF retries must preserve every available candidate"
    );
    let arm_rescans = rrf_probes
        .ann_rescans
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        arm_rescans >= 2,
        "both short unfiltered nearest arms must rescan independently at the scan site; got {arm_rescans}"
    );
    let rungs = rrf_probes
        .ann_rung_partitions_searched
        .lock()
        .unwrap()
        .clone();
    assert_eq!(
        rungs.len() as u64,
        arm_rescans + 2,
        "one rung per scan: {rungs:?}"
    );
    assert_rungs_climb(&rungs, 2, "rrf_all");
}

/// Asserts `rungs` (the `ann_rung_partitions_searched` probe) forms exactly
/// `ladders` strictly increasing runs: a new ladder starts wherever the
/// searched-partition count does not grow.
#[cfg(feature = "failpoints")]
fn assert_rungs_climb(rungs: &[u64], ladders: usize, context: &str) {
    let runs = 1 + rungs.windows(2).filter(|pair| pair[1] <= pair[0]).count();
    assert_eq!(
        runs, ladders,
        "{context}: rungs {rungs:?} must form {ladders} strictly increasing ladder(s)"
    );
}

/// Follow-up to #591 (issue #567): a standalone `nearest` whose `limit`
/// equals the corpus, under `ann_nprobes = 1`. The ladder climbs
/// until every ranked partition is read and the answer is the whole corpus.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_unfiltered_nearest_climbs_the_ladder_to_the_whole_corpus() {
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = issue_567_partitioned_docs(uri, 4).await;
    let db = with_setting(&db, "ann_nprobes", "1");

    let probes = QueryIoProbes::default();
    let result = with_query_io_probes(probes.clone(), async {
        query_main(
            &db,
            ISSUE_567_QUERIES,
            "nearest_all_17000",
            &vector_param("$q", &[0.0, 0.0, 0.0, 0.0]),
        )
        .await
    })
    .await
    .unwrap();

    assert_eq!(
        result.num_rows(),
        ISSUE_567_ROWS - ISSUE_567_DELETED,
        "the ladder must end with every row of the corpus"
    );
    let rescans = probes
        .ann_rescans
        .load(std::sync::atomic::Ordering::Relaxed);
    let rungs = probes.ann_rung_partitions_searched.lock().unwrap().clone();
    let ranked = probes
        .ann_partitions_ranked
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        rescans >= 1,
        "a cap of one on the multi-partition fixture must climb; rungs {rungs:?}, ranked {ranked}"
    );
    assert_eq!(
        rungs.len() as u64,
        rescans + 1,
        "one rung per scan: {rungs:?}"
    );
    assert_rungs_climb(&rungs, 1, "nearest_all_17000");
    assert_eq!(
        rungs.last().copied(),
        Some(ranked),
        "the last rung read every ranked partition: rungs {rungs:?}"
    );
    assert!(
        result.ranking().unwrap().exhaustive,
        "the last attempt searched every partition of the IVF_FLAT index"
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the last scan was short of k with the corpus exhausted; no overfetch can help"
    );
}

/// Follow-up to #591 (issue #567): the probe cap is for the UNFILTERED scan.
/// A plain `nearest` under `ann_nprobes = 1` fills `limit` in one
/// scan, so the ladder never fires.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_unfiltered_nearest_keeps_the_probe_cap() {
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = issue_567_partitioned_docs(uri, 4).await;
    let db = with_setting(&db, "ann_nprobes", "1");

    let probes = QueryIoProbes::default();
    let result = with_query_io_probes(probes.clone(), async {
        query_main(
            &db,
            ISSUE_567_QUERIES,
            "nearest_all",
            &vector_param("$q", &[0.0, 0.0, 0.0, 0.0]),
        )
        .await
    })
    .await
    .unwrap();

    assert_eq!(
        result_slugs(&result),
        (0..10).map(|row| format!("n{row:05}")).collect::<Vec<_>>(),
        "the ten nearest docs, from the one partition nearest the query"
    );
    assert!(
        !result.ranking().unwrap().exhaustive,
        "three partitions went unsearched, so a nearer row may exist"
    );
    assert_eq!(
        probes
            .ann_max_nprobes
            .load(std::sync::atomic::Ordering::Relaxed),
        1,
        "an unfiltered scan runs under the configured cap"
    );
    assert_eq!(
        probes
            .ann_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        10,
        "one partition fills k"
    );
    assert_eq!(
        probes
            .ann_rescans
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "a full capped scan never climbs the ladder"
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

/// `ann_nprobes = 0` searches every partition. The nearest doc is alone in the
/// partition whose centroid is farthest from the query, and every other
/// partition holds docs, so a search that stops at the first partitions that
/// fill `limit` returns a full page without it. Four docs tie behind it, more
/// than one row past `limit 2`, so that search widens its fetch once over the
/// same index and the smallest id takes the place.
///
/// Rust test: no `.gqt` fixture trains an IVF index of several partitions.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn nearest_without_a_probe_cap_searches_every_partition() {
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};

    const PARTITIONS: usize = 64;
    const QUERIES: &str = r#"
query plain($q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 10
}

query tied($q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 2
}

query fused($q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug }
    order { rrf(nearest($d.embedding, $q), nearest($d.embedding, $q)) }
    limit 10
}
"#;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(
        Omnigraph::init(
            uri,
            "node Doc {\n    slug: String @key\n    embedding: Vector(4) @index\n}\n",
        )
        .await
        .unwrap(),
    );
    // Every centroid but the last is at distance 1 from the query and its docs
    // at distance 10 and beyond; the last is at distance 3, its doc at 2.
    let ring = |partition: usize| {
        let angle = std::f32::consts::TAU * partition as f32 / (PARTITIONS - 1) as f32;
        [angle.cos(), angle.sin()]
    };
    let mut lines = vec![
        r#"{"type":"Doc","data":{"slug":"nearest","embedding":[0.0,0.0,0.0,2.0]}}"#.to_string(),
    ];
    for slug in ["tie_d", "tie_b", "tie_a", "tie_c"] {
        lines.push(format!(
            r#"{{"type":"Doc","data":{{"slug":"{slug}","embedding":[0.0,0.0,0.0,-4.0]}}}}"#
        ));
    }
    let mut centroids = Vec::with_capacity(PARTITIONS * 4);
    for partition in 0..PARTITIONS - 1 {
        let [x, y] = ring(partition);
        centroids.extend([x, y, 0.0, 0.0]);
        for copy in 0..4 {
            let radius = 10.0 + copy as f32 + partition as f32 / 100.0;
            lines.push(format!(
                r#"{{"type":"Doc","data":{{"slug":"p{partition:02}_{copy}","embedding":[{},{},0.0,0.0]}}}}"#,
                x * radius,
                y * radius
            ));
        }
    }
    centroids.extend([0.0, 0.0, 0.0, 3.0]);
    db.load_jsonl(&lines.join("\n"), LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    let centroids = arrow_array::FixedSizeListArray::try_new(
        std::sync::Arc::new(arrow_schema::Field::new(
            "item",
            arrow_schema::DataType::Float32,
            true,
        )),
        4,
        std::sync::Arc::new(arrow_array::Float32Array::from(centroids)),
        None,
    )
    .unwrap();
    publish_foreign_vector_index(
        &db,
        uri,
        "node:Doc",
        "embedding",
        &lance::index::vector::VectorIndexParams::with_ivf_flat_params(
            lance_linalg::distance::MetricType::L2,
            lance_index::vector::ivf::IvfBuildParams::try_with_centroids(
                PARTITIONS,
                std::sync::Arc::new(centroids),
            )
            .unwrap(),
        ),
    )
    .await;

    for (nprobes, name, scans) in [
        ("0", "plain", 1),
        ("0", "fused", 2),
        ("0", "tied", 2),
        ("20", "plain", 1),
    ] {
        let session = with_setting(&db, "ann_nprobes", nprobes);
        let probes = QueryIoProbes::default();
        let result = with_query_io_probes(probes.clone(), async {
            query_main(
                &session,
                QUERIES,
                name,
                &vector_param("$q", &[0.0, 0.0, 0.0, 0.0]),
            )
            .await
        })
        .await
        .unwrap();
        let slugs = result_slugs(&result);
        let searched = probes.ann_rung_partitions_searched.lock().unwrap().clone();
        let context = format!("ann_nprobes = {nprobes}, {name}: searched {searched:?}, {slugs:?}");
        if name == "tied" {
            assert_eq!(slugs, ["nearest", "tie_a"], "{context}");
        } else {
            assert_eq!(slugs.len(), 10, "{context}");
        }
        let uncapped = nprobes == "0";
        assert_eq!(slugs[0] == "nearest", uncapped, "{context}");
        assert_eq!(result.ranking().unwrap().exhaustive, uncapped, "{context}");
        let partitions = if uncapped { PARTITIONS as u64 } else { 20 };
        assert_eq!(searched, vec![partitions; scans], "{context}");
        assert_eq!(
            probes
                .ann_rescans
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "{context}"
        );
    }
}

/// Follow-up to #591 (issue #567): the gate's `id IN` list admits fewer rows
/// than `k`, so the engine answers from ONE flat exact kNN over the admitted
/// rows (`use_index(false)`) instead of the IVF plan.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_ladder_stops_when_the_prefilter_admits_fewer_rows_than_k() {
    use omnigraph::instrumentation::{QueryIoProbes, RrfGatePlan, with_query_io_probes};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = issue_567_partitioned_docs(uri, 4).await;

    let probes = QueryIoProbes::default();
    let result = with_query_io_probes(probes.clone(), async {
        query_main(
            &db,
            ISSUE_567_QUERIES,
            "nearest_friends",
            &vector_param("$q", &[0.0, 0.0, 0.0, 0.0]),
        )
        .await
    })
    .await
    .unwrap();

    let verdicts = probes.ann_prefilter_verdicts.lock().unwrap().clone();
    assert_eq!(verdicts.len(), 1, "one standalone nearest, one verdict");
    assert_eq!(verdicts[0].plan, RrfGatePlan::Prefilter);
    assert_eq!(verdicts[0].eligible, Some(ISSUE_567_EDGE_DOCS as u64));
    assert_eq!(
        result_slugs(&result),
        (0..ISSUE_567_EDGE_DOCS)
            .map(|row| format!("n{row:05}"))
            .collect::<Vec<_>>(),
        "every edge-bearing doc, nothing else, in distance order"
    );
    assert!(
        result.ranking().unwrap().exhaustive,
        "the flat scan scored every admitted row"
    );
    assert_eq!(
        probes
            .ann_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        ISSUE_567_EDGE_DOCS as u64,
        "the scan returned every admitted row"
    );
    assert_eq!(
        probes
            .ann_max_nprobes
            .load(std::sync::atomic::Ordering::Relaxed),
        20,
        "the default cap rides along; the flat scan reads no partition, so it never binds"
    );
    assert!(
        probes
            .ann_rung_partitions_searched
            .lock()
            .unwrap()
            .is_empty(),
        "an eligible set at most k long is scanned flat: no IVF rung reports partition counters"
    );
    assert_eq!(
        probes
            .ann_rescans
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the flat scan holds every row the prefilter admits in order; no rescan may run"
    );
    assert_eq!(
        probes
            .ann_flat_rescans
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the scan ran flat from the start, which is not a rescan"
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the scan was short of k, so asking for more candidates cannot help"
    );
}

/// Follow-up to #591 (issue #567), the order defect: a prefilter admitting at
/// most `k` rows split across partitions. Both routes to the flat exact kNN
/// return the exact filtered kNN, in order.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_flat_scan_returns_the_admitted_rows_in_nearest_order() {
    use omnigraph::instrumentation::{QueryIoProbes, RrfGatePlan, with_query_io_probes};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("four.omni");
    let db = issue_567_partitioned_docs(uri.to_str().unwrap(), 4).await;
    let q = vector_param("$q", &ISSUE_567_FAR_QUERY);
    let mut expected = ISSUE_567_FAR_DOCS
        .iter()
        .map(|&row| {
            (
                (row as f32 - ISSUE_567_FAR_QUERY[0]).powi(2),
                format!("n{row:05}"),
            )
        })
        .collect::<Vec<_>>();
    expected.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let expected = expected
        .into_iter()
        .map(|(_, slug)| slug)
        .collect::<Vec<_>>();
    assert_ne!(
        expected,
        {
            let mut by_id = expected.clone();
            by_id.sort();
            by_id
        },
        "the fixture must make distance order differ from id order"
    );

    let probes = QueryIoProbes::default();
    let gated = with_query_io_probes(probes.clone(), async {
        query_main(&db, ISSUE_567_QUERIES, "nearest_far_friends", &q).await
    })
    .await
    .unwrap();
    let verdicts = probes.ann_prefilter_verdicts.lock().unwrap().clone();
    assert_eq!(verdicts.len(), 1);
    assert_eq!(verdicts[0].plan, RrfGatePlan::Prefilter);
    assert_eq!(verdicts[0].eligible, Some(ISSUE_567_FAR_DOCS.len() as u64));
    assert_eq!(
        result_slugs(&gated),
        expected,
        "the gate's admitted rows come back in exact nearest order"
    );
    assert_eq!(
        probes
            .ann_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        ISSUE_567_FAR_DOCS.len() as u64
    );
    assert!(
        probes
            .ann_rung_partitions_searched
            .lock()
            .unwrap()
            .is_empty(),
        "a list at most k long is scanned flat from the start"
    );
    assert_eq!(
        probes
            .ann_rescans
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    assert_eq!(
        probes
            .ann_flat_rescans
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "an exhausted scan never enters the overfetch loop"
    );

    // Lance 15 probes all four partitions directly. With 32, the distant
    // admitted rows lie outside the initial probe, so Lance returns them at
    // +inf and the engine must rescan flat to order them.
    let wide_uri = dir.path().join("wide.omni");
    let wide = issue_567_partitioned_docs(wide_uri.to_str().unwrap(), 32).await;
    for (db, partitions, initial_probes, flat_rescans) in
        [(&db, 4, 4..=4, 0), (&wide, 32, 1..=31, 1)]
    {
        let probes = QueryIoProbes::default();
        let flagged = with_query_io_probes(probes.clone(), async {
            query_main(db, ISSUE_567_QUERIES, "nearest_far_flag", &q).await
        })
        .await
        .unwrap();
        assert_eq!(
            result_slugs(&flagged),
            expected,
            "the `where`-admitted rows come back in exact nearest order for a {partitions}-partition index"
        );
        assert_eq!(
            probes
                .ann_rescans
                .load(std::sync::atomic::Ordering::Relaxed),
            flat_rescans,
            "retries for a {partitions}-partition index"
        );
        assert_eq!(
            probes
                .ann_flat_rescans
                .load(std::sync::atomic::Ordering::Relaxed),
            flat_rescans,
            "flat rescans for a {partitions}-partition index"
        );
        let rungs = probes.ann_rung_partitions_searched.lock().unwrap();
        assert_eq!(
            rungs.len(),
            1,
            "one indexed scan reports partition counters"
        );
        assert_eq!(
            probes
                .ann_partitions_ranked
                .load(std::sync::atomic::Ordering::Relaxed),
            partitions
        );
        assert!(
            initial_probes.contains(&rungs[0]),
            "initial probe read {} of {partitions} partitions, expected {initial_probes:?}",
            rungs[0]
        );
        assert_eq!(
            probes
                .ann_scan_rows
                .load(std::sync::atomic::Ordering::Relaxed),
            ISSUE_567_FAR_DOCS.len() as u64,
            "the final scan holds every admitted row"
        );
        assert_eq!(
            probes
                .ann_overfetches
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }
}

/// Follow-up to #591 (issue #567): the maximum-probe guard's uncapped retry
/// must fire only when the bounded nearest SCAN under-filled `k`, never when
/// the answer is short for a reason the rerun cannot change.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_ann_retry_stays_silent_after_an_exhaustive_bounded_scan() {
    const ROWS: usize = 2_000;
    let rows = (0..ROWS)
        .map(|row| {
            format!(
                r#"{{"type":"Doc","data":{{"slug":"n{row:05}","embedding":[{row}.0,0.0,0.0,0.0]}}}}"#
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let schema = r#"
node Doc {
    slug: String @key
    embedding: Vector(4) @index
}
"#;
    let queries = r#"
query nearest_all($q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 5000
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, schema).await.unwrap());
    db.load_jsonl(&rows, LoadMode::Overwrite).await.unwrap();
    db.ensure_indices_as(None).await.unwrap();
    let db = with_setting(&db, "ann_nprobes", "100000");

    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    let probes = QueryIoProbes::default();
    let result = with_query_io_probes(probes.clone(), async {
        query_main(
            &db,
            queries,
            "nearest_all",
            &vector_param("$q", &[0.0, 0.0, 0.0, 0.0]),
        )
        .await
    })
    .await
    .unwrap();

    assert_eq!(result.num_rows(), ROWS, "every row exists in both passes");
    assert_eq!(
        probes
            .ann_rescans
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the bounded scan returned every existing row; a wider rescan cannot \
         add any and must not run"
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the scan was short of k, so asking for more candidates cannot help"
    );
    assert_eq!(
        probes
            .ann_max_nprobes
            .load(std::sync::atomic::Ordering::Relaxed),
        100_000,
        "the only scan must be the bounded one"
    );
    assert_eq!(
        probes
            .ann_summary_missing
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "an indexed scan reports its partition counters; the fail-closed rescan must not fire"
    );
}

/// Follow-up to #591 (issue #567): a nearest over a property with NO vector
/// index is a flat scan, so `rows < k` is exhaustion and the ladder must
/// neither rescan nor treat the summary as missing.
#[tokio::test]
#[serial]
async fn nearest_over_an_unindexed_vector_scans_flat_without_rescanning() {
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    const ROWS: usize = 5;
    let rows = (0..ROWS)
        .map(|row| {
            format!(r#"{{"type":"Doc","data":{{"slug":"n{row:02}","embedding":[{row}.0,0.0,0.0,0.0]}}}}"#)
        })
        .collect::<Vec<_>>()
        .join("\n");
    let schema = r#"
node Doc {
    slug: String @key
    embedding: Vector(4)
}
"#;
    let queries = r#"
query nearest_all($q: Vector(4)) {
    match { $d: Doc }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 10
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, schema).await.unwrap());
    db.load_jsonl(&rows, LoadMode::Overwrite).await.unwrap();
    db.ensure_indices_as(None).await.unwrap();

    let probes = QueryIoProbes::default();
    let result = with_query_io_probes(probes.clone(), async {
        query_main(
            &db,
            queries,
            "nearest_all",
            &vector_param("$q", &[0.0, 0.0, 0.0, 0.0]),
        )
        .await
    })
    .await
    .unwrap();

    assert_eq!(
        result_slugs(&result),
        (0..ROWS)
            .map(|row| format!("n{row:02}"))
            .collect::<Vec<_>>(),
        "a flat scan returns every row, in distance order"
    );
    assert_eq!(
        probes
            .ann_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        ROWS as u64
    );
    assert_eq!(
        probes
            .ann_max_nprobes
            .load(std::sync::atomic::Ordering::Relaxed),
        20,
        "the one scan ran under the default cap"
    );
    assert_eq!(
        probes
            .ann_rescans
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "a flat scan reads every row; the cap cannot have starved it"
    );
    assert_eq!(
        probes
            .ann_summary_missing
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the summary fires for a flat plan; its missing partition counters mean \
         no index was used, not a missing summary"
    );
}

/// Docs on a line (`embedding = [row, 0, 0, 0]`, slug `n{row:05}`) with a
/// `Knows` edge leaving every `edge_every`-th doc (none for `None`): the
/// fixture of the standalone-nearest gate and overfetch pins below.
const ISSUE_567_LINE_SCHEMA: &str = r#"
node Doc {
    slug: String @key
    embedding: Vector(4) @index
}

edge Knows: Doc -> Doc {
}
"#;

const ISSUE_567_LINE_QUERIES: &str = r#"
query nearest_friends($q: Vector(4)) {
    match {
        $d: Doc
        $d knows $t
    }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 10
}

query nearest_friends_count($q: Vector(4)) {
    match {
        $d: Doc
        $d knows $t
    }
    return { count($d) as total }
    order { nearest($d.embedding, $q) }
    limit 10
}
"#;

async fn issue_567_line_docs(uri: &str, rows: usize, edge_every: Option<usize>) -> Session {
    let mut lines: Vec<String> = (0..rows)
        .map(|row| {
            format!(
                r#"{{"type":"Doc","data":{{"slug":"n{row:05}","embedding":[{row}.0,0.0,0.0,0.0]}}}}"#
            )
        })
        .collect();
    if let Some(edge_every) = edge_every {
        for row in (0..rows - 1).step_by(edge_every) {
            lines.push(format!(
                r#"{{"edge":"Knows","id":"e{row:05}","from":"n{row:05}","to":"n{next:05}","data":{{}}}}"#,
                next = row + 1
            ));
        }
    }
    let db = session(Omnigraph::init(uri, ISSUE_567_LINE_SCHEMA).await.unwrap());
    db.load_jsonl(&lines.join("\n"), LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    db
}

fn count_total(result: &QueryResult) -> i64 {
    let batch = result.concat_batches().unwrap();
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

/// Follow-up to #591 (issue #567), the nearest prefilter gate and the
/// overfetch loop on one fixture: 2,000 docs on a line, an edge from every
/// twentieth doc, run under the default plan and a forced unfiltered one.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_nearest_traversal_prefilters_then_overfetches() {
    use omnigraph::instrumentation::{
        QueryIoProbes, RrfGateFallback, RrfGatePlan, with_query_io_probes,
    };
    const ROWS: usize = 2_000;
    let queries = ISSUE_567_LINE_QUERIES;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = issue_567_line_docs(uri, ROWS, Some(20)).await;
    let q = vector_param("$q", &[0.0, 0.0, 0.0, 0.0]);

    let probes = QueryIoProbes::default();
    let prefiltered = with_query_io_probes(probes.clone(), async {
        query_main(&db, queries, "nearest_friends", &q).await
    })
    .await
    .unwrap();
    assert_eq!(
        result_slugs(&prefiltered),
        (0..10)
            .map(|i| format!("n{:05}", i * 20))
            .collect::<Vec<_>>(),
        "the ten nearest docs WITH an edge, in distance order"
    );
    let verdicts = probes.ann_prefilter_verdicts.lock().unwrap().clone();
    assert_eq!(verdicts.len(), 1, "one standalone nearest, one verdict");
    assert_eq!(verdicts[0].plan, RrfGatePlan::Prefilter);
    assert_eq!(verdicts[0].eligible, Some(100));
    assert_eq!(verdicts[0].corpus, Some(ROWS as u64));
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "a prefiltered scan fills limit in one pass"
    );
    assert_eq!(
        probes
            .ann_exact_passes
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "a full answer never reports an exhausted overfetch"
    );
    assert_eq!(
        probes
            .ann_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        10
    );
    let q_vec = [0.0_f32, 0.0, 0.0, 0.0];
    let mut eligible = (0..ROWS - 1)
        .step_by(20)
        .map(|row| {
            let embedding = [row as f32, 0.0, 0.0, 0.0];
            let distance = embedding
                .iter()
                .zip(q_vec)
                .map(|(a, b)| (a - b) * (a - b))
                .sum::<f32>();
            (distance, format!("n{row:05}"))
        })
        .collect::<Vec<_>>();
    eligible.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let expected = eligible
        .into_iter()
        .take(10)
        .map(|(_, slug)| slug)
        .collect::<Vec<_>>();
    assert_eq!(
        result_slugs(&prefiltered),
        expected,
        "the prefiltered answer is the exact top-10 among the eligible docs, in order"
    );

    let probes = QueryIoProbes::default();
    let postfilter_db = with_setting(&db, "rrf_plan", "force_postfilter");
    let unfiltered = with_query_io_probes(probes.clone(), async {
        query_main(&postfilter_db, queries, "nearest_friends", &q).await
    })
    .await
    .unwrap();
    assert_eq!(
        result_slugs(&unfiltered),
        (0..10)
            .map(|i| format!("n{:05}", i * 20))
            .collect::<Vec<_>>(),
        "k = 160 holds eight edge-bearing docs; the exact pass past the ceiling fills the limit"
    );
    let verdicts = probes.ann_prefilter_verdicts.lock().unwrap().clone();
    assert_eq!(verdicts[0].plan, RrfGatePlan::Postfilter);
    assert_eq!(verdicts[0].fallback, Some(RrfGateFallback::Forced));
    assert!(
        verdicts[0].forced,
        "a forced postfilter records `forced` like the rrf gate does: a force was active"
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        3,
        "k widened to 40, then 160 (the ceiling), then the exact pass"
    );
    assert_eq!(
        probes
            .ann_exact_passes
            .load(std::sync::atomic::Ordering::Relaxed),
        1,
        "the ceiling passed with the answer still short: the exact pass fires once"
    );
    assert_eq!(
        probes
            .ann_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        ROWS as u64,
        "the exact pass asked for the whole type and received every row"
    );
    assert_eq!(
        probes
            .ann_max_nprobes
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the exact pass runs without a probe cap"
    );
    assert_eq!(
        probes.ann_rung_partitions_searched.lock().unwrap().len(),
        3,
        "the passes at k = 10, 40 and 160 searched the index once each; the exact pass ran flat and searched no partition"
    );
    assert!(
        prefiltered.num_rows() >= unfiltered.num_rows(),
        "the prefiltered answer has at least as many rows as the unfiltered one"
    );
}

/// Follow-up to #591 (issue #567): a ranked type none of whose nodes has the
/// Expand's edge. The empty eligible set PROVES the answer empty, so the
/// ranked scan runs no Lance query and the overfetch loop never starts.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_proven_empty_eligible_set_runs_no_scan_and_no_overfetch() {
    use omnigraph::instrumentation::{
        QueryIoProbes, RrfGateFallback, RrfGatePlan, RrfGateVerdict, with_query_io_probes,
    };
    const ROWS: usize = 2_000;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = issue_567_line_docs(uri, ROWS, None).await;
    let q = vector_param("$q", &[0.0, 0.0, 0.0, 0.0]);

    let probes = QueryIoProbes::default();
    let result = with_query_io_probes(probes.clone(), async {
        query_main(&db, ISSUE_567_LINE_QUERIES, "nearest_friends", &q).await
    })
    .await
    .unwrap();
    assert_eq!(result.num_rows(), 0, "no doc has an edge");
    let verdicts = probes.ann_prefilter_verdicts.lock().unwrap().clone();
    assert_eq!(
        verdicts,
        vec![RrfGateVerdict {
            plan: RrfGatePlan::Postfilter,
            fallback: Some(RrfGateFallback::EmptyEligible),
            forced: false,
            eligible: Some(0),
            corpus: Some(ROWS as u64),
        }]
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "a proven-empty answer never enters the overfetch loop"
    );
    assert_eq!(
        probes
            .ann_exact_passes
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "and never reports an exhausted overfetch"
    );
    assert_eq!(
        probes
            .ann_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "no nearest scan ran"
    );
    assert!(
        probes.node_scan_projections.lock().unwrap().is_empty(),
        "no projection was handed to a scanner: the ranked scan never built one"
    );
    assert_eq!(
        probes
            .ann_max_nprobes
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "no probe budget was recorded: Lance never ran"
    );
}

/// The flat fallback scores all five candidates. The window keeps four and
/// an anti-join removes one, so the fifth must remain available for a retry.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn nearest_flat_boundary_rescan_still_needs_postfilter_repair() {
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    use std::sync::atomic::Ordering::Relaxed;
    let dir = tempfile::tempdir().unwrap();
    let db = issue_567_partitioned_docs(dir.path().to_str().unwrap(), 32).await;
    let source = r#"
query anti($q: Vector(4)) {
    match {
        $d: Doc { far: true }
        not { $d far $t  $t.slug = "n06001" }
    }
    return { $d.slug }
    order { nearest($d.embedding, $q) }
    limit 4
}
"#;
    // The second search ties the two farthest candidates. Reading past that
    // tie can return a short fetch with more candidates than the window holds.
    for (point, expected) in [
        (
            ISSUE_567_FAR_QUERY,
            ["n15000", "n04000", "n02000", "n00000"],
        ),
        (
            [7_500.0, 0.0, 0.0, 0.0],
            ["n04000", "n02000", "n00000", "n15000"],
        ),
    ] {
        let q = vector_param("$q", &point);
        let probes = QueryIoProbes::default();
        let result = with_query_io_probes(probes.clone(), async {
            query_main(&db, source, "anti", &q).await
        })
        .await
        .unwrap();
        assert_eq!(result_slugs(&result), expected);
        assert!(result.ranking().unwrap().exhaustive);
        assert_eq!(probes.ann_flat_rescans.load(Relaxed), 1);
        assert_eq!(probes.ann_overfetches.load(Relaxed), 1);
    }
}

/// Follow-up to #591 (issue #567): an aggregate over a traversal-constrained
/// nearest. The window (`k = limit`) is part of the answer, so the overfetch
/// loop is skipped whatever the plan.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_aggregate_over_a_nearest_traversal_counts_the_window() {
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    const ROWS: usize = 2_000;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = issue_567_line_docs(uri, ROWS, Some(20)).await;
    let postfilter_db = with_setting(&db, "rrf_plan", "force_postfilter");
    let q = vector_param("$q", &[0.0, 0.0, 0.0, 0.0]);

    let probes = QueryIoProbes::default();
    let unfiltered = with_query_io_probes(probes.clone(), async {
        query_main(
            &postfilter_db,
            ISSUE_567_LINE_QUERIES,
            "nearest_friends_count",
            &q,
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!(
        count_total(&unfiltered),
        1,
        "the unfiltered window is the ten nearest docs of the table; only n00000 has an edge"
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "an aggregate's window is its answer: no overfetch"
    );
    assert_eq!(
        probes
            .ann_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        10
    );

    let probes = QueryIoProbes::default();
    let gated = with_query_io_probes(probes.clone(), async {
        query_main(&db, ISSUE_567_LINE_QUERIES, "nearest_friends_count", &q).await
    })
    .await
    .unwrap();
    assert_eq!(
        count_total(&gated),
        10,
        "the gated window is the ten nearest eligible docs, every one a survivor"
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

/// Follow-up to #591 (issue #567): the nearest gate's threshold. Half the
/// docs carry an edge, above the default 10% ratio, so the gate falls back
/// with `Threshold` and the overfetch loop fills the limit.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_nearest_gate_falls_back_above_the_ratio() {
    use omnigraph::instrumentation::{
        QueryIoProbes, RrfGateFallback, RrfGatePlan, RrfGateVerdict, with_query_io_probes,
    };
    const ROWS: usize = 2_000;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = issue_567_line_docs(uri, ROWS, Some(2)).await;
    let q = vector_param("$q", &[0.0, 0.0, 0.0, 0.0]);

    let probes = QueryIoProbes::default();
    let result = with_query_io_probes(probes.clone(), async {
        query_main(&db, ISSUE_567_LINE_QUERIES, "nearest_friends", &q).await
    })
    .await
    .unwrap();
    let verdicts = probes.ann_prefilter_verdicts.lock().unwrap().clone();
    assert_eq!(
        verdicts,
        vec![RrfGateVerdict {
            plan: RrfGatePlan::Postfilter,
            fallback: Some(RrfGateFallback::Threshold),
            forced: false,
            eligible: Some(1_000),
            corpus: Some(ROWS as u64),
        }],
        "1,000 of 2,000 eligible must fail the natural 10% ratio"
    );
    assert_eq!(
        result_slugs(&result),
        (0..10)
            .map(|i| format!("n{:05}", i * 2))
            .collect::<Vec<_>>(),
        "the ten nearest edge-bearing docs, filled by the overfetch rerun"
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        1,
        "k 10 held five survivors; k 40 filled the limit"
    );
    assert_eq!(
        probes
            .ann_exact_passes
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

/// Follow-up to #591 (issue #567): `rrf_plan = force_prefilter` skips
/// the threshold, so the gate prefilters, records `forced`, and one scan
/// fills the limit with the answer the overfetch rerun reaches naturally.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue_567_forced_prefilter_skips_the_nearest_gate_threshold() {
    use omnigraph::instrumentation::{
        QueryIoProbes, RrfGatePlan, RrfGateVerdict, with_query_io_probes,
    };
    const ROWS: usize = 2_000;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = issue_567_line_docs(uri, ROWS, Some(2)).await;
    let prefilter_db = with_setting(&db, "rrf_plan", "force_prefilter");
    let q = vector_param("$q", &[0.0, 0.0, 0.0, 0.0]);

    let probes = QueryIoProbes::default();
    let result = with_query_io_probes(probes.clone(), async {
        query_main(&prefilter_db, ISSUE_567_LINE_QUERIES, "nearest_friends", &q).await
    })
    .await
    .unwrap();
    let verdicts = probes.ann_prefilter_verdicts.lock().unwrap().clone();
    assert_eq!(
        verdicts,
        vec![RrfGateVerdict {
            plan: RrfGatePlan::Prefilter,
            fallback: None,
            forced: true,
            eligible: Some(1_000),
            corpus: Some(ROWS as u64),
        }],
        "the force skips the threshold and is recorded"
    );
    assert_eq!(
        result_slugs(&result),
        (0..10)
            .map(|i| format!("n{:05}", i * 2))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        probes
            .ann_overfetches
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the prefiltered scan fills the limit in one pass"
    );
}

/// Lance 13 preserves KNN ordering metadata through V2 payload hydration.
/// Above one 8,192-row output batch, the engine must merge parallel partitions
/// by that order. This exercises the real stable-row-ID graph scan and proves
/// the complete rank survives without the legacy V1 single-partition fence.
#[tokio::test(flavor = "multi_thread")]
async fn nearest_large_k_preserves_global_order_through_payload_hydration() {
    const ROWS_PER_FRAGMENT: usize = 5_000;
    const LIMIT: usize = 8_193;

    fn rows(start: usize) -> String {
        (start..start + ROWS_PER_FRAGMENT)
            .map(|row| {
                format!(
                    r#"{{"type":"Doc","data":{{"slug":"n{row:05}","embedding":[{row}.0,0.0,0.0,0.0]}}}}"#
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    let schema = r#"
node Doc {
    slug: String @key
    embedding: Vector(4)
}
"#;
    let query = format!(
        r#"
query ranked($q: Vector(4)) {{
    match {{ $d: Doc }}
    return {{ $d.slug }}
    order {{ nearest($d.embedding, $q) }}
    limit {LIMIT}
}}
"#
    );

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, schema).await.unwrap());
    db.load_jsonl(&rows(0), LoadMode::Overwrite).await.unwrap();
    db.load_jsonl(&rows(ROWS_PER_FRAGMENT), LoadMode::Append)
        .await
        .unwrap();

    let result = query_main(
        &db,
        &query,
        "ranked",
        &vector_param("$q", &[0.0, 0.0, 0.0, 0.0]),
    )
    .await
    .unwrap();
    assert_eq!(result.num_rows(), LIMIT);
    let slugs = result_slugs(&result);
    for (rank, slug) in slugs.iter().enumerate() {
        assert_eq!(slug, &format!("n{rank:05}"), "wrong result at rank {rank}");
    }
}

#[tokio::test]
#[serial]
async fn nearest_string_param_matches_explicit_vector_under_mock_embeddings() {
    let _guard = EnvGuard::set(&[
        ("OMNIGRAPH_EMBEDDINGS_MOCK", Some("1")),
        ("GEMINI_API_KEY", None),
    ]);

    let dir = tempfile::tempdir().unwrap();
    let db = init_mock_embedding_search_db(&dir).await;

    let explicit = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "vector_search_vector",
        &vector_param("$q", &mock_embedding("alpha", 4)),
    )
    .await
    .unwrap();
    let embedded = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "vector_search_string",
        &params(&[("$q", "alpha")]),
    )
    .await
    .unwrap();

    assert_eq!(result_slugs(&embedded), result_slugs(&explicit));
    assert_eq!(result_slugs(&embedded)[0], "alpha-doc");
}

#[tokio::test]
#[serial]
async fn nearest_string_literal_works_under_mock_embeddings() {
    let _guard = EnvGuard::set(&[
        ("OMNIGRAPH_EMBEDDINGS_MOCK", Some("1")),
        ("GEMINI_API_KEY", None),
    ]);

    let dir = tempfile::tempdir().unwrap();
    let db = init_mock_embedding_search_db(&dir).await;

    let result = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "vector_search_literal",
        &params(&[]),
    )
    .await
    .unwrap();

    assert_eq!(result_slugs(&result)[0], "alpha-doc");
}

#[tokio::test]
#[serial]
async fn rrf_with_string_nearest_matches_explicit_vector_under_mock_embeddings() {
    let _guard = EnvGuard::set(&[
        ("OMNIGRAPH_EMBEDDINGS_MOCK", Some("1")),
        ("GEMINI_API_KEY", None),
    ]);

    let dir = tempfile::tempdir().unwrap();
    let db = init_mock_embedding_search_db(&dir).await;

    let explicit = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "hybrid_search_vector",
        &vector_and_string_params("$vq", &mock_embedding("alpha", 4), "$tq", "alpha"),
    )
    .await
    .unwrap();
    let embedded = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "hybrid_search_string",
        &params(&[("$vq", "alpha"), ("$tq", "alpha")]),
    )
    .await
    .unwrap();

    assert_eq!(result_slugs(&embedded), result_slugs(&explicit));
    assert_eq!(result_slugs(&embedded)[0], "alpha-doc");
}

#[tokio::test]
#[serial]
async fn string_nearest_requires_provider_credentials_when_mock_is_disabled() {
    // With mock off and no provider key, the default (openai-compatible)
    // provider fails loudly rather than silently producing garbage vectors.
    let _guard = EnvGuard::set(&[
        ("OMNIGRAPH_EMBEDDINGS_MOCK", None),
        ("OMNIGRAPH_EMBED_PROVIDER", None),
        ("OPENROUTER_API_KEY", None),
        ("OPENAI_API_KEY", None),
        ("GEMINI_API_KEY", None),
    ]);

    let dir = tempfile::tempdir().unwrap();
    let db = init_mock_embedding_search_db(&dir).await;

    let err = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "vector_search_string",
        &params(&[("$q", "alpha")]),
    )
    .await
    .unwrap_err();

    assert!(
        err.to_string()
            .contains("OPENROUTER_API_KEY or OPENAI_API_KEY"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
#[serial]
async fn nearest_string_passes_when_query_model_matches_recorded_model() {
    let _guard = EnvGuard::set(&[
        ("OMNIGRAPH_EMBEDDINGS_MOCK", Some("1")),
        ("OMNIGRAPH_EMBED_MODEL", Some("test-model-a")),
        ("OMNIGRAPH_EMBED_PROVIDER", None),
        ("OPENROUTER_API_KEY", None),
        ("OPENAI_API_KEY", None),
        ("GEMINI_API_KEY", None),
    ]);

    let dir = tempfile::tempdir().unwrap();
    let db = init_model_recorded_search_db(&dir).await;

    let result = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "vector_search_string",
        &params(&[("$q", "alpha")]),
    )
    .await
    .unwrap();

    assert_eq!(result_slugs(&result)[0], "alpha-doc");
}

#[tokio::test]
#[serial]
async fn nearest_string_errors_when_query_model_differs_from_recorded_model() {
    let _guard = EnvGuard::set(&[
        ("OMNIGRAPH_EMBEDDINGS_MOCK", Some("1")),
        ("OMNIGRAPH_EMBED_MODEL", Some("test-model-b")),
        ("OMNIGRAPH_EMBED_PROVIDER", None),
        ("OPENROUTER_API_KEY", None),
        ("OPENAI_API_KEY", None),
        ("GEMINI_API_KEY", None),
    ]);

    let dir = tempfile::tempdir().unwrap();
    let db = init_model_recorded_search_db(&dir).await;

    let err = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "vector_search_string",
        &params(&[("$q", "alpha")]),
    )
    .await
    .unwrap_err();

    // The error must name both the recorded model and the resolved one.
    let msg = err.to_string();
    assert!(msg.contains("test-model-a"), "got: {msg}");
    assert!(msg.contains("test-model-b"), "got: {msg}");
}

#[tokio::test]
#[serial]
async fn injected_embedding_config_is_used_instead_of_env() {
    // No mock flag and no provider keys in env, so `from_env()` would error.
    // Injecting a Mock config proves the resolver uses the injected config
    // (RFC-012), and its model satisfies the recorded same-space check.
    let _guard = EnvGuard::set(&[
        ("OMNIGRAPH_EMBEDDINGS_MOCK", None),
        ("OMNIGRAPH_EMBED_PROVIDER", None),
        ("OMNIGRAPH_EMBED_MODEL", None),
        ("OPENROUTER_API_KEY", None),
        ("OPENAI_API_KEY", None),
        ("GEMINI_API_KEY", None),
    ]);

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(
        Omnigraph::init(uri, MODEL_RECORDED_SCHEMA)
            .await
            .unwrap()
            .with_embedding_config(std::sync::Arc::new(omnigraph::embedding::EmbeddingConfig {
                provider: omnigraph::embedding::Provider::Mock,
                model: "test-model-a".to_string(),
                base_url: String::new(),
                api_key: String::new(),
            })),
    );
    db.load_jsonl(&mock_embedding_seed_data(), LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();

    let result = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "vector_search_string",
        &params(&[("$q", "alpha")]),
    )
    .await
    .unwrap();

    assert_eq!(result_slugs(&result)[0], "alpha-doc");

    // Warmed clients stay immutable: replacing a provider must not reuse the
    // old view's initialized embedding client or alter its same-space check.
    let replacement = session(
        db.with_runtime_bindings(
            None,
            Some(std::sync::Arc::new(omnigraph::embedding::EmbeddingConfig {
                provider: omnigraph::embedding::Provider::Mock,
                model: "test-model-b".to_string(),
                base_url: String::new(),
                api_key: String::new(),
            })),
            omnigraph::ExternalBlobPolicy::Deny,
        )
        .unwrap(),
    );
    assert!(db.shares_runtime_owner(&replacement));
    let error = query_main(
        &replacement,
        MOCK_SEARCH_QUERIES,
        "vector_search_string",
        &params(&[("$q", "alpha")]),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("test-model-a") && error.contains("test-model-b"),
        "{error}"
    );
    let original = query_main(
        &db,
        MOCK_SEARCH_QUERIES,
        "vector_search_string",
        &params(&[("$q", "alpha")]),
    )
    .await
    .unwrap();
    assert_eq!(result_slugs(&original)[0], "alpha-doc");
}

// ─── BM25 search ────────────────────────────────────────────────────────────

#[tokio::test]
#[serial]
async fn rrf_rank_preserves_every_bound_edge_row_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_ranked_edge_db(&dir).await;
    let result = query_main(
        &db,
        RANKED_EDGE_QUERIES,
        "rrf_edges",
        &two_vector_params("$q1", &[0.0, 0.0, 0.0, 0.0], "$q2", &[0.0, 0.0, 0.0, 0.0]),
    )
    .await
    .unwrap();

    assert_eq!(
        first_two_strings(&result),
        vec![
            ("rank-1".to_string(), "A1".to_string()),
            ("rank-1".to_string(), "A2".to_string()),
            ("rank-2".to_string(), "B".to_string()),
            ("rank-3".to_string(), "C".to_string()),
        ],
        "fusion ranks source entities, then retains each matched edge row once"
    );
}

#[tokio::test]
#[serial]
async fn bm25_ordered_aggregate_counts_all_matches_not_the_capped_scan() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, UNDERFILL_SCHEMA).await.unwrap());
    db.load_jsonl(&underfill_seed_data(), LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    let db = db;

    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    let probes = QueryIoProbes::default();
    let result = with_query_io_probes(probes.clone(), async {
        query_main(
            &db,
            UNDERFILL_AGG_QUERY,
            "recall_count",
            &params(&[("$q", "needle")]),
        )
        .await
    })
    .await
    .unwrap();

    assert_eq!(
        probes
            .bm25_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        20,
        "the aggregate's single scan must cover every matching document"
    );

    let batch = result.concat_batches().unwrap();
    let totals = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(
        totals.value(0),
        UNDERFILL_CHUNKS as i64,
        "count must cover every matching chunk, not only the capped scan window"
    );
}

/// The rrf arms are never capped (PR #574 review). Pins one uncapped pass
/// per arm; a reintroduced cap moves the scan-row count.
#[tokio::test]
#[serial]
async fn rrf_arms_scan_uncapped_in_one_pass() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, UNDERFILL_SCHEMA).await.unwrap());
    db.load_jsonl(&underfill_seed_data(), LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();

    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    // This test pins the POSTFILTER plan's invariants (uncapped one-pass
    // corpus-wide arms). Force that plan: un-forced, the assertion couples
    // to the prefilter gate's threshold (4/20 eligible merely happens to
    // exceed the default ratio), and a retune or a different `rrf_plan`
    // setting would flip it with a misleading cap-regression message.
    let postfilter_db = with_setting(&db, "rrf_plan", "force_postfilter");
    let probes = QueryIoProbes::default();
    let result = with_query_io_probes(probes.clone(), async {
        query_main(
            &postfilter_db,
            UNDERFILL_RRF_QUERY,
            "recall_rrf",
            &params(&[("$q", "needle")]),
        )
        .await
    })
    .await
    .unwrap();

    // Each arm scans the full matched corpus exactly once (2 × 20).
    assert_eq!(
        probes
            .bm25_scan_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        40,
        "both rrf arms must scan every matching document in one pass"
    );

    // Both arms rank identically (same bm25 expression), so fusion preserves
    // the tf order: the best-scoring edge-bearing chunks are 08 then 09.
    assert_eq!(
        result_slugs(&result),
        vec!["chunk-08".to_string(), "chunk-09".to_string()],
        "the fused limit must be filled, in rank order, from the edge-bearing chunks"
    );
}

/// A `limit 2` BM25 read equals the leading rows of the unlimited read on a
/// PARTIALLY covered FTS index: rows appended after the index build are
/// scored by a batch-derived scorer rather than the index-global statistics.
#[tokio::test]
#[serial]
async fn capped_bm25_matches_uncapped_prefix_on_partially_covered_index() {
    const PREFIX_QUERIES: &str = r#"
query capped($q: String) {
    match {
        $c: Chunk
        search($c.text, $q)
    }
    return { $c.slug }
    order { bm25($c.text, $q) }
    limit 2
}

query uncapped_all($q: String) {
    match {
        $c: Chunk
        search($c.text, $q)
    }
    return { $c.slug }
    order { bm25($c.text, $q) }
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, UNDERFILL_SCHEMA).await.unwrap());
    db.load_jsonl(&underfill_seed_data(), LoadMode::Overwrite)
        .await
        .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    // Appended AFTER the index build: their fragment is uncovered, and their
    // term frequency (40 > the seed's max 20) puts them at the top of any
    // correct ranking.
    let appended = (0..3)
        .map(|extra| {
            let needle = vec!["needle"; 40 - extra].join(" ");
            format!(
                r#"{{"type":"Chunk","data":{{"slug":"late-{extra}","text":"{needle} filler"}}}}"#
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    db.load_jsonl(&appended, LoadMode::Append).await.unwrap();
    let db = db;

    let capped = query_main(&db, PREFIX_QUERIES, "capped", &params(&[("$q", "needle")]))
        .await
        .unwrap();
    let uncapped = query_main(
        &db,
        PREFIX_QUERIES,
        "uncapped_all",
        &params(&[("$q", "needle")]),
    )
    .await
    .unwrap();

    let capped_slugs = result_slugs(&capped);
    let uncapped_slugs = result_slugs(&uncapped);
    assert_eq!(
        uncapped_slugs.len(),
        23,
        "the uncapped scan must rank every matching chunk, appended included"
    );
    assert_eq!(
        capped_slugs,
        uncapped_slugs[..2].to_vec(),
        "the capped run must return the uncapped ranking's prefix even when \
         covered and uncovered fragments mix"
    );
    // Observed (and deliberately NOT pinned as a golden): the uncovered
    // rows' batch-derived scores rank BELOW the index-scored rows here
    // despite double the term frequency — the two scorers are not on one
    // scale. That cross-domain incomparability is exactly why the rrf
    // prefilter gate refuses its selective plan on partial coverage; this
    // test only pins that capped and uncapped runs agree on whatever the
    // mixed scoring produces.
    assert!(
        uncapped_slugs.iter().any(|slug| slug.starts_with("late-")),
        "the appended uncovered-fragment chunks must still match and rank somewhere"
    );
}

// RRF fuses arms OTHER than the default nearest+bm25: two FTS arms (title+body).
// Proves primary_var resolves when neither arm is `nearest`, and fusion runs.
#[tokio::test]
#[serial]
async fn rrf_fuses_two_fts_fields() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_search_db(&dir).await;
    let r = query_main(
        &db,
        SEARCH_QUERIES,
        "rrf_two_fts",
        &params(&[("$q", "learning")]),
    )
    .await
    .unwrap();
    assert_eq!(
        result_slugs(&r),
        vec!["dl-basics", "ml-intro", "rl-intro"],
        "the title arm is an all-way tie, so v2's identity tie order fuses to dl/ml/rl"
    );
}

// RRF fuses two vector arms (no embedding creds — explicit vectors). A doc near
// BOTH query vectors out-ranks one near only one.
#[tokio::test]
#[serial]
async fn rrf_fuses_two_vector_queries() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_search_db(&dir).await;
    let r = query_main(
        &db,
        SEARCH_QUERIES,
        "rrf_two_vectors",
        &two_vector_params("$q1", &[0.1, 0.2, 0.3, 0.4], "$q2", &[0.5, 0.6, 0.7, 0.8]),
    )
    .await
    .unwrap();
    assert_eq!(
        result_slugs(&r),
        vec!["rl-intro", "dl-basics", "ml-intro"],
        "rl-intro sits in both windows (1/63 + 1/62); ml-intro and dl-basics each lead one arm and miss the other's window of three, tie at 1/61, and the id tie-break orders dl before ml (ADR 0047 §One total order)"
    );
}

#[tokio::test]
#[serial]
async fn mutation_with_deferred_index_coverage_remains_searchable() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_search_db(&dir).await;
    assert_eq!(doc_user_index_count(&db).await, 4);

    let mut mutation_params = vector_param("$embedding", &[0.9, 0.1, 0.1, 0.1]);
    mutation_params.insert(
        "slug".to_string(),
        Literal::String("quasar-notes".to_string()),
    );
    mutation_params.insert(
        "title".to_string(),
        Literal::String("Quasar Notes".to_string()),
    );
    mutation_params.insert(
        "body".to_string(),
        Literal::String("Quasar observations and telescope notes".to_string()),
    );

    db.mutate("main", SEARCH_MUTATIONS, "insert_doc", &mutation_params)
        .await
        .unwrap();

    assert_eq!(
        doc_user_index_count(&db).await,
        4,
        "mutation must leave physical index materialization to the reconciler"
    );

    let result = query_main(
        &db,
        SEARCH_QUERIES,
        "text_search",
        &params(&[("$q", "Quasar")]),
    )
    .await
    .unwrap();
    assert!(
        result_slugs(&result).contains(&"quasar-notes".to_string()),
        "a row outside current index coverage must remain searchable via fallback scan"
    );

    // Ordinary optimize must preserve certified postings, not silently replace
    // them with an uncertified incremental fold. Both old and tail rows remain
    // searchable after data compaction and unrelated index maintenance.
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    for (term, slug) in [("Quasar", "quasar-notes"), ("Learning", "ml-intro")] {
        let result = query_main(&db, SEARCH_QUERIES, "text_search", &params(&[("$q", term)]))
            .await
            .unwrap();
        assert!(result_slugs(&result).contains(&slug.to_string()));
    }
}

#[tokio::test]
#[serial]
async fn uncertified_full_text_refuses_all_search_routes_but_not_ordinary_reads() {
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let mut db = init_search_db(&dir).await;
    let old_manifest_version = version_main(&db).await.unwrap();
    let snapshot = snapshot_main(&db).await.unwrap();
    let entry = snapshot.dataset("node:Doc").unwrap();
    let dataset = snapshot.open_dataset("node:Doc").await.unwrap();
    let indices = dataset.load_indices().await.unwrap();
    // Certify one RRF leg while the other has no proof. Deleting every proof
    // alone cannot detect a gate that checks only the first full-text arm.
    for (uncertified_column, healthy_query) in [("body", "text_search"), ("title", "phrase_search")]
    {
        let field = dataset.schema().field(uncertified_column).unwrap().id;
        let index = indices
            .iter()
            .find(|index| {
                index.fields.contains(&field)
                    && index.files.as_ref().is_some_and(|files| {
                        files
                            .iter()
                            .any(|file| file.path == "omnigraph_fts_compat.json")
                    })
            })
            .unwrap();
        let path = dir
            .path()
            .join(&entry.dataset_path)
            .join("_indices")
            .join(index.uuid.to_string())
            .join("omnigraph_fts_compat.json");
        let certificate = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        // A fresh session must observe this deliberate out-of-band removal;
        // immutable proofs already verified by a session may remain cached.
        db = session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
        assert!(
            query_main(
                &db,
                SEARCH_QUERIES,
                healthy_query,
                &params(&[("$q", "Learning")])
            )
            .await
            .unwrap()
            .num_rows()
                > 0
        );
        let error = query_main(
            &db,
            SEARCH_QUERIES,
            "rrf_two_fts",
            &params(&[("$q", "Learning")]),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, OmniError::FullTextIndexRebuildRequired { index: ref name, .. } if name == &index.name),
            "{uncertified_column}: {error}"
        );
        std::fs::write(path, certificate).unwrap();
        assert!(
            query_main(
                &db,
                SEARCH_QUERIES,
                "rrf_two_fts",
                &params(&[("$q", "Learning")])
            )
            .await
            .unwrap()
            .num_rows()
                > 0,
            "failed verification must not be cached"
        );
    }
    // Simulate absent artifact provenance without changing rows, graph history,
    // or index coverage. Actual saved-v10 bytes are tested in staged_tests.
    for index in indices.iter().filter(|index| {
        index.files.as_ref().is_some_and(|files| {
            files
                .iter()
                .any(|file| file.path == "omnigraph_fts_compat.json")
        })
    }) {
        std::fs::remove_file(
            dir.path()
                .join(&entry.dataset_path)
                .join("_indices")
                .join(index.uuid.to_string())
                .join("omnigraph_fts_compat.json"),
        )
        .unwrap();
    }
    db = session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    let original_rows = dataset.count_rows(None).await.unwrap();
    assert!(original_rows > 0);
    for query in [
        "text_search",
        "fuzzy_search",
        "phrase_search",
        "bm25_search",
        "rrf_two_fts",
    ] {
        let error = query_main(&db, SEARCH_QUERIES, query, &params(&[("$q", "Learning")]))
            .await
            .unwrap_err();
        assert!(
            matches!(error, OmniError::FullTextIndexRebuildRequired { .. }),
            "{query}: {error}"
        );
    }
    let error = query_main(
        &db,
        SEARCH_QUERIES,
        "hybrid_search",
        &vector_and_string_params("$vq", &[0.1, 0.2, 0.3, 0.4], "$tq", "Learning"),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, OmniError::FullTextIndexRebuildRequired { .. }),
        "{error}"
    );
    assert!(
        query_main(
            &db,
            SEARCH_QUERIES,
            "vector_search",
            &vector_param("$q", &[0.1, 0.2, 0.3, 0.4])
        )
        .await
        .unwrap()
        .num_rows()
            > 0
    );

    let mut scan = dataset.scan();
    scan.filter("contains_tokens(title, 'Learning')").unwrap();
    assert!(matches!(
        scan.try_into_stream().await,
        Err(OmniError::FullTextIndexRebuildRequired { .. })
    ));
    assert!(matches!(
        dataset
            .count_rows(Some("contains_tokens(title, 'Learning')".into()))
            .await,
        Err(OmniError::FullTextIndexRebuildRequired { .. })
    ));

    let rebuilt = db
        .rebuild_full_text_indices_on_as("main", None)
        .await
        .unwrap();
    assert!(!rebuilt.rebuilt_indexes.is_empty());
    assert!(
        query_main(
            &db,
            SEARCH_QUERIES,
            "text_search",
            &params(&[("$q", "Learning")])
        )
        .await
        .unwrap()
        .num_rows()
            > 0
    );
    assert_eq!(dataset.count_rows(None).await.unwrap(), original_rows);
    let error = db
        .run_query_at(
            old_manifest_version,
            SEARCH_QUERIES,
            "text_search",
            &params(&[("$q", "Learning")]),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, OmniError::FullTextIndexRebuildRequired { .. }),
        "{error}"
    );
}

/// A plain `nearest` over a type with full-text-indexed String columns runs no
/// full-text validation; a full-text query over the same fixture runs one, so
/// the zero is a skip and not a dead probe.
#[tokio::test]
#[serial]
async fn plain_nearest_skips_the_full_text_validation() {
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    use std::sync::atomic::Ordering;

    let dir = tempfile::tempdir().unwrap();
    let db = init_search_db(&dir).await;

    let probes = QueryIoProbes::default();
    let nearest = with_query_io_probes(probes.clone(), async {
        query_main(
            &db,
            SEARCH_QUERIES,
            "vector_search",
            &vector_param("$q", &[0.1, 0.2, 0.3, 0.4]),
        )
        .await
    })
    .await
    .unwrap();
    assert!(nearest.num_rows() > 0);
    assert_eq!(
        probes.fts_validations.load(Ordering::Relaxed),
        0,
        "a scan with no full-text query and no contains_tokens demand skips the validation"
    );

    let probes = QueryIoProbes::default();
    let text = with_query_io_probes(probes.clone(), async {
        query_main(
            &db,
            SEARCH_QUERIES,
            "text_search",
            &params(&[("$q", "Learning")]),
        )
        .await
    })
    .await
    .unwrap();
    assert!(text.num_rows() > 0);
    assert!(
        probes.fts_validations.load(Ordering::Relaxed) > 0,
        "a full-text query validates its index coverage"
    );
}

// ─── RRF hybrid search ─────────────────────────────────────────────────────

#[tokio::test]
#[serial]
async fn index_reconciler_creates_vector_index_for_vector_annotations() {
    let schema = r#"
node Doc {
    slug: String @key
    embedding: Vector(4) @index
}
"#;
    let data = r#"{"type": "Doc", "data": {"slug": "a", "embedding": [0.1, 0.2, 0.3, 0.4]}}
{"type": "Doc", "data": {"slug": "b", "embedding": [0.5, 0.6, 0.7, 0.8]}}"#;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, schema).await.unwrap());
    db.load_jsonl(data, LoadMode::Overwrite).await.unwrap();
    assert_eq!(
        doc_user_index_count(&db).await,
        0,
        "load publishes exact data effects and leaves physical indexes pending"
    );
    db.ensure_indices_as(None).await.unwrap();

    let ds = snapshot_main(&db)
        .await
        .unwrap()
        .open_dataset("node:Doc")
        .await
        .unwrap();
    let indices = ds.load_indices().await.unwrap();
    let user_indices: Vec<_> = indices.iter().filter(|idx| !is_system_index(idx)).collect();
    assert_eq!(
        user_indices.len(),
        3,
        "expected id BTree index plus key-property and vector indices"
    );
}

#[tokio::test]
#[serial]
async fn load_commit_creates_inverted_indices_for_string_annotations() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_search_db(&dir).await;

    let ds = snapshot_main(&db)
        .await
        .unwrap()
        .open_dataset("node:Doc")
        .await
        .unwrap();
    let indices = ds.load_indices().await.unwrap();
    let user_indices: Vec<_> = indices.iter().filter(|idx| !is_system_index(idx)).collect();
    assert_eq!(
        user_indices.len(),
        4,
        "expected id BTree index plus key-property and title/body inverted indices"
    );
}

const ANALYZER_SCHEMA: &str = r#"
node Doc {
    slug: String @key
    body: String @index
}
node Note {
    slug: String @key
    body: String @index
}
"#;

const ANALYZER_QUERIES: &str = r#"
query docs($q: String) {
    match { $d: Doc search($d.body, $q) }
    return { $d.slug }
}
query notes($q: String) {
    match { $n: Note search($n.body, $q) }
    return { $n.slug }
}
"#;

/// A full-text call answers with the index's analyzer after every data write,
/// before any reconciliation: a table's first rows, an overwrite load (a Lance
/// overwrite drops every index), and a type's first rows on a branch. Lance
/// applies the analyzer only through a segment of the index, and with none its
/// flat path tokenizes bare, so "deep" would miss "Deep Learning".
#[tokio::test]
async fn full_text_analyzer_holds_after_first_rows_and_overwrites_issue_904() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, ANALYZER_SCHEMA).await.unwrap());
    let rows = |kind: &str, prefix: &str| {
        format!(
            "{{\"type\":\"{kind}\",\"data\":{{\"slug\":\"{prefix}1\",\"body\":\"Deep Learning\"}}}}\n\
             {{\"type\":\"{kind}\",\"data\":{{\"slug\":\"{prefix}2\",\"body\":\"deep dive\"}}}}"
        )
    };
    let hits = |branch: &'static str, query: &'static str| {
        let db = &db;
        async move {
            first_column_sorted(
                &query_branch(
                    db,
                    branch,
                    ANALYZER_QUERIES,
                    query,
                    &params(&[("q", "deep")]),
                )
                .await
                .unwrap(),
            )
        }
    };

    db.load("main", &rows("Doc", "d"), LoadMode::Replace)
        .await
        .unwrap();
    assert_eq!(hits("main", "docs").await, ["d1", "d2"], "first rows");

    db.ensure_indices_as(None).await.unwrap();
    db.load("main", &rows("Doc", "d"), LoadMode::Overwrite)
        .await
        .unwrap();
    assert_eq!(hits("main", "docs").await, ["d1", "d2"], "overwrite");

    db.branch_create("feature").await.unwrap();
    db.load("feature", &rows("Note", "n"), LoadMode::Replace)
        .await
        .unwrap();
    assert_eq!(
        hits("feature", "notes").await,
        ["n1", "n2"],
        "a type's first rows on a branch"
    );
}

/// A full-text call refuses a declared index that has no segment at the
/// query's snapshot, rather than answering with Lance's bare, case-sensitive
/// tokenizer: a table version written before writers declared the analyzer
/// is this case, built here with a raw Lance append to the table's creation
/// version, published without index work. Planning and explain refuse alike
/// (`FullTextIndexRequired`, before any scan); building the declared index
/// lifts the refusal, and the call then folds case.
#[cfg(feature = "failpoints")]
#[tokio::test]
async fn a_full_text_index_with_no_segment_refuses_the_call_issue_747() {
    use lance::index::DatasetIndexExt;
    use omnigraph::db::ReadTarget;
    use omnigraph::error::OmniError;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, ANALYZER_SCHEMA).await.unwrap());
    let entry = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Doc")
        .unwrap()
        .clone();
    let mut raw = lance::Dataset::open(&format!("{uri}/{}", entry.dataset_path))
        .await
        .unwrap();
    assert_eq!(raw.version().version, entry.published_dataset_version);
    let body = raw.schema().field("body").unwrap().id;
    assert!(
        !raw.load_indices()
            .await
            .unwrap()
            .iter()
            .any(|index| index.fields.contains(&body)),
        "the creation version declares no segment on `body`"
    );
    let schema = std::sync::Arc::new(arrow_schema::Schema::from(raw.schema()));
    let column = |values: [&str; 2]| {
        std::sync::Arc::new(StringArray::from(values.to_vec())) as arrow_array::ArrayRef
    };
    let columns = schema
        .fields()
        .iter()
        .map(|field| match field.name().as_str() {
            "__id" | "slug" => column(["d1", "d2"]),
            "body" => column(["Deep Learning", "deep dive"]),
            other => panic!("unexpected `Doc` field {other}"),
        })
        .collect::<Vec<_>>();
    lance_append_inline(
        &mut raw,
        arrow_array::RecordBatch::try_new(schema, columns).unwrap(),
    )
    .await;
    db.failpoint_publish_table_head_without_index_rebuild_for_test("main", "node:Doc", None)
        .await
        .unwrap();

    let deep = params(&[("q", "deep")]);
    let refused = |error: OmniError| match error {
        OmniError::FullTextIndexRequired { index } => assert_eq!(index, "Doc.body"),
        other => panic!("an index with no segment answered or failed otherwise: {other}"),
    };
    refused(
        query_branch(&db, "main", ANALYZER_QUERIES, "docs", &deep)
            .await
            .unwrap_err(),
    );
    refused(
        db.explain_query(ReadTarget::branch("main"), ANALYZER_QUERIES, "docs", &deep)
            .await
            .unwrap_err(),
    );

    db.ensure_indices_as(None).await.unwrap();
    assert_eq!(
        first_column_sorted(
            &query_branch(&db, "main", ANALYZER_QUERIES, "docs", &deep)
                .await
                .unwrap()
        ),
        ["d1", "d2"],
        "the built index folds case"
    );
}

#[cfg(feature = "failpoints")]
const ISSUE_1297_QUERIES: &str = r#"
query nearest_scored($q: Vector(2)) {
    match { $d: Doc }
    return { $d.slug, nearest($d.embedding, $q) as distance }
    order { nearest($d.embedding, $q) }
    limit 10
}
"#;

/// Issue #1297: a `Doc` graph whose `embedding` index is replaced by one the
/// engine never builds (`params`), through `publish_foreign_vector_index`.
#[cfg(feature = "failpoints")]
async fn issue_1297_docs_under_a_foreign_index(
    uri: &str,
    docs: &[(String, [f32; 2])],
    params: lance::index::vector::VectorIndexParams,
) -> Session {
    let schema = r#"
node Doc {
    slug: String @key
    embedding: Vector(2) @index
}
"#;
    let seed = docs
        .iter()
        .map(|(slug, [x, y])| {
            format!(r#"{{"type":"Doc","data":{{"slug":"{slug}","embedding":[{x:?},{y:?}]}}}}"#)
        })
        .collect::<Vec<_>>()
        .join("\n");
    let db = session(Omnigraph::init(uri, schema).await.unwrap());
    db.load_jsonl(&seed, LoadMode::Overwrite).await.unwrap();
    db.ensure_indices_as(None).await.unwrap();
    publish_foreign_vector_index(&db, uri, "node:Doc", "embedding", &params).await;
    db
}

#[cfg(feature = "failpoints")]
fn issue_1297_distances(result: &QueryResult) -> Vec<f32> {
    let batch = result.concat_batches().unwrap();
    let column = batch.column_by_name("distance").unwrap();
    column
        .as_any()
        .downcast_ref::<arrow_array::Float32Array>()
        .unwrap_or_else(|| panic!("distance is F32, got {:?}", column.data_type()))
        .values()
        .to_vec()
}

/// Issue #1297: `nearest` ranks by squared L2 whatever metric the vector
/// index on disk was built with. A cosine index ranks `far` (same direction
/// as the query) first; L2 ranks it last.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn nearest_ranks_by_l2_over_a_cosine_index_issue_1297() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let docs = [
        ("near".to_string(), [1.0, 0.2]),
        ("mid".to_string(), [0.5, 0.5]),
        ("far".to_string(), [10.0, 0.0]),
    ];
    let db = issue_1297_docs_under_a_foreign_index(
        uri,
        &docs,
        lance::index::vector::VectorIndexParams::ivf_flat(
            1,
            lance_linalg::distance::MetricType::Cosine,
        ),
    )
    .await;

    let result = query_main(
        &db,
        ISSUE_1297_QUERIES,
        "nearest_scored",
        &vector_param("$q", &[1.0, 0.0]),
    )
    .await
    .unwrap();

    assert_eq!(
        result_slugs(&result),
        ["near", "mid", "far"],
        "ranked by L2, not by the index's cosine metric"
    );
    let distances = issue_1297_distances(&result);
    let expected = [0.04_f32, 0.5, 81.0];
    for (got, want) in distances.iter().zip(expected) {
        assert!(
            (got - want).abs() <= want * 1e-5,
            "squared L2 distances {distances:?}, expected {expected:?}"
        );
    }
    assert!(result.ranking().unwrap().exhaustive);
}

/// Issue #1297: a compressed (scalar-quantized) L2 index scores
/// approximations, so searching all of its partitions is not exact. The
/// engine must return the exact top `k` and squared L2 distances, and report
/// the ranking exhaustive only when it is.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn nearest_stays_exact_over_a_quantized_index_issue_1297() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let docs: Vec<(String, [f32; 2])> = (0..300)
        .map(|row| {
            let x = (row as f32 * 0.618_034).fract() * 100.0;
            let y = (row as f32 * 0.414_213_6).fract() * 100.0;
            (format!("d{row:03}"), [x, y])
        })
        .collect();
    let db = issue_1297_docs_under_a_foreign_index(
        uri,
        &docs,
        lance::index::vector::VectorIndexParams::with_ivf_sq_params(
            lance_linalg::distance::MetricType::L2,
            lance_index::vector::ivf::IvfBuildParams::new(1),
            lance_index::vector::sq::builder::SQBuildParams::default(),
        ),
    )
    .await;

    let query = [37.3_f32, 61.9];
    let mut exact: Vec<(f32, String)> = docs
        .iter()
        .map(|(slug, [x, y])| {
            let (dx, dy) = (x - query[0], y - query[1]);
            (dx * dx + dy * dy, slug.clone())
        })
        .collect();
    exact.sort_by(|a, b| a.0.total_cmp(&b.0));
    exact.truncate(10);

    let result = query_main(
        &db,
        ISSUE_1297_QUERIES,
        "nearest_scored",
        &vector_param("$q", &query),
    )
    .await
    .unwrap();

    assert_eq!(
        result_slugs(&result),
        exact
            .iter()
            .map(|(_, slug)| slug.clone())
            .collect::<Vec<_>>(),
        "the exact ten nearest, not the quantized index's approximation"
    );
    let distances = issue_1297_distances(&result);
    for (got, (want, slug)) in distances.iter().zip(&exact) {
        assert!(
            (got - want).abs() <= want.max(1.0) * 1e-4,
            "{slug}: distance {got}, exact squared L2 {want}"
        );
    }
    assert!(result.ranking().unwrap().exhaustive);
}

// ─── BM25 statistics over live rows ────────────────────────────────────────

const LIVE_CORPUS_SCHEMA: &str = r#"
node Doc {
    slug: String @key
    text: String? @index
    n: I64
}
node Tag {
    slug: String @key
}
edge Tagged: Doc -> Tag
"#;

const LIVE_CORPUS_QUERIES: &str = r#"
query plain($q: String) {
    match { $d: Doc }
    return { $d.slug, bm25($d.text, $q) as score }
    order { bm25($d.text, $q) }
}
query compared($q: String) {
    match { $d: Doc $d.n >= 3 }
    return { $d.slug, bm25($d.text, $q) as score }
    order { bm25($d.text, $q) }
}
query searched($q: String) {
    match { $d: Doc search($d.text, "alpha") }
    return { $d.slug, bm25($d.text, $q) as score }
    order { bm25($d.text, $q) }
}
query fuzzed($q: String) {
    match { $d: Doc fuzzy($d.text, "alpho", 1) }
    return { $d.slug, bm25($d.text, $q) as score }
    order { bm25($d.text, $q) }
}
query scoped($q: String) {
    match {
        $t: Tag { slug: "even" }
        $d tagged $t
    }
    return { $d.slug, bm25($d.text, $q) as score }
    order { bm25($d.text, $q) }
}
query fused($q: String) {
    match { $d: Doc }
    return { $d.slug, rrf(bm25($d.text, $q), bm25($d.text, "delta gamma")) as score }
    order { rrf(bm25($d.text, $q), bm25($d.text, "delta gamma")) }
    limit 100
}
query matching($q: String) {
    match { $d: Doc search($d.text, $q) }
    return { $d.slug }
}
query fuzzy_terms($q: String, $k: I64) {
    match { $d: Doc fuzzy($d.text, $q, $k) }
    return { $d.slug }
}
"#;

const LIVE_CORPUS_MUTATIONS: &str = r#"
query add($slug: String, $text: String) { insert Doc { slug: $slug, text: $text, n: 9 } }
query rewrite($slug: String, $text: String) { update Doc set { text: $text } where slug = $slug }
query clear($slug: String, $none: String?) { update Doc set { text: $none } where slug = $slug }
query renumber($slug: String) { update Doc set { n: 40 } where slug = $slug }
query drop($slug: String) { delete Doc where slug = $slug }
query drop_most() { delete Doc where n < 5 }
"#;

/// Text `at` of a small vocabulary: 0 to 39 words, some of them stop words,
/// capitalized or inflected, so documents differ in length and term counts.
fn live_corpus_text(at: usize) -> String {
    const WORDS: [&str; 12] = [
        "alpha", "Beta", "gammas", "delta", "the", "running", "epsilon", "of", "beta", "alphas",
        "zeta", "Delta",
    ];
    let mut state = at.wrapping_mul(2_654_435_761) ^ 0x9e37;
    (0..at * 7 % 40)
        .map(|_| {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345) & 0x7fff_ffff;
            WORDS[(state >> 16) % WORDS.len()]
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// A BM25 score is a function of the live rows (contract `E7`): after every
/// kind of write and after `optimize`, the scores on `main` are, bit for bit,
/// those of a branch whose full-text index was just rebuilt from the same
/// rows. Every form that ranks by `bm25` is compared, and the document that
/// is left out of the statistics differs per step: deleted, moved to a new
/// fragment, patched in place, set to null, compacted away.
#[tokio::test]
#[serial]
async fn bm25_scores_do_not_change_when_the_index_is_rebuilt() {
    use omnigraph::instrumentation::{QueryMemoryProbes, with_query_memory_probes};
    type Mutation = (&'static str, &'static [(&'static str, &'static str)]);

    let mut data = String::from("{\"type\":\"Tag\",\"data\":{\"slug\":\"even\"}}\n");
    for at in 0..60 {
        let text = match at {
            7 => "null".to_string(),
            8 => "\"the of\"".to_string(),
            _ => format!("{:?}", live_corpus_text(at)),
        };
        data.push_str(&format!(
            "{{\"type\":\"Doc\",\"data\":{{\"slug\":\"d{at:02}\",\"text\":{text},\"n\":{}}}}}\n",
            at % 7
        ));
        if at % 2 == 0 {
            data.push_str(&format!(
                "{{\"edge\":\"Tagged\",\"from\":\"d{at:02}\",\"to\":\"even\"}}\n"
            ));
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, LIVE_CORPUS_SCHEMA).await.unwrap());
    db.load_jsonl(&data, LoadMode::Overwrite).await.unwrap();
    db.ensure_indices_as(None).await.unwrap();

    async fn answers(db: &Session, branch: &str) -> Vec<(String, arrow_array::RecordBatch)> {
        // Terms repeat once analyzed ("Alphas" and "alpha" are one stem), and a
        // query may name thousands of words no document holds.
        let many = format!(
            "Alphas alpha BETA beta delta {} running Running",
            (0..2_000)
                .map(|at| format!("absent{at}"))
                .collect::<Vec<_>>()
                .join(" ")
        );
        let mut out = Vec::new();
        for name in ["plain", "compared", "searched", "fuzzed", "scoped", "fused"] {
            for text in [
                "alpha",
                "delta beta",
                "zeta alpha beta delta running epsilon gamma",
                "beta beta alpha the unknown",
                many.as_str(),
            ] {
                let result = query_branch(
                    db,
                    branch,
                    LIVE_CORPUS_QUERIES,
                    name,
                    &params(&[("$q", text)]),
                )
                .await
                .unwrap_or_else(|error| panic!("{name} {text:.40} on {branch}: {error}"));
                let rows = result.concat_batches().unwrap();
                assert!(rows.num_rows() > 0, "{name} {branch}: {text:.40}");
                out.push((format!("{name} {text:.40}"), rows));
            }
        }
        out
    }

    async fn compare(db: &Session, at: usize, state: &str) {
        let branch = format!("rebuilt-{at}");
        db.branch_create(&branch).await.unwrap();
        db.rebuild_full_text_indices_on_as(&branch, None)
            .await
            .unwrap();
        for ((query, main), (_, rebuilt)) in answers(db, "main")
            .await
            .into_iter()
            .zip(answers(db, &branch).await)
        {
            assert_eq!(
                main.columns(),
                rebuilt.columns(),
                "{state} (step {at}): {query}"
            );
        }
    }

    let steps: [(&str, &[Mutation]); 9] = [
        ("indexed", &[]),
        (
            "deleted",
            &[("drop", &[("$slug", "d05")]), ("drop", &[("$slug", "d39")])],
        ),
        (
            "appended",
            &[
                (
                    "add",
                    &[("$slug", "e1"), ("$text", "alpha beta beta delta")],
                ),
                ("add", &[("$slug", "e2"), ("$text", "the of")]),
            ],
        ),
        (
            "rewritten",
            &[
                (
                    "rewrite",
                    &[("$slug", "d11"), ("$text", "gamma zeta alpha")],
                ),
                ("rewrite", &[("$slug", "e1"), ("$text", "running delta")]),
                ("clear", &[("$slug", "d17")]),
            ],
        ),
        ("renumbered", &[("renumber", &[("$slug", "d23")])]),
        ("optimized", &[]),
        (
            "deleted again",
            &[("drop", &[("$slug", "e1")]), ("drop", &[("$slug", "d11")])],
        ),
        ("optimized", &[]),
        ("mostly deleted", &[("drop_most", &[])]),
    ];
    let mut checked = Vec::new();
    for (at, (state, mutations)) in steps.iter().enumerate() {
        for (name, values) in *mutations {
            mutate_main(&db, LIVE_CORPUS_MUTATIONS, name, &params(values))
                .await
                .unwrap();
        }
        if *state == "optimized" {
            db.optimize_as(None, Default::default()).await.unwrap();
        }
        let probes = QueryMemoryProbes::default();
        with_query_memory_probes(
            probes.clone(),
            query_main(
                &db,
                LIVE_CORPUS_QUERIES,
                "plain",
                &params(&[("$q", "alpha")]),
            ),
        )
        .await
        .unwrap();
        checked.extend(
            probes
                .execution_metrics()
                .iter()
                .filter_map(|metric| metric.values.get("bm25_rows_checked").copied()),
        );
        compare(&db, at, state).await;
    }
    // The manifest proves the first state. Later the rows looked up are the
    // ids outside the index's live rows (64 assigned by the end), or its live
    // rows once those are fewer.
    assert_eq!(checked, [0, 2, 4, 6, 7, 7, 7, 7, 15]);

    // A flat document of length 257 would round down to 256 under Lance's
    // quantized norms. Compare its score before and after it gains postings.
    let long = format!("alpha {}", "beta ".repeat(256));
    mutate_main(
        &db,
        LIVE_CORPUS_MUTATIONS,
        "add",
        &params(&[("$slug", "long"), ("$text", &long)]),
    )
    .await
    .unwrap();
    compare(&db, steps.len(), "long flat document").await;

    // Reproducible churn across both indexed and residual rows.
    let mut seed = 0x517c_c1b7_u32;
    for at in 1..=6 {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let slug = format!("d{:02}", 7 * (seed % 8) + 6);
        let text = live_corpus_text((seed >> 16) as usize);
        mutate_main(
            &db,
            LIVE_CORPUS_MUTATIONS,
            "rewrite",
            &params(&[("$slug", &slug), ("$text", &text)]),
        )
        .await
        .unwrap();
        if seed.count_ones().is_multiple_of(2) {
            db.optimize_as(None, Default::default()).await.unwrap();
        }
        compare(&db, steps.len() + at, &slug).await;
    }
}

/// Rebuilding an index cannot catch a tokenizer or scoring change shared by
/// both plans. Start from recorded terms and compute the answers independently.
// contract: E7
#[tokio::test]
#[serial]
async fn lexical_answers_follow_the_recorded_terms_across_index_coverage() {
    use std::collections::BTreeMap;

    use arrow_array::{cast::AsArray, types::Float32Type};
    use omnigraph::db::IndexState;

    #[derive(serde::Deserialize)]
    struct Fixture {
        cases: Vec<(String, Vec<String>)>,
    }

    // Full edit distance over scalar values, without the predicate's pruning.
    fn distance(a: &str, b: &str) -> usize {
        let b: Vec<_> = b.chars().collect();
        let mut prev: Vec<_> = (0..=b.len()).collect();
        for (i, c) in a.chars().enumerate() {
            let mut row = vec![i + 1];
            for (j, other) in b.iter().enumerate() {
                let replace = prev[j] + usize::from(c != *other);
                row.push(replace.min(row[j] + 1).min(prev[j + 1] + 1));
            }
            prev = row;
        }
        prev[b.len()]
    }

    // Every input is both a stored text and a query. A term can contain a
    // space, and a term repeated in a query contributes once per occurrence.
    let fixture: Fixture = serde_json::from_str(include_str!(
        "../../omnigraph-core/fixtures/fts_analyzer_terms.json"
    ))
    .unwrap();
    let slug = |at| format!("d{at}");
    let mut docs = BTreeMap::new();
    let mut seed = String::new();
    for (at, (text, terms)) in fixture.cases.iter().enumerate() {
        let slug = slug(at);
        let row = serde_json::json!({
            "type": "Doc",
            "data": {"slug": slug, "text": text, "n": 0}
        });
        seed.push_str(&row.to_string());
        seed.push('\n');
        if !terms.is_empty() {
            docs.insert(slug, terms);
        }
    }
    seed.push_str(r#"{"type":"Doc","data":{"slug":"absent","text":null,"n":0}}"#);

    let n = docs.len();
    let mean = docs.values().map(|doc| doc.len()).sum::<usize>() as f64 / n as f64;
    let mut cases = Vec::new();
    for (text, query) in &fixture.cases {
        let mut hits: [Vec<&str>; 3] = Default::default();
        let mut scores = BTreeMap::new();
        for (slug, doc) in &docs {
            let edits = doc
                .iter()
                .flat_map(|t| query.iter().map(move |q| distance(t, q)))
                .min();
            for (budget, matches) in hits.iter_mut().enumerate() {
                if edits.is_some_and(|d| d <= budget) {
                    matches.push(slug.as_str());
                }
            }
            if edits != Some(0) {
                continue;
            }
            let norm = 1.2 * (0.25 + 0.75 * doc.len() as f64 / mean);
            let score = query
                .iter()
                .map(|term| {
                    let df = docs.values().filter(|d| d.contains(term)).count();
                    let tf = doc.iter().filter(|t| *t == term).count() as f64;
                    let idf = (((n - df) as f64 + 0.5) / (df as f64 + 0.5)).ln_1p();
                    idf * 2.2 * tf / (tf + norm)
                })
                .sum::<f64>();
            scores.insert(slug.as_str(), score);
        }
        cases.push((text, hits, scores));
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, LIVE_CORPUS_SCHEMA).await.unwrap());
    db.load_jsonl(&seed, LoadMode::Overwrite).await.unwrap();

    let mut scanned = Vec::new();
    // Full coverage with a deletion file still needs a live-row mask.
    for (state, has_deletions) in [
        (IndexState::Missing, false),
        (IndexState::Current, false),
        (IndexState::Lagging, true),
        (IndexState::Current, true),
    ] {
        if state == IndexState::Lagging {
            // Train on an older value, then restore the document outside the
            // index. The reader must ignore stale postings and statistics.
            let original = "Hello WORLD hello World";
            let at = fixture
                .cases
                .iter()
                .position(|(text, _)| text == original)
                .unwrap();
            let key = slug(at);
            let rewrite = |text| params(&[("$slug", &key), ("$text", text)]);
            mutate_main(&db, LIVE_CORPUS_MUTATIONS, "rewrite", &rewrite("not once"))
                .await
                .unwrap();
            db.rebuild_full_text_indices_on_as("main", None)
                .await
                .unwrap();
            mutate_main(&db, LIVE_CORPUS_MUTATIONS, "rewrite", &rewrite(original))
                .await
                .unwrap();
        } else if state == IndexState::Current {
            db.rebuild_full_text_indices_on_as("main", None)
                .await
                .unwrap();
        }
        let report = db.index_status("main", None).await.unwrap();
        let index = report
            .indexes
            .iter()
            .find(|index| index.property == "text")
            .unwrap();
        assert_eq!(index.state, state, "{index:?}");
        let total = fixture.cases.len() as u64 + 1;
        let covered = index.entities_indexed.unwrap();
        assert_eq!(covered + index.entities_unindexed.unwrap(), total);
        assert_eq!(covered == 0, state == IndexState::Missing, "{index:?}");
        assert_eq!(covered == total, state == IndexState::Current, "{index:?}");

        let dataset = open_pinned_dataset_for_test(&db, "main", "node:Doc").await;
        assert_eq!(
            dataset
                .manifest()
                .fragments
                .iter()
                .any(|f| f.deletion_file.is_some()),
            has_deletions,
            "{index:?}"
        );
        for (i, (text, hits, expected_scores)) in cases.iter().enumerate() {
            let context = format!("{state:?} deletions={has_deletions} {text:?}");
            let args = params(&[("$q", text)]);
            let matches = query_main(&db, LIVE_CORPUS_QUERIES, "matching", &args)
                .await
                .unwrap();
            assert_eq!(first_column_sorted(&matches), hits[0], "search {context}");
            for (budget, expected) in hits.iter().enumerate() {
                let args = mixed_params(&[("$q", text)], &[("$k", budget as i64)]);
                let found = query_main(&db, LIVE_CORPUS_QUERIES, "fuzzy_terms", &args)
                    .await
                    .unwrap();
                assert_eq!(
                    &first_column_sorted(&found),
                    expected,
                    "fuzzy {budget} {context}"
                );
            }
            let result = query_main(&db, LIVE_CORPUS_QUERIES, "plain", &args)
                .await
                .unwrap();
            let batch = result.concat_batches().unwrap();
            // Allow F32 rounding against the formula, none between plans.
            if state != IndexState::Missing {
                assert_eq!(batch.columns(), scanned[i], "bm25 {context}");
                continue;
            }
            assert_eq!(first_column_sorted(&result), hits[0], "bm25 {context}");
            let slugs = batch.column(0).as_string::<i32>();
            let scores = batch.column(1).as_primitive::<Float32Type>();
            assert_eq!(scores.null_count(), 0);
            for at in 0..batch.num_rows() {
                let slug = slugs.value(at);
                let expected = expected_scores[slug];
                let score = scores.value(at);
                let actual = f64::from(score);
                assert!(
                    (actual - expected).abs() <= expected * 2e-6,
                    "bm25 {slug} {context}: {actual} != {expected}"
                );
                // Adjacent F32 scores can tie in the reference. Only an exact
                // tie in the returned scores lets the document key decide.
                if at > 0 {
                    let prev = scores.value(at - 1);
                    assert!(
                        prev > score || (prev == score && slugs.value(at - 1) < slug),
                        "bm25 rank {at} {context}"
                    );
                }
            }
            scanned.push(batch.columns().to_vec());
        }
    }
}
