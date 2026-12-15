// Cross-path validator wire-up tests: each validator (enum, intra-batch
// unique, range, edge cardinality) must reject invalid data on every write
// path — JSONL load, mutation insert (node + edge where applicable),
// mutation update.

use crate::helpers;

use omnigraph::db::Omnigraph;
use omnigraph::error::OmniError;
use omnigraph::loader::LoadMode;

use crate::helpers::{count_rows, mutate_main, params};

const ENUM_SCHEMA: &str = r#"
node Person {
    name: String @key
    role: enum(admin, guest, member)
}
"#;

const ENUM_VALID_SEED: &str = r#"{"type":"Person","data":{"name":"Alice","role":"admin"}}"#;

const ENUM_MUTATIONS: &str = r#"
query insert_person($name: String, $role: String) {
    replace Person { name: $name, role: $role }
}

query set_role($name: String, $role: String) {
    match { $x: Person, $x.name = $name }
    update $x set { role: $role }
}
"#;

const RANGE_SCHEMA: &str = r#"
node Person {
    name: String @key
    age: I32?
    @range(age, 0..120)
}
"#;

const RANGE_MUTATIONS: &str = r#"
query insert_person($name: String, $age: I32) {
    replace Person { name: $name, age: $age }
}

query set_age($name: String, $age: I32) {
    match { $x: Person, $x.name = $name }
    update $x set { age: $age }
}
"#;

const UNIQUE_SCHEMA: &str = r#"
node User {
    name: String @key
    email: String?
    @unique(email)
}
"#;

const UNIQUE_MUTATIONS: &str = r#"
query insert_user($name: String, $email: String) {
    insert User { name: $name, email: $email }
}

query upsert_user($name: String, $email: String) {
    upsert User { name: $name, email: $email }
}
"#;

// A non-String `@unique` column: the committed cross-version probe must build a
// typed literal, not a stringified key, or it compares a Date32 column to a Utf8
// value (a DataFusion coercion error that breaks every write to the table).
const DATE_UNIQUE_SCHEMA: &str = r#"
node Task {
    name: String @key
    due: Date @unique
}
"#;

const CARDINALITY_SCHEMA: &str = r#"
node Person { name: String @key }
node Company { name: String @key }
edge WorksAt: Person -> Company @card(0..1)
"#;

const CARDINALITY_SEED: &str = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Company","data":{"name":"Acme"}}
{"type":"Company","data":{"name":"Beta"}}"#;

const CARDINALITY_MUTATIONS: &str = r#"
query add_employment($person: String, $company: String) {
    insert WorksAt { @src: $person, @dst: $company }
}
"#;

// A non-zero @card min so a move that vacates a src can drop it below the floor.
const CARD_MIN_SCHEMA: &str = r#"
node Person { name: String @key }
node Company { name: String @key }
edge WorksAt: Person -> Company @card(1..)
"#;

const CARD_MIN_DELETE_MUTATIONS: &str = r#"
query drop_employment($person: String) {
    match { $x: WorksAt, $x.@src = $person }
    delete $x
}
"#;

async fn init_with(schema: &str, data: &str) -> (tempfile::TempDir, omnigraph::Session) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, schema).await.unwrap());
    if !data.is_empty() {
        db.load_jsonl(data, LoadMode::Overwrite).await.unwrap();
    }
    (dir, db)
}

// ─── Vector element validation (loader surface) ─────────────────────────────

const VECTOR_SCHEMA: &str = r#"
node Doc {
    slug: String @key
    embedding: Vector(3)
}
"#;

/// iss-loader-vector-element-coercion: the loader must reject non-numeric
/// vector elements loudly (parity with the mutation path's "vector elements
/// must be numeric"), never coerce them to 0.0 — a NaN serialized as JSON
/// null (JSON has no NaN) or a string element silently zeroed the vector's
/// direction while passing every dimension check.
#[tokio::test]
async fn non_numeric_vector_element_rejected_on_jsonl_load() {
    let (_dir, db) = init_with(VECTOR_SCHEMA, "").await;

    // A null element (what json! produces for a non-finite float).
    let bad_null = r#"{"type":"Doc","data":{"slug":"d1","embedding":[0.1,null,0.3]}}"#;
    let err = db
        .load_jsonl(bad_null, LoadMode::Overwrite)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("elements must be numeric"),
        "null element must be rejected, got: {}",
        err
    );

    // A string element.
    let bad_str = r#"{"type":"Doc","data":{"slug":"d2","embedding":[0.1,"0.2",0.3]}}"#;
    let err = db
        .load_jsonl(bad_str, LoadMode::Overwrite)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("elements must be numeric"),
        "string element must be rejected, got: {}",
        err
    );

    // Pin the adjacent (existing) dimension check while we are here — no
    // loader vector validation had any coverage before this test.
    let bad_dim = r#"{"type":"Doc","data":{"slug":"d3","embedding":[0.1,0.2]}}"#;
    let err = db
        .load_jsonl(bad_dim, LoadMode::Overwrite)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("expects 3 dimensions, got 2"),
        "dimension mismatch must be rejected, got: {}",
        err
    );

    // A valid row still loads.
    let good = r#"{"type":"Doc","data":{"slug":"d4","embedding":[0.1,0.2,0.3]}}"#;
    db.load_jsonl(good, LoadMode::Overwrite).await.unwrap();
}

// ─── Enum validation ─────────────────────────────────────────────────────────

#[tokio::test]
async fn enum_rejected_on_jsonl_load() {
    let (_dir, db) = init_with(ENUM_SCHEMA, "").await;
    let bad = r#"{"type":"Person","data":{"name":"Alice","role":"superadmin"}}"#;
    let err = db.load_jsonl(bad, LoadMode::Overwrite).await.unwrap_err();
    assert!(
        err.to_string().contains("invalid enum value 'superadmin'"),
        "got: {}",
        err
    );
}

#[tokio::test]
async fn enum_rejected_on_mutation_insert() {
    let (_dir, db) = init_with(ENUM_SCHEMA, ENUM_VALID_SEED).await;
    let err = mutate_main(
        &db,
        ENUM_MUTATIONS,
        "insert_person",
        &params(&[("$name", "Bob"), ("$role", "superadmin")]),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("invalid enum value 'superadmin'"),
        "got: {}",
        err
    );
}

#[tokio::test]
async fn enum_rejected_on_mutation_update() {
    let (_dir, db) = init_with(ENUM_SCHEMA, ENUM_VALID_SEED).await;
    let err = mutate_main(
        &db,
        ENUM_MUTATIONS,
        "set_role",
        &params(&[("$name", "Alice"), ("$role", "superadmin")]),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("invalid enum value 'superadmin'"),
        "got: {}",
        err
    );
}

// ─── Range validation ────────────────────────────────────────────────────────

#[tokio::test]
async fn range_rejected_on_jsonl_load() {
    let (_dir, db) = init_with(RANGE_SCHEMA, "").await;
    let bad = r#"{"type":"Person","data":{"name":"Alice","age":250}}"#;
    let err = db.load_jsonl(bad, LoadMode::Overwrite).await.unwrap_err();
    assert!(err.to_string().contains("@range violation"), "got: {}", err);
}

#[tokio::test]
async fn range_rejected_on_mutation_insert() {
    let (_dir, db) = init_with(
        RANGE_SCHEMA,
        r#"{"type":"Person","data":{"name":"Alice","age":30}}"#,
    )
    .await;
    let err = mutate_main(
        &db,
        RANGE_MUTATIONS,
        "insert_person",
        &helpers::mixed_params(&[("$name", "Bob")], &[("$age", 250)]),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("@range violation"), "got: {}", err);
}

#[tokio::test]
async fn range_rejected_on_mutation_update() {
    let (_dir, db) = init_with(
        RANGE_SCHEMA,
        r#"{"type":"Person","data":{"name":"Alice","age":30}}"#,
    )
    .await;
    let err = mutate_main(
        &db,
        RANGE_MUTATIONS,
        "set_age",
        &helpers::mixed_params(&[("$name", "Alice")], &[("$age", 250)]),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("@range violation"), "got: {}", err);
}

// ─── Intra-batch unique validation ───────────────────────────────────────────

#[tokio::test]
async fn intra_batch_unique_rejected_on_jsonl_load() {
    let (_dir, db) = init_with(UNIQUE_SCHEMA, "").await;
    let bad = r#"{"type":"User","data":{"name":"Alice","email":"dup@example.com"}}
{"type":"User","data":{"name":"Bob","email":"dup@example.com"}}"#;
    let err = db.load_jsonl(bad, LoadMode::Overwrite).await.unwrap_err();
    assert!(
        err.to_string().contains("@unique violation on User.email"),
        "got: {}",
        err
    );
}

// Single-row mutation insert can't violate INTRA-BATCH uniqueness (one row).
// CROSS-VERSION uniqueness against already-committed rows IS now enforced on the
// mutation path via the unified evaluator (#1/#2); the loader path's
// cross-version check lands with the loader migration.

/// Cross-version uniqueness, closed by the write-path evaluator migration:
/// two SEPARATE mutations inserting distinct rows with the same `@unique` value —
/// the second is rejected against the committed first (previously a gap).
#[tokio::test]
async fn cross_version_unique_rejected_on_mutation_insert() {
    let (_dir, db) = init_with(UNIQUE_SCHEMA, "").await;
    mutate_main(
        &db,
        UNIQUE_MUTATIONS,
        "insert_user",
        &params(&[("$name", "Bob"), ("$email", "dup@example.com")]),
    )
    .await
    .unwrap();
    let err = mutate_main(
        &db,
        UNIQUE_MUTATIONS,
        "insert_user",
        &params(&[("$name", "Carol"), ("$email", "dup@example.com")]),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("@unique violation on User.email"),
        "got: {}",
        err
    );
}

/// Upserting a key with its own unique value excludes the committed same-id holder.
#[tokio::test]
async fn upsert_existing_key_is_not_a_unique_violation() {
    let (_dir, db) = init_with(UNIQUE_SCHEMA, "").await;
    let values = params(&[("$name", "Alice"), ("$email", "alice@example.com")]);
    mutate_main(&db, UNIQUE_MUTATIONS, "insert_user", &values)
        .await
        .unwrap();
    mutate_main(&db, UNIQUE_MUTATIONS, "upsert_user", &values)
        .await
        .expect("a row can keep its unique value");
    assert_eq!(count_rows(&db, "node:User").await, 1);
}

// ─── Cross-version uniqueness + RI on the LOADER path (Slice 3) ───────────────

const RI_SCHEMA: &str = r#"
node Person { name: String @key }
edge Knows: Person -> Person
"#;

/// Cross-version uniqueness is now enforced on the bulk-load path too: a second
/// Append load duplicating a committed `@unique` value is rejected. The second
/// load carries a MULTI-ROW batch (one colliding row + one clean row) so it
/// exercises the batched committed probe (one scan for the whole key set, the
/// colliding key found in the returned map) and load atomicity (the clean row
/// must not survive the rejected load).
#[tokio::test]
async fn cross_version_unique_rejected_on_append_load() {
    let (_dir, db) = init_with(UNIQUE_SCHEMA, "").await;
    db.load_jsonl(
        r#"{"type":"User","data":{"name":"Bob","email":"dup@example.com"}}"#,
        LoadMode::Insert,
    )
    .await
    .unwrap();
    let err = db
        .load_jsonl(
            r#"{"type":"User","data":{"name":"Carol","email":"dup@example.com"}}
{"type":"User","data":{"name":"Dave","email":"dave@example.com"}}"#,
            LoadMode::Insert,
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("@unique violation on User.email"),
        "got: {}",
        err
    );
    // Atomicity: the clean sibling row was rejected with the batch.
    assert_eq!(
        count_rows(&db, "node:User").await,
        1,
        "rejected load must not commit its clean sibling row"
    );
}

/// Fix D: the cross-version `@unique` probe must use a typed literal on a
/// non-String column. A second-version row colliding with a committed `Date`
/// value must surface a proper `@unique` violation — not a Date32-vs-Utf8
/// coercion error (the red symptom before the fix).
#[tokio::test]
async fn cross_version_unique_rejected_on_date_column() {
    let (_dir, db) = init_with(DATE_UNIQUE_SCHEMA, "").await;
    db.load_jsonl(
        r#"{"type":"Task","data":{"name":"T1","due":"2026-06-29"}}"#,
        LoadMode::Insert,
    )
    .await
    .unwrap();
    let err = db
        .load_jsonl(
            r#"{"type":"Task","data":{"name":"T2","due":"2026-06-29"}}"#,
            LoadMode::Insert,
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("@unique violation on Task.due"),
        "got: {}",
        err
    );
}

/// Fix D companion: a non-colliding write to a `Date @unique` table must
/// succeed. Before the fix the committed probe raised a coercion error for
/// ANY second write (it compared Date32 to a Utf8 literal regardless of a
/// match), so this happy path failed too.
#[tokio::test]
async fn noncolliding_write_to_date_unique_column_succeeds() {
    let (_dir, db) = init_with(DATE_UNIQUE_SCHEMA, "").await;
    db.load_jsonl(
        r#"{"type":"Task","data":{"name":"T1","due":"2026-06-29"}}"#,
        LoadMode::Insert,
    )
    .await
    .unwrap();
    db.load_jsonl(
        r#"{"type":"Task","data":{"name":"T2","due":"2026-07-01"}}"#,
        LoadMode::Insert,
    )
    .await
    .expect("a distinct Date value must not collide and must not raise a coercion error");
    assert_eq!(count_rows(&db, "node:Task").await, 2);
}

/// Fix B: a Replace load that MOVES an edge to a new src must recount the OLD
/// src. Moving Alice's only WorksAt to Bob drops Alice to zero, below
/// @card(1..). Before the fix only the new src (Bob) was in the affected set,
/// so Alice's underflow was missed and the load silently succeeded.
#[tokio::test]
async fn replace_load_edge_src_move_rechecks_vacated_src_cardinality() {
    let seed = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Person","data":{"name":"Bob"}}
{"type":"Company","data":{"name":"Acme"}}
{"edge":"WorksAt","id":"E1","from":"Alice","to":"Acme","data":{}}
{"edge":"WorksAt","id":"E2","from":"Bob","to":"Acme","data":{}}"#;
    let (_dir, db) = init_with(CARD_MIN_SCHEMA, seed).await;

    let err = db
        .load_jsonl(
            r#"{"edge":"WorksAt","id":"E1","from":"Bob","to":"Acme","data":{}}"#,
            LoadMode::Replace,
        )
        .await
        .expect_err("moving Alice's only edge to Bob drops Alice below @card(1..)");
    assert!(
        err.to_string().contains("@card violation") && err.to_string().contains("Alice"),
        "got: {}",
        err
    );
}

/// Fix A: a Replace load batch listing the same edge id twice with different srcs
/// must be counted ONCE (commit dedupes by id, last-wins). Alice keeps her one
/// committed edge and Bob gets the (deduped) E1, both within @card(0..1), so the
/// load must succeed. Before the fix E1 was counted under both srcs, giving
/// Alice a phantom second edge and a spurious max violation.
#[tokio::test]
async fn replace_load_duplicate_edge_id_counts_once_per_card() {
    let seed = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Person","data":{"name":"Bob"}}
{"type":"Company","data":{"name":"Acme"}}
{"type":"Company","data":{"name":"Beta"}}
{"edge":"WorksAt","id":"E0","from":"Alice","to":"Acme","data":{}}"#;
    let (_dir, db) = init_with(CARDINALITY_SCHEMA, seed).await;

    // Same edge id E1 under two srcs in one batch: commit keeps the last
    // (Bob->Beta). Alice stays at her one committed edge (E0).
    let batch = r#"{"edge":"WorksAt","id":"E1","from":"Alice","to":"Beta","data":{}}
{"edge":"WorksAt","id":"E1","from":"Bob","to":"Beta","data":{}}"#;
    db.load_jsonl(batch, LoadMode::Replace)
        .await
        .expect("a deduped edge id must not double-count Alice into a @card(0..1) violation");
    assert_eq!(count_rows(&db, "edge:WorksAt").await, 2);
}

/// A direct edge DELETE must recount the source it empties. Deleting Alice's
/// only WorksAt drops her to zero, below @card(1..), and must be rejected.
/// Deletes stage as predicates (absent from the constructive change-set), so
/// before the fix the mutation committed without any cardinality check — while
/// the merge path, which carries deleted_ids, would have caught it.
#[tokio::test]
async fn mutation_delete_edge_below_card_min_rejected() {
    let seed = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Company","data":{"name":"Acme"}}
{"edge":"WorksAt","id":"E1","from":"Alice","to":"Acme","data":{}}"#;
    let (_dir, db) = init_with(CARD_MIN_SCHEMA, seed).await;

    let err = mutate_main(
        &db,
        CARD_MIN_DELETE_MUTATIONS,
        "drop_employment",
        &params(&[("$person", "Alice")]),
    )
    .await
    .expect_err("deleting Alice's only WorksAt drops her below @card(1..)");
    assert!(
        err.to_string().contains("@card violation") && err.to_string().contains("Alice"),
        "got: {}",
        err
    );
    assert_eq!(
        count_rows(&db, "edge:WorksAt").await,
        1,
        "the rejected delete must not have removed the edge"
    );
}

/// A non-zero @card minimum counts every source node a load writes, not only
/// the sources whose edges it touches: Bob arrives with no WorksAt beside
/// Carol, who arrives with hers, and the load must be refused for Bob. Before
/// the fix only the sources of delta edges (Carol) were counted, so Bob
/// published below the minimum.
#[tokio::test]
async fn jsonl_load_refuses_a_source_node_without_its_required_edge() {
    let seed = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Company","data":{"name":"Acme"}}
{"edge":"WorksAt","id":"E1","from":"Alice","to":"Acme","data":{}}"#;
    let (_dir, db) = init_with(CARD_MIN_SCHEMA, seed).await;

    for mode in [LoadMode::Insert, LoadMode::Replace] {
        let err = db
            .load_jsonl(
                r#"{"type":"Person","data":{"name":"Bob"}}
{"type":"Person","data":{"name":"Carol"}}
{"edge":"WorksAt","id":"E3","from":"Carol","to":"Acme","data":{}}"#,
                mode,
            )
            .await
            .expect_err("Bob is written with no WorksAt, below @card(1..)");
        assert_eq!(
            err.to_string(),
            "@card violation on edge WorksAt: source 'Bob' has 0 edges (min 1)",
            "{mode:?}"
        );
    }
    // A load of the node alone is refused the same way.
    let err = db
        .load_jsonl(
            r#"{"type":"Person","data":{"name":"Bob"}}"#,
            LoadMode::Insert,
        )
        .await
        .expect_err("a source node loaded without its edges is below @card(1..)");
    assert!(
        err.to_string().contains("source 'Bob' has 0 edges (min 1)"),
        "got: {err}"
    );
    assert_eq!(
        count_rows(&db, "node:Person").await,
        1,
        "no refused row was published"
    );
    assert_eq!(count_rows(&db, "edge:WorksAt").await, 1);

    // The same node with its edge in the same load is admitted, and a re-upsert
    // of a node that keeps its committed edge passes.
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"Bob"}}
{"edge":"WorksAt","id":"E2","from":"Bob","to":"Acme","data":{}}"#,
        LoadMode::Insert,
    )
    .await
    .expect("a source node and its required edge in one load meet @card(1..)");
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"Alice"}}"#,
        LoadMode::Replace,
    )
    .await
    .expect("Alice keeps her committed WorksAt");
    assert_eq!(count_rows(&db, "node:Person").await, 2);
    assert_eq!(count_rows(&db, "edge:WorksAt").await, 2);
}

/// A write that counts more sources than one committed probe filters (8,192)
/// counts them chunk by chunk. A node-table overwrite writes every row of its
/// image, uncapped by the keyed-write row limit: 9,000 people who keep their
/// committed WorksAt reload without a refusal, which needs the sources of the
/// second chunk counted, and the same image with one more person who has none
/// is refused for that person, who sorts into the second chunk.
#[tokio::test]
async fn card_minimum_counts_written_sources_across_probe_chunks() {
    let people: Vec<String> = (0..9_000)
        .map(|i| format!(r#"{{"type":"Person","data":{{"name":"p{i:05}"}}}}"#))
        .collect();
    let mut seed = vec![r#"{"type":"Company","data":{"name":"Acme"}}"#.to_string()];
    seed.extend(people.iter().cloned());
    seed.extend(
        (0..9_000)
            .map(|i| format!(r#"{{"edge":"WorksAt","from":"p{i:05}","to":"Acme","data":{{}}}}"#)),
    );
    let (_dir, db) = init_with(CARD_MIN_SCHEMA, &seed.join("\n")).await;

    let mut reload = people.clone();
    reload.push(r#"{"type":"Person","data":{"name":"p99999"}}"#.to_string());
    let err = db
        .load_jsonl(&reload.join("\n"), LoadMode::Overwrite)
        .await
        .expect_err("p99999 is written with no WorksAt");
    assert_eq!(
        err.to_string(),
        "@card violation on edge WorksAt: source 'p99999' has 0 edges (min 1)"
    );
    db.load_jsonl(&people.join("\n"), LoadMode::Overwrite)
        .await
        .expect("every reloaded person keeps a committed WorksAt");
    assert_eq!(count_rows(&db, "node:Person").await, 9_000);
}

/// An edge-table overwrite removes every committed edge its batch omits, so
/// it must recount the sources those edges leave. Overwriting WorksAt with
/// Bob's edge alone drops Alice to zero, below @card(1..). The overwritten
/// table's committed view is empty, so before the fix the removed edges'
/// sources were never read and Alice's underflow published.
#[tokio::test]
async fn jsonl_edge_overwrite_recounts_the_sources_it_empties() {
    let seed = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Person","data":{"name":"Bob"}}
{"type":"Company","data":{"name":"Acme"}}
{"type":"Company","data":{"name":"Beta"}}
{"edge":"WorksAt","id":"E1","from":"Alice","to":"Acme","data":{}}
{"edge":"WorksAt","id":"E2","from":"Bob","to":"Acme","data":{}}"#;
    let (_dir, db) = init_with(CARD_MIN_SCHEMA, seed).await;

    // E1 omitted: a removal.
    let err = db
        .load_jsonl(
            r#"{"edge":"WorksAt","id":"E2","from":"Bob","to":"Acme","data":{}}"#,
            LoadMode::Overwrite,
        )
        .await
        .expect_err("the overwrite removes Alice's only WorksAt");
    assert!(
        err.to_string()
            .contains("source 'Alice' has 0 edges (min 1)"),
        "got: {err}"
    );
    // E1 kept but moved to Bob: a re-placement.
    let err = db
        .load_jsonl(
            r#"{"edge":"WorksAt","id":"E1","from":"Bob","to":"Beta","data":{}}
{"edge":"WorksAt","id":"E2","from":"Bob","to":"Acme","data":{}}"#,
            LoadMode::Overwrite,
        )
        .await
        .expect_err("the overwrite moves Alice's only WorksAt to Bob");
    assert!(
        err.to_string()
            .contains("source 'Alice' has 0 edges (min 1)"),
        "got: {err}"
    );
    assert_eq!(
        count_rows(&db, "edge:WorksAt").await,
        2,
        "the refused overwrites must not have replaced the edges"
    );

    db.load_jsonl(
        r#"{"edge":"WorksAt","id":"E3","from":"Alice","to":"Beta","data":{}}
{"edge":"WorksAt","id":"E2","from":"Bob","to":"Acme","data":{}}"#,
        LoadMode::Overwrite,
    )
    .await
    .expect("an overwrite that leaves every source an edge meets @card(1..)");
    assert_eq!(count_rows(&db, "edge:WorksAt").await, 2);
}

/// A Replace load re-upserting an existing `@key` with its own `@unique` value is
/// an update, not a duplicate — it must NOT false-trigger the cross-version check.
#[tokio::test]
async fn replace_load_reupsert_existing_key_is_not_unique_violation() {
    let (_dir, db) = init_with(UNIQUE_SCHEMA, "").await;
    let row = r#"{"type":"User","data":{"name":"Alice","email":"alice@example.com"}}"#;
    db.load_jsonl(row, LoadMode::Replace).await.unwrap();
    db.load_jsonl(row, LoadMode::Replace)
        .await
        .expect("merge-load re-upserting an existing @key is not a unique violation");
}

// #765 on the Append- and Replace load paths, which both probe committed rows for
// `@unique` collisions. `issue_765_camelcase_unique_property_insert.gqt` covers
// `insert`; a GQT case cannot reach the load paths because it seeds only with
// Overwrite, which skips the committed probe. A camelCase `@unique` column must
// be addressed by its exact name, not fail the scan with `No field named
// messageid`, and a duplicate value must still be refused.
const CAMEL_UNIQUE_SCHEMA: &str = r#"
node Message {
    slug: String @key
    messageId: String @unique
}
"#;

#[tokio::test]
async fn load_issue_765_camelcase_unique_column_loads_and_rejects_duplicates() {
    for mode in [LoadMode::Insert, LoadMode::Replace] {
        let (_dir, db) = init_with(CAMEL_UNIQUE_SCHEMA, "").await;
        db.load_jsonl(
            r#"{"type":"Message","data":{"slug":"msg-1","messageId":"<a@b>"}}"#,
            mode,
        )
        .await
        .unwrap_or_else(|err| {
            panic!("{mode:?} load into a camelCase @unique column must succeed: {err}")
        });
        let err = db
            .load_jsonl(
                r#"{"type":"Message","data":{"slug":"msg-2","messageId":"<a@b>"}}"#,
                mode,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("@unique violation on Message.messageId"),
            "{mode:?}: got: {}",
            err
        );
        assert_eq!(count_rows(&db, "node:Message").await, 1, "{mode:?}");
    }
}

/// `Overwrite` replaces the touched tables, so edge RI must validate against the
/// NEW batch image, not the replaced committed one. An edge to a node that exists
/// only in the new batch loads cleanly (regression against using the old image).
#[tokio::test]
async fn overwrite_load_validates_ri_against_new_image() {
    let (_dir, db) = init_with(RI_SCHEMA, r#"{"type":"Person","data":{"name":"Alice"}}"#).await;
    let batch = r#"{"type":"Person","data":{"name":"Carol"}}
{"edge":"Knows","from":"Carol","to":"Carol"}"#;
    db.load_jsonl(batch, LoadMode::Overwrite)
        .await
        .expect("Overwrite RI validates against the new batch image, not the replaced committed");
}

/// And an Append load whose edge references a non-existent node is still rejected
/// (edge-RI enforced via the evaluator).
#[tokio::test]
async fn append_load_rejects_orphan_edge() {
    let (_dir, db) = init_with(RI_SCHEMA, r#"{"type":"Person","data":{"name":"Alice"}}"#).await;
    let err = db
        .load_jsonl(
            r#"{"edge":"Knows","from":"Alice","to":"Ghost"}"#,
            LoadMode::Insert,
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("not found"),
        "orphan edge must be rejected, got: {}",
        err
    );
}

/// Finding 1: overwriting a NODE table can strand a retained edge in a
/// non-overwritten table. Seed Alice, Bob + Knows(Alice->Bob); Overwrite-load
/// node:Person with only Alice (Bob removed), leaving edge:Knows untouched ->
/// Knows(Alice->Bob) is now an orphan and must be rejected. The overwrite-removed
/// Bob is not expressed as a deleted_id, so edge-RI path-b never runs.
#[tokio::test]
async fn overwrite_node_removal_rejects_retained_orphan_edge() {
    let seed = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Person","data":{"name":"Bob"}}
{"edge":"Knows","from":"Alice","to":"Bob"}"#;
    let (_dir, db) = init_with(RI_SCHEMA, seed).await;

    let err = db
        .load_jsonl(
            r#"{"type":"Person","data":{"name":"Alice"}}"#,
            LoadMode::Overwrite,
        )
        .await
        .expect_err(
            "removing Bob via overwrite while Knows(Alice->Bob) is retained orphans the edge",
        );
    assert!(
        err.to_string().contains("not found"),
        "retained edge to an overwrite-removed node must be rejected, got: {}",
        err
    );
}

/// A load refused for an orphan edge names the edge type, and an overwrite's
/// refusal for a retained edge says the edge is a committed one the batch
/// does not hold. Before, both said only `__dst 'Bob' not found in Person`:
/// an overwrite of `Person` alone gave no hint that a committed `Knows` edge
/// was the problem.
#[tokio::test]
async fn orphan_edge_refusal_names_the_edge_type() {
    let seed = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Person","data":{"name":"Bob"}}
{"edge":"Knows","from":"Alice","to":"Bob"}"#;
    let (_dir, db) = init_with(RI_SCHEMA, seed).await;

    let retained = db
        .load_jsonl(
            r#"{"type":"Person","data":{"name":"Alice"}}"#,
            LoadMode::Overwrite,
        )
        .await
        .expect_err("the overwrite removes Bob and keeps Knows(Alice->Bob)")
        .to_string();
    assert_eq!(
        retained,
        "edge type 'Knows': __dst 'Bob' not found in Person; the write removes that node \
         and keeps this committed edge"
    );

    let delta = db
        .load_jsonl(
            r#"{"edge":"Knows","from":"Ghost","to":"Alice"}"#,
            LoadMode::Insert,
        )
        .await
        .expect_err("the loaded edge's source does not exist")
        .to_string();
    assert_eq!(
        delta,
        "edge type 'Knows': __src 'Ghost' not found in Person"
    );
}

/// The retained-edge check of a node overwrite reads the edge table through
/// `validate::RemovalEdgeReads`, never with one filter over every removed id,
/// whose memory grew with removed ids times edge fragments (#1442): the
/// removal holds more ids than one filter and no index covers the edges, so
/// the fragments are read whole once and matched in memory. It still finds
/// a retained edge whose endpoint is the last removed id, and passes when
/// every retained edge keeps both endpoints.
/// The scale symptom, peak RSS, is guarded by the `heavy-repro:` tests in
/// `integration/repro_issue_1442.rs`.
#[tokio::test]
async fn overwrite_finds_a_retained_orphan_past_the_first_removed_id_chunk_issue_1442() {
    let removed = 2 * 8_192 + 5;
    let last = format!("d{:07}", removed - 1);
    let mut seed = vec![r#"{"type":"Person","data":{"name":"keep"}}"#.to_string()];
    seed.extend(
        (0..removed).map(|i| format!(r#"{{"type":"Person","data":{{"name":"d{i:07}"}}}}"#)),
    );
    let keep_only = r#"{"type":"Person","data":{"name":"keep"}}"#;

    // Every retained edge keeps both endpoints: the overwrite removes the
    // other ids and succeeds.
    let (_dir, db) = init_with(RI_SCHEMA, &seed.join("\n")).await;
    for _ in 0..2 {
        db.load_jsonl(
            r#"{"edge":"Knows","from":"keep","to":"keep"}"#,
            LoadMode::Insert,
        )
        .await
        .unwrap();
    }
    db.load_jsonl(keep_only, LoadMode::Overwrite)
        .await
        .expect("no retained edge references a removed node");
    assert_eq!(count_rows(&db, "node:Person").await, 1);
    assert_eq!(count_rows(&db, "edge:Knows").await, 2);

    // A retained edge to the last removed id, in its own fragment, is found.
    let (_dir, db) = init_with(RI_SCHEMA, &seed.join("\n")).await;
    for edge in [
        r#"{"edge":"Knows","from":"keep","to":"keep"}"#.to_string(),
        format!(r#"{{"edge":"Knows","from":"keep","to":"{last}"}}"#),
    ] {
        db.load_jsonl(&edge, LoadMode::Insert).await.unwrap();
    }
    let err = db
        .load_jsonl(keep_only, LoadMode::Overwrite)
        .await
        .expect_err("Knows(keep->last) is retained while its dst is removed");
    assert!(
        err.to_string().contains(&format!("'{last}' not found")),
        "the orphan in the last removed-id chunk must be named, got: {err}"
    );
    assert_eq!(count_rows(&db, "node:Person").await, removed + 1);
}

/// Finding 2: uniqueness must evaluate the final coalesced image per id, not
/// accumulate superseded keys. One mutation updates Alice.email temp -> final,
/// then inserts Carol.email = temp. The final state (Alice=final, Carol=temp) is
/// valid, but the validator retains the stale Alice->temp and false-rejects Carol.
#[tokio::test]
async fn chained_unique_update_then_reuse_freed_value_is_not_a_violation() {
    let (_dir, db) = init_with(
        UNIQUE_SCHEMA,
        r#"{"type":"User","data":{"name":"Alice","email":"orig"}}"#,
    )
    .await;
    const Q: &str = r#"
query reassign() {
    match { $x: User, $x.name = "Alice" }
    update $x set { email: "temp" }
    update $x set { email: "final" }
    replace User { name: "Carol", email: "temp" }
}
"#;
    mutate_main(&db, Q, "reassign", &params(&[])).await.expect(
        "Alice ends at 'final' and Carol takes the freed 'temp' — final image has no collision",
    );
}

// ─── Edge cardinality ────────────────────────────────────────────────────────

#[tokio::test]
async fn cardinality_rejected_on_mutation_insert_edge() {
    let (_dir, db) = init_with(CARDINALITY_SCHEMA, CARDINALITY_SEED).await;

    // First WorksAt edge — within @card(0..1).
    mutate_main(
        &db,
        CARDINALITY_MUTATIONS,
        "add_employment",
        &params(&[("$person", "Alice"), ("$company", "Acme")]),
    )
    .await
    .unwrap();

    // Second WorksAt for the same source — exceeds max=1.
    let err = mutate_main(
        &db,
        CARDINALITY_MUTATIONS,
        "add_employment",
        &params(&[("$person", "Alice"), ("$company", "Beta")]),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("cardinality")
            || err.to_string().to_lowercase().contains("@card"),
        "got: {}",
        err
    );
}

/// RFC-013 step 3b regression guard (cursor High / codex P1 on #298): edge `@card`
/// validation must scan LIVE committed HEAD, not the pinned `txn.base`. Collapse #1
/// skips the edge accumulation open, so a non-strict edge insert under a `WriteTxn`
/// reopens for the cardinality scan — and that scan must observe edges a concurrent
/// writer committed after this mutation captured its base, or a `@card` max is
/// silently exceeded (invariant 9). The residual validate→commit TOCTOU is the §7.1
/// gap (step 4); this only un-widens what 3b widened (live HEAD vs mutation-start base).
///
/// Deterministic — no failpoint: handle B's coordinator is stale by construction
/// (the write path does not probe the manifest version, unlike the read path). B MUST
/// NOT read between A's commit and B's insert — a read refreshes B's coordinator and
/// masks the bug (the same caveat as the served stale-view repro in `writes.rs`).
#[tokio::test]
async fn cardinality_rejected_for_stale_handle_after_concurrent_edge_commit() {
    let (dir, db_a) = init_with(CARDINALITY_SCHEMA, CARDINALITY_SEED).await;
    let uri = dir.path().to_str().unwrap();

    // Handle B opens the same graph at the seed version (no edges yet); it then
    // never reads again, so its in-memory coordinator stays pinned at the seed.
    let db_b = helpers::session(Omnigraph::open(uri).await.unwrap());

    // Handle A commits WorksAt(Alice -> Acme): Alice is now at the @card(0..1) max.
    // This advances the on-disk manifest; B's coordinator is now stale.
    mutate_main(
        &db_a,
        CARDINALITY_MUTATIONS,
        "add_employment",
        &params(&[("$person", "Alice"), ("$company", "Acme")]),
    )
    .await
    .unwrap();

    // Handle B (stale, never read since A committed) inserts a second WorksAt for
    // Alice. B is non-strict + under a WriteTxn, so collapse #1 skips the open and the
    // cardinality scan reopens: it MUST read live HEAD (Alice has 1) → reject (1+1 > 1),
    // not the stale base (Alice has 0) → which would wrongly pass and commit a 2nd edge.
    let err = mutate_main(
        &db_b,
        CARDINALITY_MUTATIONS,
        "add_employment",
        &params(&[("$person", "Alice"), ("$company", "Beta")]),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("cardinality")
            || err.to_string().to_lowercase().contains("@card"),
        "a stale-handle edge insert must be rejected by @card against live HEAD, got: {}",
        err
    );
}

#[tokio::test]
async fn cardinality_rejected_on_jsonl_load() {
    // Already covered by existing loader Phase 3 logic but assert the
    // same error surface as the mutation path so a regression is caught
    // even if only one path changes.
    let (_dir, db) = init_with(CARDINALITY_SCHEMA, CARDINALITY_SEED).await;
    let bad = r#"{"edge":"WorksAt","from":"Alice","to":"Acme"}
{"edge":"WorksAt","from":"Alice","to":"Beta"}"#;
    let err = db.load_jsonl(bad, LoadMode::Insert).await.unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("cardinality")
            || err.to_string().to_lowercase().contains("@card"),
        "got: {}",
        err
    );
}

// ─── Edge @key: derivation, upsert convergence, subsumption, load refusal ────

const EDGE_KEY_SCHEMA: &str = r#"
node Person { name: String @key }
edge Knows: Person -> Person {
    since: String?
    @key(@src, @dst)
}
"#;

const EDGE_KEY_SEED: &str = r#"{"type":"Person","data":{"name":"Alice"}}
{"type":"Person","data":{"name":"Bob"}}"#;

const EDGE_KEY_MUTATIONS: &str = r#"
query add_knows($from: String, $to: String) {
    insert Knows { @src: $from, @dst: $to }
}

query upsert_knows($from: String, $to: String) {
    upsert Knows { @src: $from, @dst: $to }
}

query upsert_knows_since($from: String, $to: String, $since: String) {
    upsert Knows { @src: $from, @dst: $to, since: $since }
}
"#;

/// An endpoint pair derives one id. Repeated inserts fail and upserts converge.
#[tokio::test]
async fn keyed_edge_insert_refuses_duplicate_and_upsert_converges() {
    let (_dir, db) = init_with(EDGE_KEY_SCHEMA, EDGE_KEY_SEED).await;
    let pair = params(&[("$from", "Alice"), ("$to", "Bob")]);
    mutate_main(&db, EDGE_KEY_MUTATIONS, "add_knows", &pair)
        .await
        .unwrap();
    let error = mutate_main(&db, EDGE_KEY_MUTATIONS, "add_knows", &pair)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        OmniError::KeyConflict { type_key, entity_id: Some(id) }
            if type_key == "edge:Knows" && id == r#"["Alice","Bob"]"#
    ));
    mutate_main(&db, EDGE_KEY_MUTATIONS, "upsert_knows", &pair)
        .await
        .unwrap();
    assert_eq!(count_rows(&db, "edge:Knows").await, 1);
}

/// Distinct endpoint pairs derive distinct ids and stay distinct rows.
#[tokio::test]
async fn keyed_edge_distinct_pairs_stay_distinct() {
    let (_dir, db) = init_with(EDGE_KEY_SCHEMA, EDGE_KEY_SEED).await;
    for (from, to) in [("Alice", "Bob"), ("Bob", "Alice")] {
        mutate_main(
            &db,
            EDGE_KEY_MUTATIONS,
            "add_knows",
            &params(&[("$from", from), ("$to", to)]),
        )
        .await
        .unwrap();
    }
    assert_eq!(count_rows(&db, "edge:Knows").await, 2);
}

/// A non-key property changes without creating a second edge.
#[tokio::test]
async fn keyed_edge_upsert_updates_non_key_properties() {
    let (_dir, db) = init_with(EDGE_KEY_SCHEMA, EDGE_KEY_SEED).await;
    for since in ["2020", "2021"] {
        mutate_main(
            &db,
            EDGE_KEY_MUTATIONS,
            "upsert_knows_since",
            &params(&[("$from", "Alice"), ("$to", "Bob"), ("$since", since)]),
        )
        .await
        .unwrap();
    }
    assert_eq!(count_rows(&db, "edge:Knows").await, 1);
    let rows = helpers::query_main(
        &db,
        "query notes() { match { $a: Person, $a $e:knows $b } return { $e.since } }",
        "notes",
        &Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(helpers::first_column_sorted(&rows), ["2021"]);
}

const EDGE_KEY_UNIQUE_SCHEMA: &str = r#"
node Person { name: String @key }
edge Knows: Person -> Person {
    @key(@src, @dst)
    @unique(@src, @dst)
}
"#;

/// A `@unique` group over the key's column set must not turn a keyed
/// upsert into a unique violation. (This pins the outcome, not the
/// subsumption skip itself: the evaluator's same-id exclusion alone would
/// also pass it — the skip's observable effect is only the saved probe.)
#[tokio::test]
async fn keyed_edge_unique_group_equal_to_key_is_subsumed() {
    let (_dir, db) = init_with(EDGE_KEY_UNIQUE_SCHEMA, EDGE_KEY_SEED).await;
    for query in ["add_knows", "upsert_knows"] {
        mutate_main(
            &db,
            EDGE_KEY_MUTATIONS,
            query,
            &params(&[("$from", "Alice"), ("$to", "Bob")]),
        )
        .await
        .expect("@unique equal to the key tuple is subsumed by identity");
    }
    assert_eq!(count_rows(&db, "edge:Knows").await, 1);
}

/// A loaded keyed edge derives its id; a supplied id is refused unless it
/// exactly equals the derivation (the append surface has its own pin below).
#[tokio::test]
async fn keyed_edge_load_refuses_mismatched_explicit_id() {
    let (_dir, db) = init_with(EDGE_KEY_SCHEMA, EDGE_KEY_SEED).await;
    let err = db
        .load_jsonl(
            r#"{"edge":"Knows","id":"wrong","from":"Alice","to":"Bob","data":{}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("does not match its canonical @key id"),
        "got: {}",
        err
    );
}

/// A supplied id exactly equal to the derivation is accepted (round-tripping
/// an export), and a repeated merge-load of the same pair converges.
#[tokio::test]
async fn keyed_edge_load_derives_and_converges_on_merge() {
    let (_dir, db) = init_with(EDGE_KEY_SCHEMA, EDGE_KEY_SEED).await;
    let row = r#"{"edge":"Knows","from":"Alice","to":"Bob"}"#;
    db.load_jsonl(row, LoadMode::Replace).await.unwrap();
    db.load_jsonl(row, LoadMode::Replace)
        .await
        .expect("merge-load re-upserting an existing keyed edge converges");
    assert_eq!(count_rows(&db, "edge:Knows").await, 1);

    let explicit =
        r#"{"edge":"Knows","id":"[\"Alice\",\"Bob\"]","from":"Alice","to":"Bob","data":{}}"#;
    db.load_jsonl(explicit, LoadMode::Replace)
        .await
        .expect("an explicit id equal to the derivation is accepted");
    assert_eq!(count_rows(&db, "edge:Knows").await, 1);
}

/// The explicit-id refusal holds on the append surface too.
#[tokio::test]
async fn keyed_edge_append_load_refuses_mismatched_explicit_id() {
    let (_dir, db) = init_with(EDGE_KEY_SCHEMA, EDGE_KEY_SEED).await;
    let err = db
        .load_jsonl(
            r#"{"edge":"Knows","id":"wrong","from":"Alice","to":"Bob","data":{}}"#,
            LoadMode::Insert,
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("does not match its canonical @key id"),
        "got: {}",
        err
    );
}

/// Append (strict insert) of an already-committed key reports a conflict
/// instead of a silent duplicate.
#[tokio::test]
async fn keyed_edge_append_load_conflicts_on_committed_key() {
    let (_dir, db) = init_with(EDGE_KEY_SCHEMA, EDGE_KEY_SEED).await;
    let row = r#"{"edge":"Knows","from":"Alice","to":"Bob"}"#;
    db.load_jsonl(row, LoadMode::Insert).await.unwrap();
    let err = db.load_jsonl(row, LoadMode::Insert).await.unwrap_err();
    assert!(
        err.to_string().contains("already has this id"),
        "got: {}",
        err
    );
    assert_eq!(count_rows(&db, "edge:Knows").await, 1);
}

const EDGE_COMPOSITE_KEY_SCHEMA: &str = r#"
node Person { name: String @key }
edge Knows: Person -> Person {
    since: String
    @key(@src, @dst, since)
}
"#;

/// A scalar key member rides the derivation end to end: identical triples
/// converge, a distinct `since` is a distinct identity.
#[tokio::test]
async fn keyed_edge_scalar_member_derives_end_to_end() {
    let (_dir, db) = init_with(EDGE_COMPOSITE_KEY_SCHEMA, EDGE_KEY_SEED).await;
    for since in ["2020", "2020", "2021"] {
        mutate_main(
            &db,
            EDGE_KEY_MUTATIONS,
            "upsert_knows_since",
            &params(&[("$from", "Alice"), ("$to", "Bob"), ("$since", since)]),
        )
        .await
        .unwrap();
    }
    assert_eq!(count_rows(&db, "edge:Knows").await, 2);
}

/// A null value in a key column is refused on the load surface. The column
/// is declared non-nullable, so the column builder refuses before the
/// derivation's own null arm (which stays as defense-in-depth behind it).
#[tokio::test]
async fn keyed_edge_null_key_member_rejected_on_load() {
    let (_dir, db) = init_with(EDGE_COMPOSITE_KEY_SCHEMA, EDGE_KEY_SEED).await;
    let err = db
        .load_jsonl(
            r#"{"edge":"Knows","from":"Alice","to":"Bob","data":{"since":null}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("since"), "got: {}", err);
}
