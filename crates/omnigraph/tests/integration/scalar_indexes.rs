//! Coverage for `build_indices_on_dataset_for_catalog`'s per-property index
//! dispatch: which scalar/vector index each `@index`/`@key` column gets.
//!
//! The observable signal is `SnapshotDataset::index_coverage`, which
//! reports `Indexed` only when a BTREE covers the column (the same helper the
//! traversal chooser uses). Enums and orderable scalars must get a BTREE so
//! `=`/range/IN/IS NULL are index-accelerated; free-text Strings keep FTS
//! only (a companion BTREE is deferred on the second-generation clone
//! index-read bug — see `lance_surface_guards`).

use omnigraph::IndexCoverage;
use omnigraph::db::Omnigraph;
use omnigraph::loader::LoadMode;

use crate::helpers::*;

const SCHEMA: &str = r#"
node Item {
    slug: String @key
    status: enum(active, archived) @index
    published: DateTime @index
    rank: I32 @index
    title: String @index
    note: String?
}
"#;

const DATA: &str = r#"{"type":"Item","data":{"slug":"a","status":"active","published":"2024-06-01T00:00:00Z","rank":1,"title":"alpha","note":"n1"}}
{"type":"Item","data":{"slug":"b","status":"archived","published":"2023-01-01T00:00:00Z","rank":2,"title":"beta","note":"n2"}}
{"type":"Item","data":{"slug":"c","status":"active","published":"2025-02-02T00:00:00Z","rank":3,"title":"gamma","note":"n3"}}"#;

// Enums and orderable scalars (DateTime, numeric) get a BTREE from the index
// reconciler, so a `=`/range filter on them uses the index. Free-text
// String `@index` keeps FTS only (its companion BTREE is deferred on the
// upstream clone-of-clone index-read bug), and an un-annotated column has no
// scalar index — both report `Degraded`, the negative control that keeps
// this test from being vacuously green. A second `ensure_indices` run must
// be a no-op.
#[tokio::test]
async fn node_scalar_and_enum_index_columns_get_btree() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    db.load_jsonl(DATA, LoadMode::Overwrite).await.unwrap();
    db.ensure_indices_as(None).await.unwrap();

    let snap = snapshot_main(&db).await.unwrap();
    let ds = snap.open_dataset("node:Item").await.unwrap();

    for col in ["status", "published", "rank"] {
        let cov = ds.index_coverage(col).await.unwrap();
        assert_eq!(
            cov,
            IndexCoverage::Indexed,
            "column '{col}' (enum/DateTime/numeric @index) must get a BTREE, got {cov:?}"
        );
    }

    // Free-text String @index -> FTS, which is not a BTREE -> Degraded.
    let title_cov = ds.index_coverage("title").await.unwrap();
    assert!(
        matches!(title_cov, IndexCoverage::Degraded { .. }),
        "free-text String @index keeps FTS only while the companion BTREE is deferred, got {title_cov:?}"
    );
    assert!(ds.has_fts_index("title").await.unwrap());

    // No @index annotation -> no scalar index at all -> Degraded.
    let note_cov = ds.index_coverage("note").await.unwrap();
    assert!(
        matches!(note_cov, IndexCoverage::Degraded { .. }),
        "un-annotated column should have no scalar index, got {note_cov:?}"
    );

    // Idempotence: a second run finds every declared index present and
    // publishes nothing (dual indexes must not re-plan as missing forever).
    let version_before = ds.published_dataset_version();
    db.ensure_indices_as(None).await.unwrap();
    let snap2 = snapshot_main(&db).await.unwrap();
    let ds2 = snap2.open_dataset("node:Item").await.unwrap();
    assert_eq!(
        version_before,
        ds2.published_dataset_version(),
        "second ensure_indices must be a no-op on a fully-indexed graph"
    );
}

// (The companion-BTREE naming-collision regression — a column literally
// named `{other}_btree` colliding with another column's companion index name
// — lives on the `dual-btree-companion` branch with the deferred dispatch.)

// #1385: `ensure_indices` builds independent BTREE indexes concurrently, both
// within one table and across tables, with at most four in Lance's builder at
// once. The probe's rendezvous parks the first two builds until both have
// entered, so a serial build loop times out instead of passing on result
// equivalence alone.
const WIDE_SCHEMA: &str = r#"
node Item {
    slug: String @key
    status: enum(active, archived) @index
    published: DateTime @index
    rank: I32 @index
    weight: I64 @index
    born: Date @index
}
"#;

const WIDE_DATA: &str = r#"{"type":"Item","data":{"slug":"a","status":"active","published":"2024-06-01T00:00:00Z","rank":1,"weight":10,"born":"2020-01-01"}}
{"type":"Item","data":{"slug":"b","status":"archived","published":"2023-01-01T00:00:00Z","rank":2,"weight":20,"born":"2021-01-01"}}
{"type":"Item","data":{"slug":"c","status":"active","published":"2025-02-02T00:00:00Z","rank":3,"weight":30,"born":"2022-01-01"}}"#;

const TWO_TABLE_SCHEMA: &str = r#"
node Left {
    name: String
}
node Right {
    name: String
}
"#;

const TWO_TABLE_DATA: &str = r#"{"type":"Left","data":{"name":"l1"}}
{"type":"Left","data":{"name":"l2"}}
{"type":"Right","data":{"name":"r1"}}
{"type":"Right","data":{"name":"r2"}}"#;

async fn ensure_indices_under_rendezvous(db: &Omnigraph) -> (u64, u64) {
    use omnigraph::instrumentation::{IndexBuildProbes, with_index_build_probes};

    let probes = IndexBuildProbes::rendezvous(2);
    let observed = probes.clone();
    let build = with_index_build_probes(probes, Box::pin(db.ensure_indices_as(None)));
    tokio::time::timeout(std::time::Duration::from_secs(30), build)
        .await
        .expect("index build ran its BTREE builds one at a time")
        .unwrap();
    (observed.entered(), observed.peak_in_flight())
}

// Two tables, each with its id BTREE and four `@index` BTREEs: ten builds
// an `optimize` run stages, up to `rewrite` tables at once.
const TWO_WIDE_TABLES_SCHEMA: &str = r#"
node Left {
    slug: String @key
    status: enum(active, archived) @index
    rank: I32 @index
    weight: I64 @index
    born: Date @index
}
node Right {
    slug: String @key
    status: enum(active, archived) @index
    rank: I32 @index
    weight: I64 @index
    born: Date @index
}
"#;

const TWO_WIDE_TABLES_DATA: &str = r#"{"type":"Left","data":{"slug":"a","status":"active","rank":1,"weight":10,"born":"2020-01-01"}}
{"type":"Left","data":{"slug":"b","status":"archived","rank":2,"weight":20,"born":"2021-01-01"}}
{"type":"Right","data":{"slug":"c","status":"active","rank":3,"weight":30,"born":"2022-01-01"}}
{"type":"Right","data":{"slug":"d","status":"archived","rank":4,"weight":40,"born":"2023-01-01"}}"#;

#[tokio::test]
async fn index_build_overlaps_btree_builds_of_one_table_issue_1385() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, WIDE_SCHEMA).await.unwrap());
    db.load_jsonl(WIDE_DATA, LoadMode::Overwrite).await.unwrap();

    let (entered, peak) = ensure_indices_under_rendezvous(&db).await;
    assert!(
        entered >= 6,
        "the table needs its id BTREE and five @index BTREEs, saw {entered} builds"
    );
    assert!(
        (2..=4).contains(&peak),
        "independent BTREE builds must overlap, at most four at once; peak was {peak}"
    );

    let snap = snapshot_main(&db).await.unwrap();
    let ds = snap.open_dataset("node:Item").await.unwrap();
    for col in ["status", "published", "rank", "weight", "born"] {
        assert_eq!(
            ds.index_coverage(col).await.unwrap(),
            IndexCoverage::Indexed,
            "column '{col}' must be covered by its BTREE after a concurrent build"
        );
    }
    let version_before = ds.published_dataset_version();
    db.ensure_indices_as(None).await.unwrap();
    let ds2 = snapshot_main(&db)
        .await
        .unwrap()
        .open_dataset("node:Item")
        .await
        .unwrap();
    assert_eq!(
        version_before,
        ds2.published_dataset_version(),
        "a second index build after a concurrent one must find nothing to do"
    );
}

#[tokio::test]
async fn index_build_overlaps_tables_issue_1385() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, TWO_TABLE_SCHEMA).await.unwrap());
    db.load_jsonl(TWO_TABLE_DATA, LoadMode::Overwrite)
        .await
        .unwrap();

    let (entered, peak) = ensure_indices_under_rendezvous(&db).await;
    assert_eq!(
        entered, 2,
        "each table needs exactly its id BTREE, so two builds"
    );
    assert_eq!(peak, 2, "the two tables' builds must overlap");

    let snap = snapshot_main(&db).await.unwrap();
    for table in ["node:Left", "node:Right"] {
        let ds = snap.open_dataset(table).await.unwrap();
        assert!(
            ds.has_btree_index("__id").await.unwrap(),
            "{table} must have its id BTREE"
        );
    }
}

/// `optimize` stages several tables at once (`rewrite`, 8 on the direct
/// path), and the run owns one build budget for all of them: its BTREE builds
/// overlap, but never more than `INDEX_BUILD_CONCURRENCY` at once. With a
/// budget per table, two tables reached eight builds in flight.
#[tokio::test]
async fn optimize_shares_one_index_build_budget_across_tables_issue_1385() {
    use omnigraph::instrumentation::{IndexBuildProbes, with_index_build_probes};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, TWO_WIDE_TABLES_SCHEMA).await.unwrap());
    db.load_jsonl(TWO_WIDE_TABLES_DATA, LoadMode::Overwrite)
        .await
        .unwrap();

    // The first four builds wait until four are inside the builder, so the
    // run must overlap up to the whole budget to finish.
    let probes = IndexBuildProbes::rendezvous(4);
    let observed = probes.clone();
    let run = with_index_build_probes(
        probes,
        Box::pin(db.optimize_as(None, omnigraph::db::OptimizeRequest::default())),
    );
    tokio::time::timeout(std::time::Duration::from_secs(30), run)
        .await
        .expect("optimize did not overlap four BTREE builds")
        .unwrap();
    let (entered, peak) = (observed.entered(), observed.peak_in_flight());
    assert_eq!(
        entered, 10,
        "each table builds its id BTREE and four @index BTREEs"
    );
    assert!(
        peak == 4,
        "one budget per run: four BTREE builds at once across both tables, never more; peak was {peak}"
    );

    let snap = snapshot_main(&db).await.unwrap();
    for table in ["node:Left", "node:Right"] {
        let ds = snap.open_dataset(table).await.unwrap();
        for col in ["status", "rank", "weight", "born"] {
            assert_eq!(
                ds.index_coverage(col).await.unwrap(),
                IndexCoverage::Indexed,
                "{table}.{col} must be covered after optimize"
            );
        }
    }
}

// A load builds no index, so a loaded type's declared indexes are `missing` and the load's receipt
// lists them; `index build` makes the BTREEs `current`; rows written afterwards leave every index
// `lagging` (full-text coverage is only refreshed by `index rebuild --kind full-text`, which
// `ensure_indices` does not do); an index whose analyzer certificate does not verify is
// `incompatible`; a vector property with no vectors is `unbuildable`. Each report is a read: it
// publishes nothing and starts nothing.
// contract: E7, maintain:1, maintain:4
#[tokio::test]
async fn index_status_reports_each_state_issue_1607() {
    use omnigraph::db::{IndexState, IndexStatus};
    use std::collections::BTreeSet;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    let find = |report: &[IndexStatus], property: &str| -> IndexStatus {
        report
            .iter()
            .find(|index| index.property == property)
            .unwrap_or_else(|| panic!("no status for {property}: {report:?}"))
            .clone()
    };

    // Missing: a load builds nothing, and says so.
    let receipt = db
        .load_with_receipt("main", DATA, LoadMode::Overwrite)
        .await
        .unwrap();
    let listed = receipt
        .index_status
        .checked()
        .expect("the status check ran")
        .to_vec();
    assert!(
        listed
            .iter()
            .all(|index| index.state == IndexState::Missing)
    );
    for property in ["status", "published", "rank", "title"] {
        let index = find(&listed, property);
        assert_eq!(index.reason, Some("not_built"));
        assert_eq!(
            (index.entities_indexed, index.entities_unindexed),
            (Some(0), Some(3))
        );
    }
    assert_eq!(find(&listed, "title").kind.as_str(), "full_text");
    let report = db.index_status("main", None).await.unwrap();
    assert!(report.graph_manifest_version > 0 && report.graph_branch == "main");
    assert_eq!(report.not_current().count(), report.indexes.len());
    let other = BTreeSet::from(["node:Nothing".to_string()]);
    assert!(
        db.index_status("main", Some(&other))
            .await
            .unwrap()
            .indexes
            .is_empty()
    );

    // Current: a build leaves every index covering every entity.
    db.ensure_indices_as(None).await.unwrap();
    let report = db.index_status("main", None).await.unwrap();
    assert!(
        report
            .indexes
            .iter()
            .all(|index| index.state == IndexState::Current),
        "{:?}",
        report.indexes
    );
    assert!(
        report
            .indexes
            .iter()
            .all(|index| index.entities_unindexed == Some(0))
    );

    // Lagging: a row written after the build is read by a scan beside each index.
    let receipt = db
        .load_with_receipt(
            "main",
            r#"{"type":"Item","data":{"slug":"d","status":"active","published":"2025-03-03T00:00:00Z","rank":4,"title":"delta","note":"n4"}}"#,
            LoadMode::Merge,
        )
        .await
        .unwrap();
    let listed = receipt
        .index_status
        .checked()
        .expect("the status check ran")
        .to_vec();
    assert!(
        listed.iter().all(|index| index.property != "title"),
        "{listed:?}"
    );
    let rank = find(&listed, "rank");
    assert_eq!(rank.state, IndexState::Lagging);
    assert_eq!(rank.reason, Some("uncovered_entities"));
    assert_eq!(rank.remedy, Some(omnigraph::db::IndexRemedy::IndexBuild));
    assert_eq!(
        (rank.entities_indexed, rank.entities_unindexed),
        (Some(3), Some(1))
    );

    // A build folds the BTREEs; the full-text index stays lagging until its own rebuild.
    db.ensure_indices_as(None).await.unwrap();
    let report = db.index_status("main", None).await.unwrap();
    assert_eq!(find(&report.indexes, "rank").state, IndexState::Current);
    let title = find(&report.indexes, "title");
    assert_eq!(title.state, IndexState::Lagging);
    assert_eq!(title.remedy, None);
    assert_eq!(
        (title.entities_indexed, title.entities_unindexed),
        (Some(3), Some(1))
    );
    db.rebuild_full_text_indices_on_as("main", None)
        .await
        .unwrap();
    let report = db.index_status("main", None).await.unwrap();
    assert_eq!(find(&report.indexes, "title").state, IndexState::Current);
    assert!(
        report
            .indexes
            .iter()
            .all(|index| index.state == IndexState::Current)
    );

    // Incompatible: a full-text index whose analyzer certificate does not verify refuses
    // searches until rebuilt, and the status says so. (The same verifier decides when the
    // engine's analyzer generation changes.)
    let snapshot = snapshot_main(&db).await.unwrap();
    let entry = snapshot.dataset("node:Item").unwrap();
    let dataset = snapshot.open_dataset("node:Item").await.unwrap();
    let title_field = dataset.schema().field("title").unwrap().id;
    let indices = dataset.load_indices().await.unwrap();
    let index = indices
        .iter()
        .find(|index| {
            index.fields.contains(&title_field)
                && index.files.as_ref().is_some_and(|files| {
                    files
                        .iter()
                        .any(|file| file.path == "omnigraph_fts_compat.json")
                })
        })
        .expect("the full-text index carries its certificate");
    let certificate = dir
        .path()
        .join(&entry.dataset_path)
        .join("_indices")
        .join(index.uuid.to_string())
        .join("omnigraph_fts_compat.json");
    let proof = std::fs::read(&certificate).unwrap();
    std::fs::remove_file(&certificate).unwrap();
    // A fresh session observes the deliberate out-of-band removal.
    let fresh = session(Omnigraph::open(uri).await.unwrap());
    let report = fresh.index_status("main", None).await.unwrap();
    let title = find(&report.indexes, "title");
    assert_eq!(title.state, IndexState::Incompatible);
    assert_eq!(title.reason, Some("full_text_index_rebuild_required"));
    assert!(
        title
            .message
            .as_deref()
            .unwrap()
            .contains("index rebuild --kind full-text")
    );
    assert_eq!(find(&report.indexes, "rank").state, IndexState::Current);
    std::fs::write(&certificate, proof).unwrap();
}

// A vector property with no vectors has nothing to train on: its declared index is `unbuildable`
// (the planner's pending work), and a type with no rows is vacuously current.
// contract: E7
#[tokio::test]
async fn index_status_names_an_untrainable_vector_index_unbuildable_issue_1607() {
    use omnigraph::db::IndexState;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema = "node Doc { slug: String @key embedding: Vector(4)? @index }";
    let db = session(Omnigraph::init(uri, schema).await.unwrap());
    let empty = db.index_status("main", None).await.unwrap();
    assert!(
        empty
            .indexes
            .iter()
            .all(|index| index.state == IndexState::Current)
    );
    let receipt = db
        .load_with_receipt(
            "main",
            r#"{"type":"Doc","data":{"slug":"a"}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    let unprobed = receipt
        .index_status
        .checked()
        .unwrap()
        .iter()
        .find(|index| index.property == "embedding")
        .unwrap();
    assert_eq!(unprobed.state, IndexState::Missing);
    assert_eq!(unprobed.reason, Some("trainability_unchecked"));
    assert_eq!(unprobed.remedy, None);
    assert!(unprobed.message.as_deref().unwrap().contains(&format!(
        "index status --snapshot {}",
        receipt.commit.graph_commit_id
    )));
    assert_eq!(
        (unprobed.entities_indexed, unprobed.entities_unindexed),
        (Some(0), Some(1))
    );
    let report = db.index_status("main", None).await.unwrap();
    let vector = report
        .indexes
        .iter()
        .find(|index| index.property == "embedding")
        .unwrap();
    assert_eq!(vector.state, IndexState::Unbuildable);
    assert_eq!(vector.reason, Some("no_trainable_vectors"));
}

const ALL_KINDS_SCHEMA: &str = r#"
node Doc {
    slug: String @key @index
    body: String @index
    rank: I32 @index
    embedding: Vector(4)? @index
    tags: [String]?
    a: String?
    b: I32?
    @index(tags)
    @index(a, b)
}
node Plain { name: String @key src: I32? @index }
node Pair { a: String b: I32 @key(a, b) }
node IndexedPair { a: String b: I32 @key(a, b) @index(a, b) }
edge Link: Doc -> Doc { weight: I32? @index @index(weight) @index(@src) @index(@src, weight) }
"#;

const ALL_KINDS_DATA: &str = r#"{"type":"Doc","data":{"slug":"x","body":"alpha","rank":1,"embedding":[0.1,0.2,0.3,0.4],"tags":["t"],"a":"p","b":1}}
{"type":"Doc","data":{"slug":"y","body":"beta","rank":2,"embedding":[0.4,0.3,0.2,0.1],"tags":["u"],"a":"q","b":2}}
{"type":"Plain","data":{"name":"n","src":3}}
{"type":"Pair","data":{"a":"k","b":1}}
{"type":"IndexedPair","data":{"a":"k","b":1}}
{"edge":"Link","from":"x","to":"y","data":{"weight":3}}"#;

fn certificates(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .file_name()
                .is_some_and(|name| name == "omnigraph_fts_compat.json")
            {
                found.push(path);
            }
        }
    }
    found
}

// `index status` and `index build` enumerate one list of declared indexes: what a build builds on
// a freshly loaded graph is exactly the set the status calls `missing`, and after it every
// buildable declaration is `current` and a second build has nothing to do. A declaration no
// index is built for (a multi-property `@index`, a list property) is `unsupported`: a standing
// fact that no build clears, which a load's receipt does not list.
// contract: E7, maintain:4
#[tokio::test]
async fn index_status_agrees_with_index_build_issue_1607() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, ALL_KINDS_SCHEMA).await.unwrap());
    assert_index_status_agrees_with_build(&db).await;
}

#[cfg(feature = "failpoints")]
#[tokio::test]
async fn legacy_index_status_agrees_with_index_build_issue_1607() {
    let dir = tempfile::tempdir().unwrap();
    let db = Omnigraph::init_with_legacy_system_columns_for_tests(
        dir.path().to_str().unwrap(),
        ALL_KINDS_SCHEMA,
    )
    .await
    .unwrap();
    assert_index_status_agrees_with_build(&session(db)).await;
}

async fn assert_index_status_agrees_with_build(db: &Session) {
    use omnigraph::db::IndexState;
    use omnigraph::loader::LoadIndexStatus;
    use std::collections::BTreeSet;
    let receipt = db
        .load_with_receipt("main", ALL_KINDS_DATA, LoadMode::Overwrite)
        .await
        .unwrap();
    let LoadIndexStatus::Checked(listed) = &receipt.index_status else {
        panic!("the check ran: {:?}", receipt.index_status);
    };
    assert!(
        listed
            .iter()
            .all(|index| index.state == IndexState::Missing),
        "unsupported declarations are not listed on a receipt: {listed:?}"
    );
    let vector = listed
        .iter()
        .find(|index| index.property == "embedding")
        .unwrap();
    assert_eq!(vector.reason, Some("trainability_unchecked"));
    assert_eq!(vector.remedy, None);

    let report = db.index_status("main", None).await.unwrap();
    let unsupported: BTreeSet<(&str, &str, &str)> = report
        .indexes
        .iter()
        .filter(|index| index.state == IndexState::Unsupported)
        .map(|index| {
            (
                index.type_key.as_str(),
                index.property.as_str(),
                index.reason.unwrap(),
            )
        })
        .collect();
    assert_eq!(
        unsupported,
        BTreeSet::from([
            ("node:Doc", "a,b", "composite_unsupported"),
            ("node:Doc", "tags", "type_unindexable"),
            ("node:IndexedPair", "a,b", "composite_unsupported"),
            ("edge:Link", "@src,weight", "edge_index_unsupported"),
            ("edge:Link", "weight", "edge_index_unsupported"),
        ])
    );
    // The key a multi-property `@key` implies is not a declared index.
    assert!(
        !report
            .indexes
            .iter()
            .any(|index| index.type_key == "node:Pair" && index.property == "a,b"),
        "{:?}",
        report.indexes
    );
    // Logical names for the identity and endpoint indexes, never the physical columns.
    let names = |table: &str| -> Vec<&str> {
        report
            .indexes
            .iter()
            .filter(|index| {
                index.type_key == table
                    && matches!(index.property.as_str(), "@id" | "@src" | "@dst")
            })
            .map(|index| index.property.as_str())
            .collect()
    };
    assert_eq!(names("node:Doc"), ["@id"]);
    assert_eq!(names("edge:Link"), ["@id", "@src", "@dst"]);
    let unique: BTreeSet<_> = report
        .indexes
        .iter()
        .map(|index| (&index.type_key, &index.property))
        .collect();
    assert_eq!(unique.len(), report.indexes.len(), "{:?}", report.indexes);
    assert!(
        report
            .indexes
            .iter()
            .all(|index| !index.property.starts_with("__")),
        "{:?}",
        report.indexes
    );
    let missing: BTreeSet<(String, String, &str)> = report
        .indexes
        .iter()
        .filter(|index| index.state == IndexState::Missing)
        .map(|index| {
            (
                index.type_key.clone(),
                index.property.clone(),
                index.kind.as_str(),
            )
        })
        .collect();
    assert!(
        report
            .indexes
            .iter()
            .all(|index| matches!(index.state, IndexState::Missing | IndexState::Unsupported)),
        "{:?}",
        report.indexes
    );
    // Every kind and both table sorts are covered, or the tie below proves little.
    for kind in ["btree", "full_text", "vector"] {
        assert!(missing.iter().any(|(_, _, k)| *k == kind), "{kind}");
    }
    assert!(missing.iter().any(|(table, ..)| table.starts_with("edge:")));
    assert!(missing.contains(&("node:Plain".to_string(), "src".to_string(), "btree")));

    let built = db.ensure_indices_on_as("main", None).await.unwrap();
    assert_eq!(built.indexes.len(), missing.len(), "{:?}", built.indexes);
    let built: BTreeSet<(String, String, &str)> = built
        .indexes
        .iter()
        .map(|index| {
            (
                index.type_key.clone(),
                index.property.clone(),
                index.kind.as_str(),
            )
        })
        .collect();
    assert_eq!(
        built, missing,
        "the build builds what the status calls missing"
    );

    let report = db.index_status("main", None).await.unwrap();
    for index in &report.indexes {
        let expected = if index.reason.is_some_and(|reason| {
            [
                "composite_unsupported",
                "type_unindexable",
                "edge_index_unsupported",
            ]
            .contains(&reason)
        }) {
            IndexState::Unsupported
        } else {
            IndexState::Current
        };
        assert_eq!(index.state, expected, "{index:?}");
    }
    let counts = report.counts();
    let unsupported_count = unsupported.len() as u64;
    assert_eq!(
        (counts.unsupported, counts.current),
        (
            unsupported_count,
            report.indexes.len() as u64 - unsupported_count
        )
    );
    assert!(
        db.ensure_indices_on_as("main", None)
            .await
            .unwrap()
            .indexes
            .is_empty(),
        "a second build has nothing to do"
    );
}

// The status reports `incompatible` by the verifier the search gate uses, over the gate's own
// segment selection, before any emptiness or coverage rule. An empty type holding a stale
// full-text index, and a loaded type whose only full-text segment is the untrained one that
// declares the analyzer, are refused by a search; each is `incompatible`, not `current` or
// `missing`. Stale is made by removing the analyzer certificate, the stand-in a changed
// analyzer generation produces.
// contract: E7, maintain:4
#[tokio::test]
async fn index_status_incompatible_follows_the_search_gate_issue_1607() {
    use omnigraph::db::IndexState;
    use omnigraph::error::OmniError;
    const SEARCH: &str =
        "query q($q: String) { match { $d: Doc search($d.body, $q) } return { $d.slug } }";
    // `built`: the type is emptied after a build, so a stale built index sits on no rows;
    // otherwise the type holds rows and its only full-text segment is the untrained one
    // that declares the analyzer.
    for emptied in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let schema = "node Doc { slug: String @key body: String @index rank: I32? @index }";
        let db = session(Omnigraph::init(uri, schema).await.unwrap());
        db.load_jsonl(
            r#"{"type":"Doc","data":{"slug":"a","body":"hello world","rank":1}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
        if emptied {
            db.ensure_indices_as(None).await.unwrap();
            mutate_main(
                &db,
                r#"query rm() { delete Doc where slug = "a" }"#,
                "rm",
                &params(&[]),
            )
            .await
            .unwrap();
            let report = db.index_status("main", None).await.unwrap();
            assert!(
                report
                    .indexes
                    .iter()
                    .all(|index| index.state == IndexState::Current)
            );
        }
        let find = |report: &omnigraph::db::IndexStatusReport, property: &str| {
            report
                .indexes
                .iter()
                .find(|index| index.property == property)
                .unwrap()
                .clone()
        };
        // Control: before the certificates go, nothing is incompatible and the gate admits a search.
        let report = db.index_status("main", None).await.unwrap();
        assert!(
            report
                .indexes
                .iter()
                .all(|index| index.state != IndexState::Incompatible)
        );
        query_main(&db, SEARCH, "q", &params(&[("$q", "hello")]))
            .await
            .unwrap();
        let removed = certificates(dir.path());
        assert!(!removed.is_empty());
        for certificate in &removed {
            std::fs::remove_file(certificate).unwrap();
        }
        let fresh = session(Omnigraph::open(uri).await.unwrap());
        let error = query_main(&fresh, SEARCH, "q", &params(&[("$q", "hello")]))
            .await
            .unwrap_err();
        assert!(
            matches!(error, OmniError::FullTextIndexRebuildRequired { .. }),
            "emptied={emptied}: {error}"
        );
        let report = fresh.index_status("main", None).await.unwrap();
        for property in ["slug", "body"] {
            let index = find(&report, property);
            assert_eq!(
                index.state,
                IndexState::Incompatible,
                "emptied={emptied} {property}"
            );
            assert_eq!(index.reason, Some("full_text_index_rebuild_required"));
        }
        // The scalar index is not a full-text index: the gate does not look at it.
        assert_ne!(find(&report, "rank").state, IndexState::Incompatible);
        assert_eq!(report.counts().incompatible, 2);
        // A load receipt, `upgrade --check` and `/readyz` read the same classification.
        assert!(
            fresh
                .index_status("main", None)
                .await
                .unwrap()
                .needing_attention()
                .any(|index| index.state == IndexState::Incompatible)
        );
    }
}
