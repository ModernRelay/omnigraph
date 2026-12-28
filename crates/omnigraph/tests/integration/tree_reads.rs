//! Tree reads (`Session::query_tree_with_head`): lists of lists answered by
//! one flat read per level. No GQ text spells a tree, so each level's clauses
//! are parsed from a GQ read and assembled here.

use std::collections::BTreeMap;

use arrow_array::Array;
use omnigraph::db::{Omnigraph, ReadTarget};
use omnigraph::error::OmniError;
use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
use omnigraph::loader::LoadMode;
use omnigraph::{CHILD_ORDINAL, PARENT_OCCURRENCE, TreeResult};
use omnigraph_compiler::ir::ParamMap;
use omnigraph_compiler::query::ast::Literal;
use omnigraph_compiler::query::tree::{MAX_TREE_LISTS, TreeLevel, TreeList, TreeRead};
use omnigraph_compiler::result::QueryResult;
use serde_json::{Value, json};

use crate::helpers::{Session, query_main, session, with_setting};

const SCHEMA: &str = r#"
node Service { slug: String @key  tier: I32? }
node Incident { slug: String @key  severity: I32?  open: Bool }
node Person { slug: String @key }
edge DependsOn: Service -> Service { reason: String? }
edge Affects: Incident -> Service
edge OwnedBy: Service -> Person
"#;

async fn graph(dir: &tempfile::TempDir, seed: &str) -> Session {
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    db.load("main", seed, LoadMode::Append).await.unwrap();
    db
}

fn node(kind: &str, data: Value) -> String {
    json!({ "type": kind, "data": data }).to_string() + "\n"
}

fn edge(kind: &str, from: &str, to: &str) -> String {
    json!({ "edge": kind, "from": from, "to": to, "data": {} }).to_string() + "\n"
}

/// `web` depends on `api` and `jobs`, which both depend on `db`. Incidents hit
/// `db` four times, `api` once and `web` never.
fn diamond() -> String {
    let mut seed = String::new();
    for (slug, tier) in [("web", 1), ("api", 2), ("jobs", 2), ("db", 3)] {
        seed += &node("Service", json!({ "slug": slug, "tier": tier }));
    }
    for (slug, severity, open) in [
        ("i1", json!(1), true),
        ("i2", json!(3), true),
        ("i3", json!(3), false),
        ("i4", json!(null), true),
        ("i5", json!(2), true),
    ] {
        seed += &node(
            "Incident",
            json!({ "slug": slug, "severity": severity, "open": open }),
        );
    }
    seed += &node("Person", json!({ "slug": "ann" }));
    seed += &node("Person", json!({ "slug": "bob" }));
    for (from, to) in [
        ("web", "api"),
        ("web", "jobs"),
        ("api", "db"),
        ("jobs", "db"),
    ] {
        seed += &edge("DependsOn", from, to);
    }
    for incident in ["i1", "i2", "i3", "i4"] {
        seed += &edge("Affects", incident, "db");
    }
    seed += &edge("Affects", "i5", "api");
    for person in ["ann", "bob"] {
        seed += &edge("OwnedBy", "db", person);
    }
    seed
}

/// The clauses of the GQ read `body`, holding `lists`.
fn level(body: &str, lists: Vec<TreeList>) -> TreeLevel {
    let file =
        omnigraph_compiler::query::parser::parse_query(&format!("query l() {{ {body} }}")).unwrap();
    let decl = file.single_decl().clone();
    TreeLevel {
        match_clause: decl.match_clause,
        return_clause: decl.return_clause,
        distinct: decl.distinct,
        order_clause: decl.order_clause,
        limit: decl.limit,
        lists,
    }
}

fn list(name: &str, parent: &str, body: &str, lists: Vec<TreeList>) -> TreeList {
    TreeList {
        name: name.to_string(),
        parent: parent.to_string(),
        level: level(body, lists),
    }
}

fn tree(root: TreeLevel) -> TreeRead {
    TreeRead {
        name: "tree".to_string(),
        params: Vec::new(),
        root,
    }
}

async fn read(db: &Session, tree: &TreeRead) -> Result<TreeResult, OmniError> {
    db.query_tree_with_head(ReadTarget::branch("main"), tree, &ParamMap::new())
        .await
        .map(|(result, _)| result)
}

/// The tree as nested JSON, by nothing but the occurrence and ordinal columns.
fn nested(result: &TreeResult) -> Value {
    let mut levels: Vec<Vec<Value>> = result
        .levels
        .iter()
        .map(|level| {
            let rows = QueryResult::new(level.rows.schema(), vec![level.rows.clone()]);
            rows.to_rust_json().unwrap().as_array().unwrap().clone()
        })
        .collect();
    for place in (1..levels.len()).rev() {
        let level = &result.levels[place];
        let parent = level.parent.unwrap();
        for row in levels[parent].iter_mut() {
            row[&level.name] = json!([]);
        }
        for mut row in std::mem::take(&mut levels[place]) {
            let row_fields = row.as_object_mut().unwrap();
            let occurrence = row_fields.remove(PARENT_OCCURRENCE).unwrap();
            let ordinal = row_fields.remove(CHILD_ORDINAL).unwrap();
            let at = usize::try_from(occurrence.as_u64().unwrap()).unwrap();
            let children = levels[parent][at][&level.name].as_array_mut().unwrap();
            assert_eq!(children.len() as u64, ordinal.as_u64().unwrap());
            children.push(row);
        }
    }
    Value::Array(levels.swap_remove(0))
}

const DEPENDENCIES: &str = "match { $s dependsOn $d  $d: Service } \
     return { $d.slug as slug } order { $d.slug asc }";
const INCIDENTS: &str = "match { $i: Incident  $i affects $d } return { $i.slug as slug }";

// contract: read:13, read:14
#[tokio::test]
async fn a_node_under_two_parents_has_its_lists_under_each() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir, &diamond()).await;
    let incidents = |parent: &str| {
        let body = INCIDENTS.replace("$d", &format!("${parent}"));
        list(
            "incidents",
            parent,
            &(body + " order { $i.slug desc } limit 2"),
            vec![],
        )
    };
    let of_dependency = list(
        "dependencies",
        "d",
        "match { $d dependsOn $e  $e: Service } return { $e.slug as slug } order { $e.slug asc }",
        vec![incidents("e")],
    );
    let result = read(
        &db,
        &tree(level(
            "match { $s: Service { slug: \"web\" } } return { $s.slug as slug }",
            vec![list("dependencies", "s", DEPENDENCIES, vec![of_dependency])],
        )),
    )
    .await
    .unwrap();
    let below = json!([{ "slug": "db", "incidents": [{ "slug": "i4" }, { "slug": "i3" }] }]);
    assert_eq!(
        nested(&result),
        json!([{ "slug": "web", "dependencies": [
            { "slug": "api", "dependencies": below },
            { "slug": "jobs", "dependencies": below },
        ]}])
    );
    let names: Vec<_> = result
        .levels
        .iter()
        .map(|level| (level.name.as_str(), level.parent, level.rows.num_rows()))
        .collect();
    assert_eq!(
        names,
        [
            ("tree", None, 1),
            ("dependencies", Some(0), 2),
            ("dependencies", Some(1), 2),
            ("incidents", Some(2), 4),
        ]
    );
}

// contract: read:13, read:14
#[tokio::test]
async fn lists_beside_each_other_do_not_multiply_or_cut_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir, &diamond()).await;
    let on = |name: &str, body: &str| list(name, "s", body, vec![]);
    let owners = on(
        "owners",
        "match { $s ownedBy $p  $p: Person } return { $p.slug as slug } order { $p.slug asc }",
    );
    let affects = "match { $i: Incident  $i affects $s }";
    let worst = on(
        "worst",
        &format!(
            "{affects} return {{ $i.slug as slug }} order {{ $i.severity desc, $i.slug asc }} limit 2"
        ),
    );
    let totals = on(
        "totals",
        &format!(
            "{affects} return {{ count($i) as all, max($i.severity) as worst, sum($i.severity) as sum }}"
        ),
    );
    let by_state = on(
        "by_state",
        &format!("{affects} return {{ $i.open as open, count($i) as n }} order {{ $i.open asc }}"),
    );
    let root = |lists| {
        tree(level(
            "match { $s: Service $s.tier != 2 } return { $s.slug as slug } order { $s.slug asc }",
            lists,
        ))
    };
    let result = read(
        &db,
        &root(vec![owners.clone(), worst, totals.clone(), by_state]),
    )
    .await
    .unwrap();
    assert_eq!(
        nested(&result),
        json!([
            {
                "slug": "db",
                "owners": [{ "slug": "ann" }, { "slug": "bob" }],
                "worst": [{ "slug": "i2" }, { "slug": "i3" }],
                "totals": [{ "all": 4, "worst": 3, "sum": 7.0 }],
                "by_state": [{ "open": false, "n": 1 }, { "open": true, "n": 3 }],
            },
            {
                "slug": "web",
                "owners": [],
                "worst": [],
                "totals": [{ "all": 0 }],
                "by_state": [],
            },
        ])
    );
    // JSON leaves a null out; the row holds it.
    let totals_rows = &result.levels[3].rows;
    for name in ["worst", "sum"] {
        assert_eq!(totals_rows.column_by_name(name).unwrap().null_count(), 1);
    }
    let mut none = totals.clone();
    none.level.limit = Some(0);
    let none = read(&db, &root(vec![none])).await.unwrap();
    assert_eq!(
        none.levels[1].rows.num_rows(),
        0,
        "a limit of 0 keeps no total"
    );
    let alone = read(&db, &root(vec![totals])).await.unwrap();
    assert_eq!(alone.levels[1].rows, result.levels[3].rows);
}

/// Every list of a random graph against the same list read for its parent
/// alone, with ties, nulls and limits on both sides of each list's length.
// contract: read:13
#[tokio::test]
async fn each_list_is_what_its_parent_alone_would_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    let mut seed = String::new();
    for n in 0..60 {
        seed += &node(
            "Service",
            json!({ "slug": format!("s{n:02}"), "tier": random(3) }),
        );
    }
    for n in 0..400 {
        let severity = match random(5) {
            0 => Value::Null,
            severity => json!(severity),
        };
        seed += &node(
            "Incident",
            json!({ "slug": format!("i{n:03}"), "severity": severity, "open": random(2) == 0 }),
        );
        // A few services take most incidents, and some take none.
        let service = random(50) * random(2) + random(5);
        seed += &edge("Affects", &format!("i{n:03}"), &format!("s{service:02}"));
    }
    let db = graph(&dir, &seed).await;
    for (order, limit) in [
        ("$i.severity desc", "limit 3"),
        ("$i.severity asc, $i.open desc", "limit 1"),
        ("$i.open asc", "limit 1000"),
        ("$i.severity desc", ""),
    ] {
        let clauses = format!("return {{ $i.slug as slug }} order {{ {order} }} {limit}");
        let result = read(
            &db,
            &tree(level(
                "match { $s: Service } return { $s.slug as slug } order { $s.slug asc }",
                vec![list(
                    "incidents",
                    "s",
                    &format!("match {{ $i: Incident  $i affects $s }} {clauses}"),
                    vec![],
                )],
            )),
        )
        .await
        .unwrap();
        let answer = nested(&result);
        assert_eq!(answer.as_array().unwrap().len(), 60);
        let source = format!(
            "query one($slug: String) {{ match {{ $s: Service {{ slug: $slug }} \
             $i: Incident  $i affects $s }} {clauses} }}"
        );
        for service in answer.as_array().unwrap() {
            let slug = service["slug"].as_str().unwrap().to_string();
            let params = ParamMap::from([("slug".to_string(), Literal::String(slug))]);
            let alone = query_main(&db, &source, "one", &params).await.unwrap();
            assert_eq!(
                service["incidents"],
                alone.to_rust_json().unwrap(),
                "{order} {limit}"
            );
        }
    }
}

// contract: read:13
#[tokio::test]
async fn the_number_of_reads_follows_the_levels_and_not_the_rows() {
    let mut scans = BTreeMap::new();
    for services in [2_usize, 200] {
        let dir = tempfile::tempdir().unwrap();
        let mut seed = String::new();
        for n in 0..services {
            seed += &node("Service", json!({ "slug": format!("s{n}"), "tier": 1 }));
            seed += &node("Incident", json!({ "slug": format!("i{n}"), "open": true }));
            seed += &edge("Affects", &format!("i{n}"), &format!("s{n}"));
        }
        let db = graph(&dir, &seed).await;
        let probes = QueryIoProbes::default();
        let incidents = "match { $i: Incident  $i affects $s } return { $i.slug as slug }";
        let result = with_query_io_probes(
            probes.clone(),
            read(
                &db,
                &tree(level(
                    "match { $s: Service } return { $s.slug as slug }",
                    vec![
                        list("incidents", "s", incidents, vec![]),
                        list("again", "s", incidents, vec![]),
                    ],
                )),
            ),
        )
        .await
        .unwrap();
        assert_eq!(result.levels[1].rows.num_rows(), services);
        scans.insert(services, probes.node_scan_projections.lock().unwrap().len());
    }
    assert!(scans[&2] > 0);
    assert_eq!(scans[&2], scans[&200], "{scans:?}");
}

// contract: read:13, E5
#[tokio::test]
async fn the_levels_of_a_tree_share_one_memory_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut seed = String::new();
    // Every service depends on the one hub, whose incidents then repeat.
    for n in 0..300 {
        seed += &node("Service", json!({ "slug": format!("s{n:03}"), "tier": 1 }));
        if n > 0 {
            seed += &edge("DependsOn", &format!("s{n:03}"), "s000");
        }
        seed += &node(
            "Incident",
            json!({ "slug": format!("incident-{n:03}-{}", "x".repeat(200)), "open": true }),
        );
        let incident = format!("incident-{n:03}-{}", "x".repeat(200));
        seed += &edge("Affects", &incident, "s000");
    }
    let db = with_setting(&graph(&dir, &seed).await, "query_memory_bytes", "8388608");
    let below = |lists| list("dependencies", "s", DEPENDENCIES, lists);
    let root = |lists| {
        tree(level(
            "match { $s: Service } return { $s.slug as slug }",
            lists,
        ))
    };
    let shallow = read(&db, &root(vec![below(vec![])])).await.unwrap();
    assert_eq!(shallow.levels[1].rows.num_rows(), 299);
    let repeated = list("incidents", "d", INCIDENTS, vec![]);
    let error = read(&db, &root(vec![below(vec![repeated])]))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, OmniError::ResourceLimitExceeded { resource, .. } if resource == "query_memory_bytes"),
        "{error:?}"
    );
}

// contract: read:3, read:13
#[tokio::test]
async fn a_tree_reads_one_commit_and_an_empty_root_has_empty_lists() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir, &diamond()).await;
    let root = |slug: &str| {
        tree(level(
            &format!("match {{ $s: Service {{ slug: \"{slug}\" }} }} return {{ $s.slug as slug }}"),
            vec![list("dependencies", "s", DEPENDENCIES, vec![])],
        ))
    };
    let (before, head) = db
        .query_tree_with_head(ReadTarget::branch("main"), &root("web"), &ParamMap::new())
        .await
        .unwrap();
    db.load("main", &edge("DependsOn", "web", "db"), LoadMode::Append)
        .await
        .unwrap();
    let old = ReadTarget::Snapshot(omnigraph::db::SnapshotId::new(head.unwrap()));
    let (again, _) = db
        .query_tree_with_head(old, &root("web"), &ParamMap::new())
        .await
        .unwrap();
    assert_eq!(nested(&before), nested(&again));
    assert_eq!(
        read(&db, &root("web")).await.unwrap().levels[1]
            .rows
            .num_rows(),
        3
    );
    let none = read(&db, &root("nope")).await.unwrap();
    assert_eq!(nested(&none), json!([]));
    assert_eq!(none.levels[1].rows.schema(), before.levels[1].rows.schema());
}

// contract: read:13
#[tokio::test]
async fn a_tree_that_cannot_be_split_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir, &diamond()).await;
    let services = "match { $s: Service } return { $s.slug as slug }";
    let deps = |name: &str, parent: &str| list(name, parent, DEPENDENCIES, vec![]);
    let many = (0..=MAX_TREE_LISTS)
        .map(|n| deps(&format!("l{n}"), "s"))
        .collect();
    for (root, message) in [
        (
            level(services, vec![deps("a", "s"), deps("a", "s")]),
            "two lists named `a`",
        ),
        (
            level(services, vec![deps("a", "x")]),
            "hangs on `$x`, which `tree` does not declare",
        ),
        (level(services, many), "may hold 64 lists"),
        (
            level(
                "match { $s: Service } return distinct { $s.slug }",
                vec![deps("a", "s")],
            ),
            "the rows of `tree` are groups",
        ),
        (
            level(
                services,
                vec![list(
                    "busy",
                    "s",
                    "match { $i: Incident  $i affects $s } return { count($i) > 2 as busy }",
                    vec![],
                )],
            ),
            "each item is an aggregate alone",
        ),
        (
            level(
                services,
                vec![list(
                    "few",
                    "s",
                    "match { $i: Incident  $i affects $s } return { count($i) in [0, 1] as few }",
                    vec![],
                )],
            ),
            "each item is an aggregate alone",
        ),
        (
            level(
                "match { $s: Service } return { $s.tier, count($s) in [0, 1] as few }",
                vec![deps("a", "s")],
            ),
            "the rows of `tree` are groups",
        ),
        (
            level(
                services,
                vec![list(
                    "a",
                    "s",
                    "match { $s dependsOn $d  $d: Service } return { $d.tier as child_ordinal }",
                    vec![],
                )],
            ),
            "a column every list already has",
        ),
    ] {
        let error = read(&db, &tree(root)).await.unwrap_err().to_string();
        assert!(error.contains(message), "{error}");
    }
}

/// A root ordered by a search says whether the search was exhaustive, and its
/// lists hang on the rows the search kept.
// contract: read:4, read:13
#[tokio::test]
async fn a_root_ordered_by_a_search_reports_it() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema = SCHEMA.replace("tier: I32? }", "tier: I32?  at: Vector(2)? }");
    let db = session(Omnigraph::init(uri, &schema).await.unwrap());
    let mut seed = String::new();
    for (slug, at) in [("near", [1.0, 0.0]), ("far", [9.0, 0.0])] {
        seed += &node("Service", json!({ "slug": slug, "at": at }));
        seed += &node(
            "Incident",
            json!({ "slug": format!("i-{slug}"), "open": true }),
        );
        seed += &edge("Affects", &format!("i-{slug}"), slug);
    }
    db.load("main", &seed, LoadMode::Append).await.unwrap();
    let mut nearest = tree(level(
        "match { $s: Service } return { $s.slug as slug } order { nearest($s.at, $q) } limit 1",
        vec![list(
            "incidents",
            "s",
            &INCIDENTS.replace("$d", "$s"),
            vec![],
        )],
    ));
    nearest.params = omnigraph_compiler::query::parser::parse_query(
        "query p($q: Vector(2)) { match { $s: Service } return { $s.slug } }",
    )
    .unwrap()
    .single_decl()
    .params
    .clone();
    let query = Literal::List(vec![Literal::Float(0.0), Literal::Float(0.0)]);
    let params = ParamMap::from([("q".to_string(), query)]);
    let (result, _) = db
        .query_tree_with_head(ReadTarget::branch("main"), &nearest, &params)
        .await
        .unwrap();
    assert_eq!(
        nested(&result),
        json!([{ "slug": "near", "incidents": [{ "slug": "i-near" }] }])
    );
    assert!(result.levels[0].ranking.as_ref().unwrap().exhaustive);
    assert!(result.levels[1].ranking.is_none());
}
