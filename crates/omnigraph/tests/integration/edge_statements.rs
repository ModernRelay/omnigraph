//! Statements that name one edge (`Link`, `Unlink`, `Relink`) and the row
//! count each statement of a mutation declares. No GQ text spells either, so
//! the declarations are built here and run through
//! `Session::mutate_declaration_as_with_receipt`.

use omnigraph::changes::{ChangeFeedScope, ChangeOpKind};
use omnigraph::db::{CleanupPolicyOptions, Omnigraph, OptimizeRequest, ReadTarget};
use omnigraph::error::{ManifestConflictDetails, OmniError};
use omnigraph::loader::LoadMode;
use omnigraph::{BlobCell, ExternalBlobBase, ExternalBlobExecutionScope, ExternalBlobPolicy};
use omnigraph_compiler::ir::ParamMap;
use omnigraph_compiler::query::ast::{
    EdgeEnd, ExpectRows, LinkMutation, Literal, Mutation, NodeRef, RelinkMutation, RowCount,
    Statement, UnlinkMutation,
};
use std::num::NonZeroU64;

use crate::helpers::statements::{
    details, expecting, gq, link, number, relink, run, run_on, set, slug, text, unlink,
};
use crate::helpers::{Session, query_branch, read_managed_blob_bytes, session};

const SCHEMA: &str = r#"
node Person { slug: String @key  name: String? }
node Service { slug: String @key  status: String? }
node Region { zone: String  number: I32  @key(zone, number) }
node Note { text: String }
edge OwnedBy: Service -> Person @card(1..1) { since: I32? }
edge Backup: Service -> Person @card(1..1) { @key(@src, @dst)  tag: String? }
edge DependsOn: Service -> Service { reason: String }
edge Stint: Person -> Service { from_year: I32  role: String?  @key(@src, @dst, from_year) }
edge RunsIn: Service -> Region
edge About: Note -> Service
"#;

const SEED: &str = r#"
{"type":"Person","data":{"slug":"ann"}}
{"type":"Person","data":{"slug":"bob"}}
{"type":"Person","data":{"slug":"cy"}}
{"type":"Service","data":{"slug":"billing","status":"live"}}
{"type":"Service","data":{"slug":"ledger","status":"live"}}
{"type":"Region","data":{"zone":"eu","number":1}}
{"edge":"OwnedBy","from":"billing","to":"ann","data":{"since":2019}}
{"edge":"OwnedBy","from":"ledger","to":"ann","data":{"since":2020}}
{"edge":"Backup","from":"billing","to":"ann","data":{"tag":"first"}}
{"edge":"Backup","from":"ledger","to":"bob","data":{"tag":"second"}}
"#;

const READS: &str = r#"
query owners() {
    match { $s: Service  $p: Person  $s $o:ownedBy $p }
    return { $s.slug, $p.slug, $o.since, $o.@id as id }
    order { $s.slug asc, $p.slug asc }
}
query backups() {
    match { $s: Service  $p: Person  $s $b:backup $p }
    return { $s.slug, $p.slug, $b.tag, $b.@id as id }
    order { $s.slug asc, $p.slug asc }
}
query dependencies() {
    match { $a: Service  $b: Service  $a $d:dependsOn $b }
    return { $a.slug, $b.slug, $d.reason, $d.@id as id }
    order { $a.slug asc, $d.reason asc }
}
query stints() {
    match { $p: Person  $s: Service  $p $t:stint $s }
    return { $p.slug, $s.slug, $t.from_year, $t.role }
    order { $t.from_year asc }
}
query regions() {
    match { $s: Service  $r: Region  $s $e:runsIn $r }
    return { $s.slug, $r.number }
}
query people() { match { $p: Person } return { $p.slug, $p.name } order { $p.slug asc } }
query owned_of($p: String) {
    match { $x: Person { slug: $p }  $s: Service  $s ownedBy $x }
    return { $s.slug }
    order { $s.slug asc }
}
"#;

async fn graph(dir: &tempfile::TempDir) -> Session {
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    db.load("main", SEED, LoadMode::Append).await.unwrap();
    db
}

async fn rows(db: &Session, branch: &str, query: &str) -> Vec<Vec<String>> {
    let result = query_branch(db, branch, READS, query, &ParamMap::new())
        .await
        .unwrap();
    result
        .to_rust_json()
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            row.as_object()
                .unwrap()
                .values()
                .map(|value| match value.as_str() {
                    Some(text) => text.to_string(),
                    None => value.to_string(),
                })
                .collect()
        })
        .collect()
}

/// `rows` without the last column, the generated id.
async fn facts(db: &Session, query: &str) -> Vec<Vec<String>> {
    let mut rows = rows(db, "main", query).await;
    for row in &mut rows {
        row.pop();
    }
    rows
}

async fn commits(db: &Session) -> usize {
    db.list_commits(None).await.unwrap().len()
}

// contract: E2, write:9
#[tokio::test]
async fn each_statement_is_held_to_its_own_row_count() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    run(
        &db,
        gq("insert Person { slug: \"d1\", name: \"dup\" } \
            insert Person { slug: \"d2\", name: \"dup\" }"),
    )
    .await
    .unwrap();
    let before = (commits(&db).await, rows(&db, "main", "people").await);

    let named = |a: &str, b: &str| {
        gq(&format!(
            "update Person set {{ name: \"x\" }} where name = \"{a}\" \
             update Person set {{ name: \"y\" }} where slug = \"{b}\""
        ))
        .into_iter()
        .map(|statement| expecting(statement, RowCount::One))
        .collect::<Vec<_>>()
    };
    // Two rows in all either way: zero and two is not one and one.
    for (a, b, at, selected) in [
        ("nobody", "d2", 0, 0),
        ("dup", "ann", 0, 2),
        ("dup", "nobody", 0, 2),
    ] {
        let error = run(&db, named(a, b)).await.unwrap_err();
        assert_eq!(
            details(&error),
            &ManifestConflictDetails::RowExpectationFailed {
                statement: at,
                expected: ExpectRows::new(RowCount::One),
                selected,
            }
        );
        assert!(error.is_refusal());
    }
    // A later statement's refusal takes the earlier one's change with it.
    let mut late = named("nobody", "nobody");
    late[0] = expecting(
        gq("update Person set { name: \"x\" } where slug = \"ann\"").remove(0),
        RowCount::One,
    );
    let error = run(&db, late).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "statement 2 of mutation 'm' must address exactly one row and addresses 0; \
         nothing was written"
    );
    assert_eq!(
        before,
        (commits(&db).await, rows(&db, "main", "people").await)
    );

    // One and one publishes one commit.
    let receipt = run(&db, {
        let mut both = named("nobody", "bob");
        both[0] = expecting(
            gq("update Person set { name: \"x\" } where slug = \"ann\"").remove(0),
            RowCount::One,
        );
        both
    })
    .await
    .unwrap();
    assert!(receipt.commit.is_some());
    assert_eq!(receipt.result.affected_nodes, 2);
    assert_eq!(commits(&db).await, before.0 + 1);
}

// contract: write:9
#[tokio::test]
async fn a_row_count_is_of_direct_targets_changed_or_not() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    let one_of = |body: &str, count| vec![expecting(gq(body).remove(0), count)];

    // A row that already holds the value is addressed.
    run(
        &db,
        one_of(
            "update Service set { status: \"live\" } where slug = \"billing\"",
            RowCount::One,
        ),
    )
    .await
    .unwrap();
    // An upsert addresses one identity, there or not.
    for slug in ["ann", "new"] {
        let body = format!("upsert Person {{ slug: \"{slug}\", name: \"n\" }}");
        run(&db, one_of(&body, RowCount::One)).await.unwrap();
    }
    // The edge a node delete takes with it is not addressed by it.
    let region = vec![set("zone", text("eu")), set("number", number(1))];
    let runs_in = Mutation::Link(LinkMutation {
        type_name: "RunsIn".to_string(),
        from: slug("billing"),
        to: NodeRef::Key(region),
        key: Vec::new(),
        on_create: Vec::new(),
    });
    run(&db, vec![runs_in.into()]).await.unwrap();
    let cascade = run(&db, one_of("delete Region where number = 1", RowCount::One))
        .await
        .unwrap();
    assert_eq!(
        (cascade.result.affected_nodes, cascade.result.affected_edges),
        (1, 1)
    );
    // A row an earlier statement already deletes is addressed again.
    let mut twice = gq("delete Person where slug = \"new\" delete Person where slug = \"new\"");
    for statement in &mut twice {
        statement.expect = ExpectRows::new(RowCount::One);
    }
    let receipt = run(&db, twice).await.unwrap();
    assert_eq!(receipt.result.affected_nodes, 1);

    let services = |count, max| {
        let mut statement =
            gq("update Service set { status: \"old\" } where status = \"live\"").remove(0);
        statement.expect = ExpectRows::new(count).at_most(NonZeroU64::new(max).unwrap());
        vec![statement]
    };
    for (count, max, admitted) in [
        (RowCount::Some, 1, false),
        (RowCount::Many, 1, false),
        (RowCount::Optional, 5, false),
        (RowCount::Some, 2, true),
        (RowCount::Optional, 1, true),
        (RowCount::Some, 9, false),
    ] {
        assert_eq!(
            run(&db, services(count, max)).await.is_ok(),
            admitted,
            "{count:?} at most {max}"
        );
    }
}

// contract: write:10
#[tokio::test]
async fn linking_an_unkeyed_pair_twice_keeps_the_first_edge() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    let ensure = |reason| {
        vec![expecting(
            link(
                "DependsOn",
                "billing",
                "ledger",
                vec![set("reason", text(reason))],
            ),
            RowCount::One,
        )]
    };

    let created = run(&db, ensure("settlement")).await.unwrap();
    assert_eq!(created.result.affected_edges, 1);
    let edge = rows(&db, "main", "dependencies").await;
    assert_eq!(edge[0][..3], ["billing", "ledger", "settlement"]);

    let repeated = run(&db, ensure("other")).await.unwrap();
    assert_eq!(repeated.result.affected_edges, 0);
    assert!(
        repeated.commit.is_none(),
        "nothing changed, nothing published"
    );
    assert_eq!(rows(&db, "main", "dependencies").await, edge);

    // Within one mutation the second sees the first's staged edge, and the
    // opposite direction is another pair.
    let receipt = run(
        &db,
        vec![
            link(
                "DependsOn",
                "ledger",
                "billing",
                vec![set("reason", text("a"))],
            ),
            link(
                "DependsOn",
                "ledger",
                "billing",
                vec![set("reason", text("b"))],
            ),
        ],
    )
    .await
    .unwrap();
    assert_eq!(receipt.result.affected_edges, 1);
    assert_eq!(rows(&db, "main", "dependencies").await.len(), 2);
}

// contract: write:10
#[tokio::test]
async fn parallel_edges_refuse_every_statement_that_names_one() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    let insert = |reason: &str| {
        format!("insert DependsOn {{ from: \"billing\", to: \"ledger\", reason: \"{reason}\" }} ")
    };
    run(&db, gq(&(insert("a") + &insert("b")))).await.unwrap();
    let before = (commits(&db).await, rows(&db, "main", "dependencies").await);
    for statement in [
        link(
            "DependsOn",
            "billing",
            "ledger",
            vec![set("reason", text("c"))],
        ),
        unlink("DependsOn", "billing", "ledger"),
        relink("DependsOn", "billing", Some("ledger"), "billing"),
    ] {
        let error = run(&db, vec![statement]).await.unwrap_err();
        assert_eq!(
            details(&error),
            &ManifestConflictDetails::AmbiguousEdge {
                type_key: "edge:DependsOn".to_string(),
                matched: 2,
            }
        );
    }
    assert_eq!(
        before,
        (commits(&db).await, rows(&db, "main", "dependencies").await)
    );

    // One of them goes by id, and the pair names one edge again.
    let id = &before.1[0][3];
    run(&db, gq(&format!("delete DependsOn where @id = \"{id}\"")))
        .await
        .unwrap();
    let removed = run(&db, vec![unlink("DependsOn", "billing", "ledger")])
        .await
        .unwrap();
    assert_eq!(removed.result.affected_edges, 1);
    assert!(rows(&db, "main", "dependencies").await.is_empty());
}

// contract: write:10
#[tokio::test]
async fn a_keyed_link_is_found_by_its_whole_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    let stint = |year, role: &str| {
        Mutation::Link(LinkMutation {
            type_name: "Stint".to_string(),
            from: slug("ann"),
            to: slug("billing"),
            key: vec![set("from_year", number(year))],
            on_create: vec![set("role", text(role))],
        })
        .into()
    };
    run(&db, vec![stint(2019, "lead"), stint(2023, "advisor")])
        .await
        .unwrap();
    let again = run(&db, vec![stint(2019, "other")]).await.unwrap();
    assert!(again.commit.is_none());
    assert_eq!(
        rows(&db, "main", "stints").await,
        [
            ["ann", "billing", "2019", "lead"],
            ["ann", "billing", "2023", "advisor"]
        ]
    );
    let unlink = |year| {
        vec![Statement::from(Mutation::Unlink(UnlinkMutation {
            type_name: "Stint".to_string(),
            from: slug("ann"),
            to: slug("billing"),
            key: vec![set("from_year", number(year))],
        }))]
    };
    assert_eq!(
        run(&db, unlink(2019)).await.unwrap().result.affected_edges,
        1
    );
    // Gone already: allowed, unless the caller requires it.
    let gone = run(&db, unlink(2019)).await.unwrap();
    assert!(gone.commit.is_none());
    let mut required = unlink(2019);
    required[0].expect = ExpectRows::new(RowCount::One);
    let error = run(&db, required).await.unwrap_err();
    assert!(matches!(
        details(&error),
        ManifestConflictDetails::RowExpectationFailed { selected: 0, .. }
    ));
    assert_eq!(rows(&db, "main", "stints").await.len(), 1);
}

// contract: write:10
#[tokio::test]
async fn endpoints_are_named_by_a_composite_key_or_an_id_and_must_exist() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    let region = |n| NodeRef::Key(vec![set("number", number(n)), set("zone", text("eu"))]);
    let runs_in = |n| {
        vec![Statement::from(Mutation::Link(LinkMutation {
            type_name: "RunsIn".to_string(),
            from: NodeRef::Id(text("billing")),
            to: region(n),
            key: Vec::new(),
            on_create: Vec::new(),
        }))]
    };
    run(&db, runs_in(1)).await.unwrap();
    assert_eq!(rows(&db, "main", "regions").await, [["billing", "1"]]);

    let before = commits(&db).await;
    let missing = "edge type 'OwnedBy': __dst 'nobody' not found in Person";
    for statement in [
        unlink("OwnedBy", "billing", "nobody"),
        relink("OwnedBy", "billing", Some("nobody"), "bob"),
        relink("OwnedBy", "billing", None, "nobody"),
    ] {
        let error = run(&db, vec![statement]).await.unwrap_err().to_string();
        assert_eq!(error, missing);
    }
    let error = run(&db, runs_in(9)).await.unwrap_err().to_string();
    assert!(error.contains("not found in Region"), "{error}");
    assert_eq!(commits(&db).await, before);
}

// contract: write:10, E3
#[tokio::test]
async fn a_second_owner_is_refused_with_everything_beside_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    let before = commits(&db).await;
    let mut statements = gq("upsert Person { slug: \"dee\", name: \"Dee\" }");
    statements.push(link("OwnedBy", "billing", "dee", Vec::new()));
    let error = run(&db, statements).await.unwrap_err().to_string();
    assert!(error.contains("@card violation"), "{error}");
    let error = run(&db, vec![unlink("OwnedBy", "billing", "ann")])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("@card violation"), "{error}");
    assert_eq!(commits(&db).await, before);
    assert_eq!(rows(&db, "main", "people").await.len(), 3);
}

// contract: write:11, E3
#[tokio::test]
async fn relinking_a_required_unkeyed_edge_keeps_its_id_and_properties() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    // Traversal serves from a built adjacency index before the move.
    let owned = |person: &str| {
        let params = ParamMap::from([("p".to_string(), Literal::String(person.to_string()))]);
        let db = db.clone();
        async move {
            query_branch(&db, "main", READS, "owned_of", &params)
                .await
                .unwrap()
                .num_rows()
        }
    };
    assert_eq!((owned("ann").await, owned("bob").await), (2, 0));
    let old = rows(&db, "main", "owners").await;
    let before = commits(&db).await;

    let receipt = run(
        &db,
        vec![expecting(
            relink("OwnedBy", "billing", None, "bob"),
            RowCount::One,
        )],
    )
    .await
    .unwrap();
    assert_eq!(receipt.result.affected_edges, 1);
    assert_eq!(commits(&db).await, before + 1);
    let new = rows(&db, "main", "owners").await;
    assert_eq!(new[0], ["billing", "bob", "2019", &old[0][3]]);
    assert_eq!(new[1], old[1]);
    assert_eq!((owned("ann").await, owned("bob").await), (1, 1));

    // The feed carries one update of that edge.
    let page = db
        .commit_changes_page(
            &receipt.commit.unwrap().graph_commit_id,
            &ChangeFeedScope::default(),
            None,
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(page.block.changes.len(), 1);
    assert_eq!(page.block.changes[0].op, ChangeOpKind::Update);

    // Sent again it finds the edge where it put it; from the old owner it
    // finds none.
    let again = run(&db, vec![relink("OwnedBy", "billing", None, "bob")])
        .await
        .unwrap();
    assert!(again.commit.is_none());
    let stale = expecting(
        relink("OwnedBy", "billing", Some("ann"), "cy"),
        RowCount::One,
    );
    let error = run(&db, vec![stale]).await.unwrap_err();
    assert!(matches!(
        details(&error),
        ManifestConflictDetails::RowExpectationFailed { selected: 0, .. }
    ));
}

// contract: write:11, E3
#[tokio::test]
async fn relinking_a_required_keyed_edge_replaces_it_in_one_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    let before = commits(&db).await;
    let receipt = run(
        &db,
        vec![
            relink("Backup", "billing", Some("ann"), "bob"),
            relink("Backup", "ledger", None, "ann"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(receipt.result.affected_edges, 2);
    assert_eq!(commits(&db).await, before + 1);
    let expected = [
        ["billing", "bob", "first", "[\"billing\",\"bob\"]"],
        ["ledger", "ann", "second", "[\"ledger\",\"ann\"]"],
    ];
    assert_eq!(rows(&db, "main", "backups").await, expected);

    let page = db
        .commit_changes_page(
            &receipt.commit.unwrap().graph_commit_id,
            &ChangeFeedScope::default(),
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let mut changed: Vec<_> = page
        .block
        .changes
        .iter()
        .map(|change| (change.id.clone(), change.op))
        .collect();
    changed.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        changed,
        [
            ("[\"billing\",\"ann\"]".to_string(), ChangeOpKind::Delete),
            ("[\"billing\",\"bob\"]".to_string(), ChangeOpKind::Insert),
            ("[\"ledger\",\"ann\"]".to_string(), ChangeOpKind::Insert),
            ("[\"ledger\",\"bob\"]".to_string(), ChangeOpKind::Delete),
        ]
    );

    // Later writes, optimize and cleanup work on the two-commit version.
    run(&db, vec![relink("Backup", "billing", None, "cy")])
        .await
        .unwrap();
    db.optimize_as(None, OptimizeRequest::default())
        .await
        .unwrap();
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();
    let reopened = session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    assert_eq!(
        rows(&reopened, "main", "backups").await,
        [
            ["billing", "cy", "first", "[\"billing\",\"cy\"]"],
            ["ledger", "ann", "second", "[\"ledger\",\"ann\"]"],
        ]
    );
}

// contract: write:11, E1
#[tokio::test]
async fn a_keyed_relink_on_a_branch_the_handle_is_not_bound_to_replaces_the_edge_there() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    db.branch_create_from(ReadTarget::branch("main"), "side")
        .await
        .unwrap();
    let main = rows(&db, "main", "backups").await;

    // The removal and its replacement commit under the write's own captured
    // authority, the branch's, and not the schema view the handle is bound to.
    let receipt = run_on(
        &db,
        "side",
        vec![relink("Backup", "billing", Some("ann"), "bob")],
    )
    .await
    .unwrap();
    assert_eq!(receipt.result.affected_edges, 1);
    assert_eq!(
        rows(&db, "side", "backups").await,
        [
            ["billing", "bob", "first", "[\"billing\",\"bob\"]"],
            ["ledger", "bob", "second", "[\"ledger\",\"bob\"]"],
        ]
    );
    assert_eq!(rows(&db, "main", "backups").await, main);

    // A second write on the branch reads the first one's version, and a fresh
    // handle sees the same.
    run_on(&db, "side", vec![relink("Backup", "billing", None, "cy")])
        .await
        .unwrap();
    let reopened = session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    assert_eq!(
        rows(&reopened, "side", "backups").await,
        [
            ["billing", "cy", "first", "[\"billing\",\"cy\"]"],
            ["ledger", "bob", "second", "[\"ledger\",\"bob\"]"],
        ]
    );
    assert_eq!(rows(&reopened, "main", "backups").await, main);
}

// contract: write:11
#[tokio::test]
async fn a_relink_that_finds_no_edge_still_needs_the_node_it_moves_to() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    let before = commits(&db).await;
    // No `DependsOn` edge exists, so each relink matches nothing; the moved end
    // is refused as it is when an edge matches.
    for statement in [
        relink("DependsOn", "billing", None, "nobody"),
        relink("DependsOn", "billing", Some("ledger"), "nobody"),
    ] {
        let error = run(&db, vec![statement]).await.unwrap_err().to_string();
        assert_eq!(
            error,
            "edge type 'DependsOn': __dst 'nobody' not found in Service"
        );
    }
    assert_eq!(commits(&db).await, before);

    // A node that exists leaves a relink with nothing to move and no commit.
    let receipt = run(&db, vec![relink("DependsOn", "billing", None, "ledger")])
        .await
        .unwrap();
    assert_eq!(
        (receipt.commit.is_some(), receipt.result.affected_edges),
        (false, 0)
    );
    assert_eq!(commits(&db).await, before);

    // A node the mutation itself creates is one that exists.
    let mut statements = gq("insert Service { slug: \"fresh\" }");
    statements.push(link("OwnedBy", "fresh", "ann", Vec::new()));
    statements.push(link("Backup", "fresh", "ann", Vec::new()));
    statements.push(relink("DependsOn", "billing", None, "fresh"));
    let receipt = run(&db, statements).await.unwrap();
    assert_eq!(receipt.result.affected_edges, 2);
    assert_eq!(rows(&db, "main", "dependencies").await.len(), 0);
}

// contract: write:11
#[tokio::test]
async fn keyed_edges_can_trade_places_but_not_collide() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    let stint = |person: &str| {
        Statement::from(Mutation::Link(LinkMutation {
            type_name: "Stint".to_string(),
            from: slug(person),
            to: slug("billing"),
            key: vec![set("from_year", number(2020))],
            on_create: vec![set("role", text(person))],
        }))
    };
    run(&db, vec![stint("ann"), stint("bob")]).await.unwrap();
    let step = |was: &str, now: &str| {
        Statement::from(Mutation::Relink(RelinkMutation {
            type_name: "Stint".to_string(),
            end: EdgeEnd::From,
            anchor: slug("billing"),
            was: Some(slug(was)),
            now: slug(now),
            key: vec![set("from_year", number(2020))],
        }))
    };
    // bob's stint goes to cy, and ann's takes the identity bob's left.
    let receipt = run(&db, vec![step("bob", "cy"), step("ann", "bob")])
        .await
        .unwrap();
    assert_eq!(receipt.result.affected_edges, 2);
    assert_eq!(
        rows(&db, "main", "stints")
            .await
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        [
            ["bob", "billing", "2020", "ann"].map(String::from).to_vec(),
            ["cy", "billing", "2020", "bob"].map(String::from).to_vec(),
        ]
        .into()
    );
    let before = commits(&db).await;
    let error = run(&db, vec![step("bob", "cy")]).await.unwrap_err();
    assert!(matches!(error, OmniError::KeyConflict { .. }), "{error:?}");
    // An edge written in the same mutation has no committed row to replace.
    let error = run(&db, vec![stint("ann"), step("ann", "cy")])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("final endpoints"), "{error}");
    assert_eq!(commits(&db).await, before);
}

// contract: write:1, write:11
#[tokio::test]
async fn an_unkeyed_edge_moves_with_its_blob_and_from_a_staged_row() {
    let dir = tempfile::tempdir().unwrap();
    let schema = SCHEMA.replace("reason: String }", "reason: String  proof: Blob? }");
    let uri = dir.path().to_str().unwrap();
    let db = session(Omnigraph::init(uri, &schema).await.unwrap());
    db.load("main", SEED, LoadMode::Append).await.unwrap();
    db.load(
        "main",
        r#"{"edge":"DependsOn","from":"billing","to":"ledger","data":{"reason":"audit","proof":"base64:cHJvb2Y="}}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let id = rows(&db, "main", "dependencies").await[0][3].clone();
    let blob = |id: &str| BlobCell {
        entity: omnigraph::EntityKind::Edge,
        type_name: "DependsOn".to_string(),
        id: id.to_string(),
        property: "proof".to_string(),
    };
    run(&db, vec![relink("DependsOn", "billing", None, "billing")])
        .await
        .unwrap();
    let moved = rows(&db, "main", "dependencies").await;
    assert_eq!(moved, [["billing", "billing", "audit", &id]]);
    assert_eq!(
        read_managed_blob_bytes(&db, ReadTarget::branch("main"), blob(&id)).await,
        b"proof"
    );

    // A move of an external reference would copy what it names.
    let outside = tempfile::tempdir().unwrap();
    let file = outside.path().join("proof.txt");
    std::fs::write(&file, b"outside").unwrap();
    let base = url::Url::from_directory_path(outside.path().canonicalize().unwrap()).unwrap();
    let source = url::Url::from_file_path(file.canonicalize().unwrap()).unwrap();
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(base, ExternalBlobExecutionScope::EmbeddedOnly).unwrap(),
    ])
    .unwrap();
    let trusting = session(
        Omnigraph::open(uri)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );
    let line = format!(
        "{{\"edge\":\"DependsOn\",\"from\":\"billing\",\"to\":\"billing\",\"data\":{{\"reason\":\"audit\",\"proof\":\"{source}\"}}}}"
    );
    trusting
        .load("main", &line, LoadMode::Overwrite)
        .await
        .unwrap();
    let error = run(
        &trusting,
        vec![relink("DependsOn", "billing", None, "ledger")],
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("external Blob"), "{error}");
    run(&trusting, gq("delete DependsOn where reason = \"audit\""))
        .await
        .unwrap();
    let db = session(Omnigraph::open(uri).await.unwrap());

    // Created, then moved, in one mutation: one edge, at its last place.
    let receipt = run(
        &db,
        vec![
            link(
                "DependsOn",
                "ledger",
                "ledger",
                vec![set("reason", text("new"))],
            ),
            expecting(
                relink("DependsOn", "ledger", None, "billing"),
                RowCount::One,
            ),
        ],
    )
    .await
    .unwrap();
    assert_eq!(receipt.result.affected_edges, 2);
    let after = facts(&db, "dependencies").await;
    assert_eq!(after, [["ledger", "billing", "new"]]);
}

// contract: merge:2, merge:3, write:10
#[tokio::test]
async fn links_made_on_two_branches_both_survive_an_unkeyed_merge() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    db.branch_create_from(ReadTarget::branch("main"), "side")
        .await
        .unwrap();
    let ensure = |reason| {
        vec![link(
            "DependsOn",
            "billing",
            "ledger",
            vec![set("reason", text(reason))],
        )]
    };
    run(&db, ensure("main")).await.unwrap();
    run_on(&db, "side", ensure("side")).await.unwrap();
    db.branch_merge("side", "main").await.unwrap();
    assert_eq!(rows(&db, "main", "dependencies").await.len(), 2);

    // Moves of one edge to two places are a conflict, not a choice.
    db.branch_create_from(ReadTarget::branch("main"), "left")
        .await
        .unwrap();
    run(&db, vec![relink("OwnedBy", "billing", None, "bob")])
        .await
        .unwrap();
    run_on(&db, "left", vec![relink("OwnedBy", "billing", None, "cy")])
        .await
        .unwrap();
    let error = db.branch_merge("left", "main").await.unwrap_err();
    assert!(matches!(error, OmniError::MergeConflicts(_)), "{error:?}");
}

// contract: write:1
#[tokio::test]
async fn removal_and_creation_stay_in_separate_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let db = graph(&dir).await;
    let mut statements = gq("insert Person { slug: \"eve\" }");
    statements.push(unlink("OwnedBy", "billing", "ann"));
    let error = run(&db, statements).await.unwrap_err().to_string();
    assert!(error.contains("mixes deletes"), "{error}");
    // Two unlinks of one edge delete it once and each address it.
    run(
        &db,
        vec![link(
            "DependsOn",
            "billing",
            "ledger",
            vec![set("reason", text("r"))],
        )],
    )
    .await
    .unwrap();
    let twice = vec![
        expecting(unlink("DependsOn", "billing", "ledger"), RowCount::One),
        expecting(unlink("DependsOn", "billing", "ledger"), RowCount::One),
    ];
    assert_eq!(run(&db, twice).await.unwrap().result.affected_edges, 1);
    assert_eq!(facts(&db, "dependencies").await.len(), 0);
}
