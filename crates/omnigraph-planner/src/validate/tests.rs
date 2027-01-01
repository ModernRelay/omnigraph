//! Each acceptance check refuses the plan it exists for. Rust and not
//! `.gqt`: a case only reaches plans the planner builds, and the planner
//! builds none of these; each test plans a query, breaks one thing its query
//! requires, and asserts the check that names it.

use std::sync::Arc;

use omnigraph_compiler::CheckedRead;
use omnigraph_compiler::catalog::{Catalog, build_catalog};
use omnigraph_compiler::ir::{IRExpr, ParamMap, QueryIR};
use omnigraph_compiler::query::ast::Literal;
use omnigraph_compiler::schema::parser::parse_schema;

use super::*;
use crate::fixture_bounds::BOUNDS;
use crate::logical::{ColumnRef, IDENTITY_MEMBER};
use crate::operation::TableRef;
use crate::physical::{PhysicalNode, PhysicalPlan, ScanInput};
use crate::source::{MemorySource, NodeTypeSpec};

#[path = "../../../omnigraph-formats/tests/specimen/mod.rs"]
mod specimen;

const SCHEMA: &str = r#"
node Doc {
    slug: String @key
    title: String @index
    year: I64
    open: Bool
    rank: I32?
    score: F64
    born: Date
    tags: [String]
    embedding: Vector(2)
}
edge Cites: Doc -> Doc
"#;

/// The canonical id of a `Doc` by its String key, as a stand-in for the
/// loader's derivation: `id:<value>`.
struct Keys;

impl KeyIds for Keys {
    fn canonical_key_id(
        &self,
        type_key: &str,
        value: &Literal,
        _ty: &omnigraph_compiler::types::ExprType,
    ) -> Option<String> {
        match (type_key, value) {
            ("node:Doc", Literal::String(key)) => Some(format!("id:{key}")),
            _ => None,
        }
    }
}

struct Fixture {
    catalog: Catalog,
    checked: CheckedRead,
    ir: QueryIR,
    params: ParamMap,
    source: MemorySource,
}

impl Fixture {
    fn new(query: &str, params: &[(&str, Literal)]) -> Self {
        Self::with_schema(SCHEMA, query, params)
    }

    fn with_schema(schema: &str, query: &str, params: &[(&str, Literal)]) -> Self {
        let catalog = build_catalog(&parse_schema(schema).unwrap()).unwrap();
        let decl = omnigraph_compiler::find_named_query(query, "q").unwrap();
        let checked = CheckedRead::check(&catalog, &decl).unwrap();
        let ir = omnigraph_compiler::lower_query(&catalog, checked.query()).unwrap();
        let mut source = MemorySource::default().with_edge_version("Cites", 1);
        for (name, node_type) in &catalog.node_types {
            source = source.with_node_type(
                name,
                NodeTypeSpec {
                    table: TableRef::dataset(format!("node:{name}"), format!("node/{name}"), None),
                    version: Some(1),
                    columns: catalog.system_columns,
                    schema: Arc::clone(&node_type.arrow_schema),
                    key: node_type.key.clone().unwrap_or_default(),
                    object_columns: node_type
                        .arrow_schema
                        .fields()
                        .iter()
                        .map(|field| field.name().clone())
                        .collect(),
                    object_fields: node_type.node_object_fields().cloned().collect(),
                    row_count: None,
                },
            );
        }
        Self {
            catalog,
            checked,
            ir,
            params: params
                .iter()
                .map(|(name, value)| (name.to_string(), value.clone()))
                .collect(),
            source,
        }
    }

    fn traced(&self) -> crate::gate::Traced {
        crate::gate::plan_traced(&self.ir, &self.source, &BOUNDS, false).expect("the query plans")
    }

    fn plan(&self) -> PhysicalPlan {
        self.traced().optimized.physical
    }

    fn derivation(&self) -> Option<Derivation> {
        self.traced().derivation()
    }

    fn accept(&self, plan: PhysicalPlan) -> Result<AcceptedPlan, ValidationError> {
        self.accept_with(plan, self.derivation())
    }

    fn input(&self) -> AcceptInput<'_> {
        AcceptInput {
            checked: &self.checked,
            catalog: &self.catalog,
            ir: &self.ir,
            params: &self.params,
            keys: &Keys,
            limits: ValidationLimits::DEFAULT,
        }
    }

    fn accept_with(
        &self,
        plan: PhysicalPlan,
        derivation: Option<Derivation>,
    ) -> Result<AcceptedPlan, ValidationError> {
        let input = AcceptInput {
            checked: &self.checked,
            catalog: &self.catalog,
            ir: &self.ir,
            params: &self.params,
            keys: &Keys,
            limits: ValidationLimits::DEFAULT,
        };
        accept(plan, &input, derivation)
    }

    fn refused(&self, plan: PhysicalPlan) -> (&'static str, String) {
        match self.accept(plan) {
            Err(ValidationError::Violated { check, detail }) => (check, detail),
            other => panic!("the broken plan was not refused by a check: {other:?}"),
        }
    }
}

fn node_ids(plan: &PhysicalPlan, want: impl Fn(&PhysicalNode) -> bool) -> Vec<usize> {
    plan.live()
        .filter(|(_, node)| want(node))
        .map(|(id, _)| id)
        .collect()
}

const FILTERED: &str = r#"query q($min: I64) {
    match { $d: Doc { open: true } $d.year >= $min }
    return { $d.slug, $d.year as year }
    order { $d.year desc }
    limit 2
}"#;

const RANKED: &str = r#"query q($q: String) {
    match { $d: Doc $d.year > 2000 }
    return { $d.slug, bm25($d.title, $q) as score }
    order { bm25($d.title, $q), $d.year }
    limit 3
}"#;

fn filtered() -> Fixture {
    Fixture::new(FILTERED, &[("min", Literal::Integer(2001))])
}

fn ranked() -> Fixture {
    Fixture::new(RANKED, &[("q", Literal::String("graph".into()))])
}

#[test]
fn stored_writer_specimens() {
    use omnigraph_formats::engine;

    let fixture = filtered();
    let accepted = fixture.accept(fixture.plan()).unwrap().bind(ValueTable {
        params: Arc::new(fixture.params.clone()),
        ..ValueTable::default()
    });
    let input = format!("Schema {SCHEMA} with table versions 1, min = 2001 and {FILTERED}");
    let check = |id: &str, version: u32, bytes: &[u8], expected: &str| {
        let original = specimen::specimen(
            id,
            version,
            "body.json",
            bytes,
            specimen::Description {
                input: &input,
                expected,
                varying: "none",
            },
        );
        assert_eq!(bytes, original, "{id} writer changed");
        original
    };
    let bound = check(
        engine::bound::FORMAT.id,
        crate::bound::BOUND_PLAN_VERSION,
        &serde_json::to_vec(accepted.bound()).unwrap(),
        "The decoded physical plan and its bound minimum year equal the accepted plan",
    );
    assert_eq!(
        &serde_json::from_slice::<BoundPlan>(&bound).unwrap(),
        accepted.bound()
    );

    // Rules and semantics are carried by the replay envelope. Capture the
    // whole carrier for each version so replay exercises the production gates.
    let envelope = ReplayEnvelope::new(
        FILTERED,
        "q",
        accepted.bound().clone(),
        accepted.evidence(),
        catalog_digest(&fixture.catalog),
    );
    let encoded = envelope.to_bytes();
    for (id, version) in [
        (engine::replay::FORMAT.id, envelope.replay_version),
        (engine::rules::FORMAT.id, envelope.rules_version),
        (engine::semantics::FORMAT.id, envelope.semantics_version),
    ] {
        let original = check(
            id,
            version,
            &encoded,
            "Replay accepts the same filtered plan and values in the exact subset",
        );
        let decoded = decode_replay(&original, ValidationLimits::DEFAULT).unwrap();
        assert_eq!(decoded, envelope);
        let replayed = accept_replay(decoded, &fixture.input()).unwrap();
        assert_eq!(replayed.evidence().scope(), ValidationScope::ExactSubset);
        assert_eq!(replayed.bound(), accepted.bound());
    }
}

#[test]
fn the_planned_plans_are_accepted() {
    for fixture in [filtered(), ranked()] {
        let accepted = fixture
            .accept(fixture.plan())
            .expect("a planned plan is accepted");
        assert_eq!(accepted.scope(), ValidationScope::ExactSubset);
        assert!(accepted.evidence().derivation().is_some());
    }
    let outside = Fixture::new(
        r#"query q() {
    match { $d: Doc $d.title contains "graph" }
    return { $d.slug }
}"#,
        &[],
    );
    let accepted = outside
        .accept(outside.plan())
        .expect("a planned plan is accepted");
    assert_eq!(accepted.scope(), ValidationScope::InvariantsOnly);
    assert!(accepted.evidence().derivation().is_none());
}

/// The rules each fixture's derivation applies, in order.
fn rules(derivation: &Derivation) -> Vec<&'static str> {
    derivation
        .steps
        .iter()
        .map(|step| match step.rule {
            Rule::AbsorbScanFilter { .. } => "absorb",
            Rule::PruneScanColumns { .. } => "prune",
            Rule::Lower => "lower",
            Rule::RankBm25Scan { .. } => "rank",
            Rule::HydrateReturnColumns { .. } => "hydrate",
            Rule::NarrowKey { .. } => "narrow",
        })
        .collect()
}

#[test]
fn the_derivations_record_every_rule() {
    assert_eq!(
        rules(&filtered().derivation().unwrap()),
        [
            "absorb", "absorb", "prune", "lower", "lower", "lower", "lower"
        ]
    );
    assert_eq!(
        rules(&ranked().derivation().unwrap()),
        [
            "absorb", "prune", "lower", "rank", "lower", "lower", "lower"
        ]
    );
}

#[test]
fn a_member_without_its_derivation_is_refused() {
    let fixture = filtered();
    let (check, detail) = match fixture.accept_with(fixture.plan(), None) {
        Err(ValidationError::Violated { check, detail }) => (check, detail),
        other => panic!("{other:?}"),
    };
    assert_eq!(check, "exact subset", "{detail}");
}

#[test]
fn a_dropped_step_fails_the_reconstruction() {
    let fixture = filtered();
    let mut derivation = fixture.derivation().unwrap();
    derivation.steps.remove(0);
    let error = fixture
        .accept_with(fixture.plan(), Some(derivation))
        .unwrap_err();
    assert!(
        matches!(
            &error,
            ValidationError::Violated {
                check: "exact subset",
                ..
            }
        ),
        "{error:?}"
    );
}

#[test]
fn a_scan_pruned_below_its_readers_is_refused() {
    let fixture = filtered();
    let plan = fixture.plan();
    let mut derivation = fixture.derivation().unwrap();
    for step in &mut derivation.steps {
        if let Rule::PruneScanColumns { columns } = &mut step.rule {
            columns.retain(|column| column != "year");
        }
    }
    match fixture.accept_with(plan, Some(derivation)) {
        Err(ValidationError::Violated { check, detail }) => {
            assert_eq!(check, "exact subset");
            assert!(detail.contains("drops `year`"), "{detail}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_bm25_rank_before_scoring_needs_full_coverage() {
    let mut fixture = ranked();
    fixture.source = std::mem::take(&mut fixture.source).with_full_text_coverage(
        "node:Doc",
        "title",
        crate::source::FullTextCoverage::Full,
    );
    let traced = fixture.traced();
    let accepted = fixture
        .accept_with(traced.optimized.physical.clone(), traced.derivation())
        .expect("full coverage admits filtering before scoring");
    assert_eq!(accepted.scope(), ValidationScope::ExactSubset);
    let derivation = traced.derivation();
    let mut plan = traced.optimized.physical;
    let mut assumptions = plan.assumptions().clone();
    assumptions.full_text.insert(
        crate::physical::Assumptions::full_text_key("node:Doc", "title"),
        crate::source::FullTextCoverage::Partial,
    );
    plan.set_assumptions(assumptions);
    match fixture.accept_with(plan, derivation) {
        Err(ValidationError::Violated { check, detail }) => {
            assert_eq!(check, "prerequisite", "{detail}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_dropped_conjunct_fails_predicate_retention() {
    let fixture = filtered();
    let mut plan = fixture.plan();
    for id in node_ids(&plan, |node| matches!(node, PhysicalNode::Scan { .. })) {
        if let Some(PhysicalNode::Scan { spec, .. }) = plan.node_mut(id) {
            spec.filter = None;
        }
    }
    for id in node_ids(&plan, |node| matches!(node, PhysicalNode::Filter { .. })) {
        if let Some(PhysicalNode::Filter { filters, .. }) = plan.node_mut(id) {
            filters.clear();
        }
    }
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "predicate retention", "{detail}");
}

fn relabel_blocks(plan: &mut PhysicalPlan, strategy: crate::AntiJoinStrategy) {
    for id in node_ids(plan, |node| matches!(node, PhysicalNode::AntiJoin { .. })) {
        if let Some(PhysicalNode::AntiJoin {
            strategy: declared, ..
        }) = plan.node_mut(id)
        {
            *declared = strategy;
        }
    }
}

#[test]
fn a_strategy_its_inner_tree_lacks_fails_block_strategy() {
    use crate::AntiJoinStrategy::{Correlated, KeySet};
    use crate::source::PlanSource;
    use omnigraph_compiler::types::Direction;
    let mut fixture = Fixture::new(
        "query q($s: String) { match { $d: Doc not { $d cites $e $e: Doc { slug: $s } } } return { $d.slug } }",
        &[("s", Literal::String("x".to_string()))],
    );
    let strategies = |plan: &PhysicalPlan| -> Vec<crate::AntiJoinStrategy> {
        plan.live()
            .filter_map(|(_, node)| match node {
                PhysicalNode::AntiJoin { strategy, .. } => Some(*strategy),
                _ => None,
            })
            .collect()
    };
    // No row counts: the block is correlated, its inner tree over the outer rows.
    let correlated = fixture.plan();
    assert_eq!(strategies(&correlated), [Correlated]);
    fixture
        .accept(correlated.clone())
        .expect("the correlated plan is accepted");
    let mut relabelled = correlated;
    relabel_blocks(&mut relabelled, KeySet);
    let (check, detail) = fixture.refused(relabelled);
    assert_eq!(check, "block strategy", "{detail}");

    // With row counts and edge statistics the bound `$e` makes the key set cheaper.
    let mut doc = fixture.source.node_type("Doc").unwrap();
    doc.row_count = Some(100);
    let statistics = crate::ExpandStatistics {
        edge_count: 1_000,
        src_node_count: 100,
        dst_node_count: 100,
        max_frontier_cap: 1024,
        max_hops_cap: 6,
    };
    fixture.source = fixture
        .source
        .clone()
        .with_node_type("Doc", doc)
        .with_expand_statistics("Cites", Direction::Out, statistics)
        .with_expand_statistics("Cites", Direction::In, statistics);
    let key_set = fixture.plan();
    assert_eq!(strategies(&key_set), [KeySet]);
    fixture
        .accept(key_set.clone())
        .expect("the key-set plan is accepted");
    let mut relabelled = key_set;
    relabel_blocks(&mut relabelled, Correlated);
    let (check, detail) = fixture.refused(relabelled);
    assert_eq!(check, "block strategy", "{detail}");
}

fn value_type(
    scalar: omnigraph_compiler::types::ScalarType,
) -> omnigraph_compiler::types::ExprType {
    omnigraph_compiler::types::ExprType::Value {
        scalar,
        list: false,
        nullable: false,
    }
}

/// `conjunct` appended to the filter of every scan of `plan`.
fn place_on_scans(plan: &mut PhysicalPlan, conjunct: &IRExpr) {
    for id in node_ids(plan, |node| matches!(node, PhysicalNode::Scan { .. })) {
        if let Some(PhysicalNode::Scan { spec, .. }) = plan.node_mut(id) {
            let added = crate::optimizer::gq_conjunct(conjunct);
            spec.filter = Some(match spec.filter.take() {
                Some(filter) => filter.and(added),
                None => added,
            });
        }
    }
}

#[test]
fn an_unwritten_conjunct_fails_predicate_origin() {
    let fixture = filtered();
    let mut plan = fixture.plan();
    place_on_scans(
        &mut plan,
        &IRExpr::Literal(
            Literal::Bool(false),
            value_type(omnigraph_compiler::types::ScalarType::Bool),
        ),
    );
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "predicate origin", "{detail}");
}

const KEYED: &str = r#"query q($s: String) {
    match { $d: Doc { slug: $s } }
    return { $d.title }
}"#;

/// The identity equality a key narrowing adds, with `id`.
fn identity(catalog: &Catalog, id: &str) -> IRExpr {
    let ty = value_type(omnigraph_compiler::types::ScalarType::String);
    IRExpr::comparison(
        IRExpr::PropAccess {
            variable: "d".to_string(),
            property: catalog.system_columns.id.to_string(),
            ty: ty.clone(),
        },
        omnigraph_compiler::query::ast::CompOp::Eq,
        IRExpr::Literal(Literal::String(id.to_string()), ty),
    )
}

/// A key narrowing (`scan_access::narrow_key`) is a recorded rule of the
/// exact fragment and a predicate the invariants re-derive: the planned
/// narrowing is accepted, a forged id or a narrowing with no written key
/// equality is refused.
#[test]
fn a_key_narrowing_is_accepted_only_with_the_derived_id() {
    let fixture = Fixture::new(KEYED, &[("s", Literal::String("a".into()))]);
    let id = fixture.catalog.system_columns.id.to_string();
    let source = fixture
        .source
        .clone()
        .with_canonical_key_ids(fixture.params.clone())
        .with_index_facts(
            "node:Doc",
            vec![crate::source::IndexFact {
                name: "id_idx".into(),
                column: id,
                kind: crate::source::IndexKind::Btree { usable: true },
                coverage: Some(crate::source::FragmentCoverage {
                    covered: 1,
                    total: 1,
                }),
            }],
        );
    let accepted = futures::executor::block_on(crate::gate::accept_query(
        &fixture.input(),
        &source,
        &BOUNDS,
    ))
    .expect("the narrowed plan is accepted");
    assert_eq!(accepted.scope(), ValidationScope::ExactSubset);
    let derivation = accepted.evidence().derivation().cloned().unwrap();
    assert!(rules(&derivation).contains(&"narrow"), "{derivation:?}");
    let narrowed = identity(&fixture.catalog, "id:a");
    let placed = node_ids(accepted.plan(), |node| {
        matches!(node, PhysicalNode::Scan { .. })
    })
    .into_iter()
    .any(|id| match accepted.plan().node(id) {
        Some(PhysicalNode::Scan { spec, .. }) => spec
            .filter
            .as_ref()
            .is_some_and(|filter| filter.gq_filters().contains(&narrowed)),
        _ => false,
    });
    assert!(placed, "the plan tests the narrowed identity");

    let mut forged = accepted.plan().clone();
    for id in node_ids(&forged, |node| matches!(node, PhysicalNode::Scan { .. })) {
        if let Some(PhysicalNode::Scan { spec, .. }) = forged.node_mut(id) {
            let conjuncts: Vec<IRExpr> = spec
                .filter
                .as_ref()
                .map(|filter| filter.gq_filters())
                .unwrap_or_default();
            let mut rebuilt: Option<crate::logical::Predicate> = None;
            for conjunct in conjuncts {
                let conjunct = if conjunct == narrowed {
                    identity(&fixture.catalog, "id:b")
                } else {
                    conjunct
                };
                let added = crate::optimizer::gq_conjunct(&conjunct);
                rebuilt = Some(match rebuilt {
                    Some(filter) => filter.and(added),
                    None => added,
                });
            }
            spec.filter = rebuilt;
        }
    }
    match fixture.accept_with(forged, Some(derivation)) {
        Err(ValidationError::Violated { check, detail }) => {
            assert_eq!(check, "predicate origin", "{detail}");
        }
        other => panic!("a forged id was not refused: {other:?}"),
    }

    let keyless = Fixture::new("query q() { match { $d: Doc } return { $d.title } }", &[]);
    let mut plan = keyless.plan();
    place_on_scans(&mut plan, &identity(&keyless.catalog, "id:a"));
    let (check, detail) = keyless.refused(plan);
    assert_eq!(check, "predicate origin", "{detail}");
}

#[test]
fn edited_hop_bounds_fail_traversal_identity() {
    let fixture = Fixture::new(
        "query q() { match { $d: Doc $d cites{1,2} $e } return { $d.slug, $e.slug } }",
        &[],
    );
    let plan = fixture.plan();
    fixture
        .accept(plan.clone())
        .expect("the planned traversal is accepted");
    let mut plan = plan;
    for id in node_ids(&plan, |node| matches!(node, PhysicalNode::Expand { .. })) {
        if let Some(PhysicalNode::Expand { max_hops, .. }) = plan.node_mut(id) {
            *max_hops = Some(1);
        }
    }
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "traversal identity", "{detail}");
}

#[test]
fn swapped_endpoints_over_the_written_selection_fail_traversal_identity() {
    let fixture = Fixture::new(
        "query q() { match { $d: Doc $d cites $e } return { $d.slug, $e.slug } }",
        &[],
    );
    let plan = fixture.plan();
    fixture
        .accept(plan.clone())
        .expect("the planned traversal is accepted");
    let mut plan = plan;
    for id in node_ids(&plan, |node| matches!(node, PhysicalNode::Expand { .. })) {
        if let Some(PhysicalNode::Expand { src, dst, .. }) = plan.node_mut(id) {
            std::mem::swap(src, dst);
        }
    }
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "traversal identity", "{detail}");
}

/// The first key of the final sort, removed.
fn drop_first_sort_key(plan: &mut PhysicalPlan) {
    for id in node_ids(plan, |node| matches!(node, PhysicalNode::Sort { .. })) {
        if let Some(PhysicalNode::Sort { order_by, .. }) = plan.node_mut(id) {
            order_by.remove(0);
        }
    }
}

/// A fused search sorts by `_rrf` descending then its written keys; a
/// search-led aggregate by its written keys then every group key.
#[test]
fn fused_and_grouped_searches_sort_as_the_query_requires() {
    let q = [("q", Literal::String("graph".into()))];
    let fused = Fixture::new(
        "query q($q: String) { match { $d: Doc } return { $d.slug } order { rrf(bm25($d.title, $q), bm25($d.title, $q)), $d.slug desc } limit 2 }",
        &q,
    );
    let grouped = Fixture::new(
        "query q($q: String) { match { $d: Doc } return { $d.open, count($d) as n } order { bm25($d.title, $q), n desc } }",
        &q,
    );
    for fixture in [fused, grouped] {
        let plan = fixture.plan();
        fixture
            .accept(plan.clone())
            .expect("the planned order is accepted");
        let mut plan = plan;
        drop_first_sort_key(&mut plan);
        let (check, detail) = fixture.refused(plan);
        assert_eq!(check, "order", "{detail}");
    }
}

/// A member whose bare return columns are hydrated by row address keeps its
/// exact subset through the recorded rule; a hydration that places a column
/// elsewhere is refused.
#[test]
fn a_hydrated_member_keeps_its_exact_subset() {
    let fixture = Fixture::new(
        "query q() { match { $d: Doc } return { $d.slug, $d.title } order { $d.year } limit 2 }",
        &[],
    );
    let plan = fixture.plan();
    assert!(
        matches!(
            plan.node(plan.root()),
            Some(PhysicalNode::HydrateColumns { .. })
        ),
        "the fixture hydrates its title"
    );
    let accepted = fixture
        .accept(plan.clone())
        .expect("a hydrated plan is accepted");
    assert_eq!(accepted.scope(), ValidationScope::ExactSubset);
    assert!(rules(accepted.evidence().derivation().unwrap()).contains(&"hydrate"));
    let mut plan = plan;
    let root = plan.root();
    if let Some(PhysicalNode::HydrateColumns { bindings, .. }) = plan.node_mut(root) {
        bindings[0].columns[0].position = 0;
    }
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "hydration", "{detail}");
}

#[test]
fn a_scan_of_another_binding_fails_binding_identity() {
    let fixture = filtered();
    let mut plan = fixture.plan();
    for id in node_ids(&plan, |node| matches!(node, PhysicalNode::Scan { .. })) {
        if let Some(PhysicalNode::Scan { spec, .. }) = plan.node_mut(id) {
            spec.binding = Some("e".to_string());
        }
    }
    let (check, _) = fixture.refused(plan);
    assert_eq!(check, "binding identity");
}

/// A count of a traversal's end, which reads its identity alone.
const END_COUNT: &str =
    "query q() { match { $d: Doc { slug: \"a\" } $e cites $d } return { count($e) as n } }";

/// A read of a property of a traversal's end.
const END_TITLES: &str = "query q() { match { $d: Doc $d cites $e } return { $d.slug, $e.title } }";

/// A traversal's end the query reads only for its identity has no scan: the
/// `Expand` that ends on it binds it, and one ending on another type does not.
#[test]
fn an_end_read_for_its_identity_is_bound_by_its_traversal() {
    let fixture = Fixture::new(
        "query q() { match { $d: Doc $d cites $e } return { $d.slug, count($e) as n } }",
        &[],
    );
    let plan = fixture.plan();
    assert!(
        node_ids(&plan, |node| {
            matches!(node, PhysicalNode::Scan { spec, .. } if spec.binding.as_deref() == Some("e"))
        })
        .is_empty(),
        "the end has no scan"
    );
    fixture
        .accept(plan.clone())
        .expect("the traversal binds its end");
    let mut plan = plan;
    for id in node_ids(&plan, |node| matches!(node, PhysicalNode::Expand { .. })) {
        if let Some(PhysicalNode::Expand { dst_type, .. }) = plan.node_mut(id) {
            *dst_type = "Other".to_string();
        }
    }
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "binding identity", "{detail}");
}

/// A plan edited to drop the scan of an end the query reads a property of is
/// refused: the traversal binds an end only for its identity.
#[test]
fn a_dropped_scan_of_a_read_end_is_refused() {
    let fixture = Fixture::new(END_TITLES, &[]);
    let mut plan = fixture.plan();
    let scans = node_ids(&plan, |node| {
        matches!(node, PhysicalNode::Scan { source: ScanInput::Dependent { .. }, spec, .. }
            if spec.binding.as_deref() == Some("e"))
    });
    let [scan] = scans[..] else {
        panic!("the fixture reads `$e` by one dependent scan: {scans:?}");
    };
    let Some(PhysicalNode::Scan {
        source: ScanInput::Dependent { input },
        ..
    }) = plan.node(scan)
    else {
        unreachable!()
    };
    let expand = *input;
    let saved = envelope_of(&fixture, END_TITLES);
    plan.splice_out(scan, expand);
    let (check, detail) = fixture.refused(plan.clone());
    assert_eq!(check, "binding identity", "{detail}");

    // The same edit arriving at the replay door under the current versions:
    // the envelope decodes, and acceptance calls its plan invalid evidence.
    // Only an envelope of another version asks for the query again.
    let mut edited = saved;
    edited.plan.plan = plan;
    let decoded = decode_replay(&edited.to_bytes(), ValidationLimits::DEFAULT).unwrap();
    let refusal = accept_replay(decoded, &fixture.input()).unwrap_err();
    assert!(
        matches!(&refusal, ReplayRefusal::InvalidEvidence { reason } if reason.contains("binding identity")),
        "{refusal:?}"
    );
}

/// The envelope of `query`'s accepted plan on `fixture`, as a run saves it.
fn envelope_of(fixture: &Fixture, query: &str) -> ReplayEnvelope {
    let accepted = fixture.accept(fixture.plan()).unwrap().bind(ValueTable {
        params: Arc::new(fixture.params.clone()),
        ..ValueTable::default()
    });
    ReplayEnvelope::new(
        query,
        "q",
        accepted.bound().clone(),
        accepted.evidence(),
        catalog_digest(&fixture.catalog),
    )
}

/// Rules version 5 drops the scan of a traversal end read only for its
/// identity and lets the traversal bind it; version 2 kept the scan and took
/// only a scan as a node's read. The fixture is the envelope a version 2
/// writer (`aa017ec28194c63413a16ead006d9394a52d08d1`) saved for `END_COUNT`
/// on this schema, unedited. Its plan holds the scan, and of its versions
/// only the rules version differs from the current ones: it asks for the
/// query again by that version, before its plan is read, instead of being
/// taken under this version's checks. The plan this version saves for the
/// same query has no such scan and reloads.
#[test]
fn an_envelope_saved_under_the_earlier_rules_asks_for_the_query_again() {
    let earlier: &[u8] = include_bytes!("fixtures/rules_v2_traversal_end.replay.json");
    let saved: serde_json::Value = serde_json::from_slice(earlier).unwrap();
    assert_eq!(saved["query"]["source"], END_COUNT);
    assert_eq!(saved["rules_version"], 2);
    assert_eq!(saved["replay_version"], REPLAY_VERSION);
    assert_eq!(saved["semantics_version"], SEMANTICS_VERSION);
    assert_eq!(
        saved["plan"]["bound_plan_version"],
        crate::bound::BOUND_PLAN_VERSION
    );
    let saved_scans_of_the_end = saved["plan"]["body"]["plan"]["slots"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|slot| slot["node"] == "Scan" && slot["spec"]["binding"] == "e")
        .count();
    assert_eq!(saved_scans_of_the_end, 1, "the earlier plan scans the end");
    assert_eq!(
        decode_replay(earlier, ValidationLimits::DEFAULT).unwrap_err(),
        ReplayRefusal::ReplanRequired {
            reason: "rules_version plan.rules version 2 is unsupported for replay. \
                     This operation reads 5. Please resubmit the query"
                .to_string()
        }
    );

    let fixture = Fixture::new(END_COUNT, &[]);
    assert!(
        node_ids(&fixture.plan(), |node| {
            matches!(node, PhysicalNode::Scan { spec, .. } if spec.binding.as_deref() == Some("e"))
        })
        .is_empty(),
        "the current plan has no scan of the end"
    );
    let current = envelope_of(&fixture, END_COUNT);
    assert_eq!(current.rules_version, 5);
    let decoded = decode_replay(&current.to_bytes(), ValidationLimits::DEFAULT).unwrap();
    assert_eq!(decoded, current);
    let replayed = accept_replay(decoded, &fixture.input()).unwrap();
    assert_eq!(replayed.bound(), &current.plan);
}

#[test]
fn another_query_argument_fails_search_identity() {
    let fixture = ranked();
    let mut plan = fixture.plan();
    for id in node_ids(&plan, |node| node.ranked().is_some()) {
        if let Some(PhysicalNode::Scan {
            ranked: Some(ranked),
            ..
        }) = plan.node_mut(id)
        {
            ranked.query =
                IRExpr::Literal(Literal::String("other".into()), ranked.query.ty().clone());
        }
    }
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "search identity", "{detail}");
}

#[test]
fn a_capped_bm25_scan_fails_the_row_cut() {
    let fixture = ranked();
    let mut plan = fixture.plan();
    for id in node_ids(&plan, |node| node.ranked().is_some()) {
        if let Some(PhysicalNode::Scan {
            ranked: Some(ranked),
            ..
        }) = plan.node_mut(id)
        {
            ranked.fetch = Some(3);
        }
    }
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "row cut", "{detail}");
}

#[test]
fn another_limit_fails_the_row_cut() {
    let fixture = filtered();
    let mut plan = fixture.plan();
    let root = plan.root();
    if let Some(PhysicalNode::Limit { rows, .. }) = plan.node_mut(root) {
        *rows = 3;
    }
    let (check, _) = fixture.refused(plan);
    assert_eq!(check, "row cut");
}

/// Every count cut a plan declares must be one the query requires, where it
/// requires it. Refused: a `Limit` over the root of a query without `limit`,
/// a second `Limit` below a written one, and a capped `Sort` below the final
/// sort, with and without a written `limit`; the final sort's own top-k under
/// a written `limit` stays accepted.
#[test]
fn an_unwritten_row_cut_fails_the_row_cut() {
    let cut_over = |plan: &mut PhysicalPlan, node: PhysicalNode, input: usize| {
        let properties = plan.properties(input).cloned();
        let cut = plan.add(node);
        if let Some(properties) = properties {
            plan.set_properties(cut, properties);
        }
        cut
    };
    let limit_over = |plan: &mut PhysicalPlan, input: usize| {
        cut_over(plan, PhysicalNode::Limit { input, rows: 0 }, input)
    };
    // A capped sort spliced below the plan's final sort, ordered as it is.
    let capped_below_final = |plan: &mut PhysicalPlan| {
        let final_sort = node_ids(plan, |node| matches!(node, PhysicalNode::Sort { .. }))[0];
        let Some(PhysicalNode::Sort {
            input,
            order_by,
            tiebreak,
            ..
        }) = plan.node(final_sort).cloned()
        else {
            unreachable!("the id names a sort");
        };
        let capped = cut_over(
            plan,
            PhysicalNode::Sort {
                input,
                order_by,
                fetch: Some(0),
                tiebreak,
            },
            input,
        );
        if let Some(PhysicalNode::Sort { input, .. }) = plan.node_mut(final_sort) {
            *input = capped;
        }
    };

    let unlimited = Fixture::new(
        "query q() { match { $d: Doc $d.title contains \"graph\" } return { $d.slug } }",
        &[],
    );
    let mut plan = unlimited.plan();
    let root = plan.root();
    let cut = limit_over(&mut plan, root);
    plan.set_root(cut);
    let (check, detail) = unlimited.refused(plan);
    assert_eq!(check, "row cut", "{detail}");

    let limited = filtered();
    let mut plan = limited.plan();
    let Some(PhysicalNode::Limit { input, .. }) = plan.node(plan.root()).cloned() else {
        panic!("the limited plan's root is its cut");
    };
    let below = limit_over(&mut plan, input);
    if let Some(PhysicalNode::Limit { input, .. }) = plan.node_mut(plan.root()) {
        *input = below;
    }
    let (check, detail) = limited.refused(plan);
    assert_eq!(check, "row cut", "{detail}");

    let ordered = Fixture::new(
        "query q() { match { $d: Doc } return { $d.slug } order { $d.year } }",
        &[],
    );
    for fixture in [&ordered, &limited] {
        fixture
            .accept(fixture.plan())
            .expect("the planned final sort is the cut the query requires");
        let mut plan = fixture.plan();
        capped_below_final(&mut plan);
        let (check, detail) = fixture.refused(plan);
        assert_eq!(check, "row cut", "{detail}");
    }
}

/// An order key constant for every row (a parameter, `now()`) orders
/// nothing; when `return` projects it under an alias the planner binds the key
/// to that alias, and the order check treats the alias as the constant it
/// projects.
#[test]
fn a_constant_key_bound_to_a_return_alias_is_accepted() {
    for (query, params) in [
        (
            "query q($x: I64) { match { $d: Doc } return { $d.slug, $x as x } order { $x } }",
            vec![("x", Literal::Integer(7))],
        ),
        (
            "query q() { match { $d: Doc } return { $d.slug, now() as t } order { now() } }",
            vec![],
        ),
    ] {
        let fixture = Fixture::new(query, &params);
        fixture
            .accept(fixture.plan())
            .unwrap_or_else(|error| panic!("{query}: {error:?}"));
    }
}

#[test]
fn a_dropped_or_reversed_key_fails_the_order() {
    let fixture = ranked();
    for edit in [
        |order_by: &mut Vec<omnigraph_compiler::ir::IROrdering>| {
            order_by.pop();
        },
        |order_by: &mut Vec<omnigraph_compiler::ir::IROrdering>| {
            let last = order_by.last_mut().unwrap();
            last.descending = !last.descending;
        },
        |order_by: &mut Vec<omnigraph_compiler::ir::IROrdering>| {
            order_by.remove(0);
        },
    ] {
        let mut plan = fixture.plan();
        for id in node_ids(&plan, |node| matches!(node, PhysicalNode::Sort { .. })) {
            if let Some(PhysicalNode::Sort { order_by, .. }) = plan.node_mut(id) {
                edit(order_by);
            }
        }
        let (check, detail) = fixture.refused(plan);
        assert_eq!(check, "order", "{detail}");
    }
}

#[test]
fn a_missing_identity_key_fails_the_order() {
    let fixture = filtered();
    let mut plan = fixture.plan();
    for id in node_ids(&plan, |node| matches!(node, PhysicalNode::Sort { .. })) {
        if let Some(PhysicalNode::Sort { tiebreak, .. }) = plan.node_mut(id) {
            assert_eq!(*tiebreak, vec![ColumnRef::property("d", IDENTITY_MEMBER)]);
            tiebreak.clear();
        }
    }
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "order", "{detail}");
}

#[test]
fn another_alias_or_item_fails_the_projection() {
    let fixture = filtered();
    let mut plan = fixture.plan();
    for id in node_ids(&plan, |node| {
        matches!(node, PhysicalNode::Projection { .. })
    }) {
        if let Some(PhysicalNode::Projection { return_exprs, .. }) = plan.node_mut(id) {
            return_exprs[1].alias = Some("age".to_string());
        }
    }
    let (check, _) = fixture.refused(plan);
    assert_eq!(check, "projection");
}

#[test]
fn changed_aggregate_comparison_returns_are_refused() {
    let fixture = Fixture::new(
        "query q() { match { $d: Doc { open: true } } return { $d.title as n, count($d.year) > 1 as many } }",
        &[],
    );
    for mutation in ["alias", "constant", "distinct", "group", "unused"] {
        let mut plan = fixture.plan();
        for id in node_ids(&plan, |node| {
            matches!(
                node,
                PhysicalNode::Projection { .. } | PhysicalNode::Aggregate { .. }
            )
        }) {
            match plan.node_mut(id).unwrap() {
                PhysicalNode::Projection { return_exprs, .. } => match mutation {
                    "alias" => return_exprs[1].alias = Some("changed".into()),
                    "constant" => {
                        let IRExpr::Binary { right, .. } = &mut return_exprs[1].expr else {
                            panic!("comparison")
                        };
                        let IRExpr::Literal(value, _) = right.as_mut() else {
                            panic!("literal")
                        };
                        *value = Literal::Integer(2);
                    }
                    _ => {}
                },
                PhysicalNode::Aggregate {
                    return_exprs,
                    aggregates,
                    ..
                } => match mutation {
                    "distinct" => {
                        let IRExpr::Aggregate { distinct, .. } = &mut return_exprs[1].expr else {
                            panic!("aggregate")
                        };
                        *distinct = true;
                    }
                    "group" => {
                        let IRExpr::PropAccess { property, .. } = &mut return_exprs[0].expr else {
                            panic!("group property")
                        };
                        *property = "slug".into();
                    }
                    "unused" => {
                        let mut item = return_exprs[1].clone();
                        item.column = "extra".into();
                        item.alias = Some("extra".into());
                        return_exprs.push(item);
                        aggregates.push(aggregates[1]);
                    }
                    _ => {}
                },
                _ => unreachable!(),
            }
            if let Some(PhysicalNode::Aggregate {
                return_exprs,
                node_objects,
                ..
            }) = plan.node(id)
            {
                let mut properties = plan.properties(id).unwrap().clone();
                properties.schema =
                    crate::output::return_schema(return_exprs, node_objects).unwrap();
                plan.set_properties(id, properties);
            }
        }
        let (check, detail) = fixture.refused(plan);
        assert_eq!(check, "projection", "{mutation}: {detail}");
    }
}

#[test]
fn a_second_projection_cannot_introduce_grouping() {
    let fixture = Fixture::new(
        "query q() { match { $d: Doc $d.title contains \"graph\" } return { $d.year } }",
        &[],
    );
    let mut plan = fixture.plan();
    let id = node_ids(&plan, |node| {
        matches!(node, PhysicalNode::Projection { .. })
    })[0];
    let PhysicalNode::Projection {
        input,
        return_exprs,
        node_objects,
    } = plan.node(id).unwrap().clone()
    else {
        panic!("projection")
    };
    let aggregate = plan.add(PhysicalNode::Aggregate {
        input,
        aggregates: vec![None; return_exprs.len()],
        return_exprs: return_exprs.clone(),
        node_objects: node_objects.clone(),
    });
    plan.set_properties(aggregate, plan.properties(id).unwrap().clone());
    *plan.node_mut(id).unwrap() = PhysicalNode::Projection {
        input: aggregate,
        return_exprs: return_exprs
            .into_iter()
            .map(|mut item| {
                item.expr = IRExpr::AliasRef(item.column.clone(), item.ty.clone());
                item
            })
            .collect(),
        node_objects,
    };
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "projection", "{detail}");
}

#[test]
fn a_score_read_from_another_column_fails_the_projection() {
    let fixture = ranked();
    let mut plan = fixture.plan();
    for id in node_ids(&plan, |node| {
        matches!(node, PhysicalNode::Projection { .. })
    }) {
        if let Some(PhysicalNode::Projection { return_exprs, .. }) = plan.node_mut(id) {
            return_exprs[1].expr = IRExpr::PropAccess {
                variable: "d".to_string(),
                property: "_distance".to_string(),
                ty: return_exprs[1].expr.ty().clone(),
            };
        }
    }
    let (check, _) = fixture.refused(plan);
    assert_eq!(check, "projection");
}

#[test]
fn an_exhausted_budget_is_a_resource_outcome() {
    let fixture = ranked();
    let input = AcceptInput {
        checked: &fixture.checked,
        catalog: &fixture.catalog,
        ir: &fixture.ir,
        params: &fixture.params,
        keys: &Keys,
        limits: ValidationLimits {
            work: 3,
            ..ValidationLimits::DEFAULT
        },
    };
    assert_eq!(
        accept(fixture.plan(), &input, fixture.derivation()).unwrap_err(),
        ValidationError::Exhausted {
            limit: "work",
            value: 3
        }
    );
}

const NEAREST: &str = r#"query q($v: Vector(2)) {
    match { $d: Doc $d cites $e }
    return { $d.slug }
    order { nearest($d.embedding, $v) }
    limit 3
}"#;

fn nearest() -> Fixture {
    Fixture::new(
        NEAREST,
        &[(
            "v",
            Literal::List(vec![Literal::Float(0.0), Literal::Float(1.0)]),
        )],
    )
}

fn ranked_access(plan: &mut PhysicalPlan) -> &mut crate::physical::RankedAccess {
    let id = node_ids(plan, |node| node.ranked().is_some())[0];
    match plan.node_mut(id) {
        Some(PhysicalNode::Scan {
            ranked: Some(ranked),
            ..
        }) => ranked,
        _ => unreachable!("the id names a ranked scan"),
    }
}

#[test]
fn a_nearest_plan_declares_its_policy_and_prepass() {
    let fixture = nearest();
    let mut plan = fixture.plan();
    let access = ranked_access(&mut plan).clone();
    assert_eq!(access.policy, Some(crate::physical::NearestPolicy::DEFAULT));
    let prefilter = access
        .prefilter
        .expect("the edge from `$d` declares a pre-pass");
    assert_eq!(
        prefilter.on_empty,
        crate::physical::EmptyEligible::ProvenEmpty
    );
    assert!(prefilter.coverage_admits);
    assert_eq!(prefilter.hops.len(), 1);
    fixture
        .accept(plan)
        .expect("the declared policy is accepted");
}

#[test]
fn a_stalling_or_unguarded_ladder_fails_the_declared_policy() {
    let fixture = nearest();
    let breaks: [fn(&mut crate::physical::RankedAccess); 4] = [
        |access| access.policy.as_mut().unwrap().probe_factor = 1,
        |access| access.policy.as_mut().unwrap().flat_rescan_on_unreached = false,
        |access| access.policy.as_mut().unwrap().uncapped_on_missing_counters = false,
        |access| access.policy = None,
    ];
    for edit in breaks {
        let mut plan = fixture.plan();
        edit(ranked_access(&mut plan));
        let (check, detail) = fixture.refused(plan);
        assert_eq!(check, "declared policy", "{detail}");
    }
}

#[test]
fn a_prepass_off_the_required_hops_fails_the_declared_policy() {
    let fixture = nearest();
    let breaks: [fn(&mut crate::physical::Prefilter); 3] = [
        |prefilter| prefilter.hops[0].edge_type = "Other".to_string(),
        |prefilter| prefilter.on_empty = crate::physical::EmptyEligible::Postfilter,
        |prefilter| prefilter.feeds.push(usize::MAX),
    ];
    for edit in breaks {
        let mut plan = fixture.plan();
        edit(ranked_access(&mut plan).prefilter.as_mut().unwrap());
        let (check, detail) = fixture.refused(plan);
        assert_eq!(check, "declared policy", "{detail}");
    }
}

#[test]
fn a_bm25_scan_with_a_nearest_policy_fails_the_declared_policy() {
    let fixture = ranked();
    let mut plan = fixture.plan();
    ranked_access(&mut plan).policy = Some(crate::physical::NearestPolicy::DEFAULT);
    let (check, detail) = fixture.refused(plan);
    assert_eq!(check, "declared policy", "{detail}");
}

/// The scope one query is accepted under.
fn scope_of(query: &str, params: &[(&str, Literal)]) -> ValidationScope {
    let fixture = Fixture::new(query, params);
    fixture
        .accept(fixture.plan())
        .unwrap_or_else(|error| panic!("`{query}` is not accepted: {error:?}"))
        .scope()
}

/// Every admitted form of the exact fragment is a member, and every
/// excluded family is not: membership reads the checked declaration only.
#[test]
fn membership_admits_the_fragment_and_nothing_else() {
    let members = [
        "query q() { match { $d: Doc } return { $d.slug } }",
        "query q() { match { $d: Doc { open: true } } return { $d.slug } }",
        "query q($y: I64) { match { $d: Doc $d.year >= $y } return { $d.slug } }",
        "query q() { match { $d: Doc $d.year != 3 and not ($d.title < \"m\" or $d.open) } return { $d.slug } }",
        "query q() { match { $d: Doc $d.rank is null or $d.rank > 2 } return { $d.slug, $d.rank } }",
        "query q() { match { $d: Doc $d.open } return { $d.title as t } order { $d.year desc, $d.title } limit 4 }",
        "query q($t: String) { match { $d: Doc $d.title = $t } return { $d.slug } limit 0 }",
        "query q($q: String) { match { $d: Doc } return { bm25($d.title, $q) as s, $d.slug } order { bm25($d.title, $q), $d.slug desc } limit 2 }",
    ];
    for query in members {
        let params = [
            ("y", Literal::Integer(1)),
            ("t", Literal::String("x".into())),
            ("q", Literal::String("graph".into())),
        ];
        let used: Vec<(&str, Literal)> = params
            .iter()
            .filter(|(name, _)| query.contains(&format!("${name}:")))
            .cloned()
            .collect();
        assert_eq!(
            scope_of(query, &used),
            ValidationScope::ExactSubset,
            "{query}"
        );
    }
    let outside = [
        "query q() { match { $d: Doc $d.title contains \"g\" } return { $d.slug } }",
        "query q() { match { $d: Doc $d.score > 1.5 } return { $d.slug } }",
        "query q() { match { $d: Doc $d.born > date(\"2020-01-01\") } return { $d.slug } }",
        "query q() { match { $d: Doc { tags: \"a\" } } return { $d.slug } }",
        "query q() { match { $d: Doc $d cites $e } return { $d.slug } }",
        "query q() { match { $d: Doc $e: Doc } return { $d.slug } }",
        "query q() { match { $d: Doc not { $d cites $e } } return { $d.slug } }",
        "query q() { match { $d: Doc } return { count($d) as n } }",
        "query q() { match { $d: Doc } return { $d } }",
        "query q() { match { $d: Doc } return { $d.@id } }",
        "query q() { match { $d: Doc } return { $d.slug } order { $d.score } }",
        "query q() { match { $d: Doc search($d.title, \"g\") } return { $d.slug } }",
        "query q($v: Vector(2)) { match { $d: Doc } return { $d.slug } order { nearest($d.embedding, $v) } limit 2 }",
        "query q($q: String) { match { $d: Doc } return { $d.slug } order { rrf(bm25($d.title, $q), bm25($d.title, $q)) } limit 2 }",
    ];
    for query in outside {
        let params = [
            (
                "v",
                Literal::List(vec![Literal::Float(0.0), Literal::Float(1.0)]),
            ),
            ("q", Literal::String("graph".into())),
        ];
        let used: Vec<(&str, Literal)> = params
            .iter()
            .filter(|(name, _)| query.contains(&format!("${name}:")))
            .cloned()
            .collect();
        assert_eq!(
            scope_of(query, &used),
            ValidationScope::InvariantsOnly,
            "{query}"
        );
    }
}

/// The plain and the explained acceptance share one path: the same plan and
/// scope, and the same outcome when a validation limit runs out.
#[test]
fn both_acceptance_entries_agree_even_when_a_limit_runs_out() {
    for limits in [
        ValidationLimits::DEFAULT,
        ValidationLimits {
            work: 5,
            ..ValidationLimits::DEFAULT
        },
        ValidationLimits {
            steps: 2,
            ..ValidationLimits::DEFAULT
        },
    ] {
        let fixture = ranked();
        let input = AcceptInput {
            checked: &fixture.checked,
            catalog: &fixture.catalog,
            ir: &fixture.ir,
            params: &fixture.params,
            keys: &Keys,
            limits,
        };
        let plain = futures::executor::block_on(crate::gate::accept_query(
            &input,
            &fixture.source,
            &BOUNDS,
        ));
        let explained = futures::executor::block_on(crate::gate::accept_query_explained(
            &input,
            &fixture.source,
            &BOUNDS,
        ));
        match (plain, explained) {
            (Ok(plain), Ok((explained, explain))) => {
                assert_eq!(plain.plan(), explained.plan());
                assert_eq!(plain.scope(), explained.scope());
                assert_eq!(explain.validation, Some(explained.summary()));
            }
            (Err(plain), Err(explained)) => {
                assert_eq!(plain, explained);
                assert!(
                    matches!(plain, crate::gate::Unrouted::ValidationExhausted { .. }),
                    "{plain:?}"
                );
            }
            (plain, explained) => panic!("the entries disagree: {plain:?} / {explained:?}"),
        }
    }
}

/// Evidence size and checking work as a member query grows: serialized
/// derivation bytes, rule applications, retained nodes and visits, and the
/// checking time. A decision instrument, not a gate.
#[test]
#[ignore = "instrument: prints derivation bytes, steps, nodes, visits and time per conjunct count"]
fn derivation_cost_grows_with_the_query() {
    for conjuncts in [1usize, 4, 16, 64, 256] {
        let filter: Vec<String> = (0..conjuncts)
            .map(|index| format!("$d.year != {index}"))
            .collect();
        let query = format!(
            "query q() {{ match {{ $d: Doc {} }} return {{ $d.slug }} order {{ $d.year }} limit 10 }}",
            filter.join(" ")
        );
        let fixture = Fixture::new(&query, &[]);
        let traced = fixture.traced();
        let derivation = traced.derivation().unwrap();
        let bytes = serde_json::to_vec(&derivation).unwrap().len();
        let input = AcceptInput {
            checked: &fixture.checked,
            catalog: &fixture.catalog,
            ir: &fixture.ir,
            params: &fixture.params,
            keys: &Keys,
            limits: ValidationLimits::DEFAULT,
        };
        let mut budget = Budget::new(ValidationLimits::DEFAULT);
        let started = std::time::Instant::now();
        let (scope, _) = check(
            &traced.optimized.physical,
            &input,
            Some(derivation),
            &mut budget,
        )
        .unwrap();
        let elapsed = started.elapsed();
        let (nodes, steps, work) = budget.used();
        println!(
            "conjuncts={conjuncts} scope={} bytes={bytes} steps={steps} nodes={nodes} work={work} elapsed={elapsed:?}",
            scope.as_str()
        );
    }
}

/// The checker keeps only each role's current node: absorbing 64 conjuncts
/// one at a time replaces the filter and the scan 64 times, and every
/// replaced node is released, so the arena ends holding no more than the
/// chain's six roles rather than a copy of the predicate per step.
#[test]
fn the_derivation_arena_keeps_only_current_nodes() {
    let filter: Vec<String> = (0..64)
        .map(|index| format!("$d.title != \"{index}\""))
        .collect();
    let query = format!(
        "query q() {{ match {{ $d: Doc {} }} return {{ $d.slug }} order {{ $d.year }} limit 10 }}",
        filter.join(" ")
    );
    let fixture = Fixture::new(&query, &[]);
    let derivation = fixture.derivation().expect("an exact-subset member");
    assert!(
        derivation.steps.len() >= 64,
        "every conjunct is absorbed by its own step: {}",
        derivation.steps.len()
    );
    fixture.accept(fixture.plan()).unwrap();
    let retained = super::subset::RETAINED_NODES.with(std::cell::Cell::get);
    assert!(retained <= 6, "the arena retained {retained} nodes");
}

/// A rule may name only a node the derivation has reached and not yet
/// replaced: a forward reference and a superseded node are both refused.
#[test]
fn a_reference_to_an_unreached_or_superseded_node_is_refused() {
    let fixture = filtered();
    let plan = fixture.plan();
    let derivation = fixture.derivation().unwrap();
    let mut forward = derivation.clone();
    forward.steps[0].at = vec![usize::MAX, 0];
    let mut superseded = derivation.clone();
    let first = superseded.steps[0].at.clone();
    superseded.steps[1].at = first;
    for broken in [forward, superseded] {
        match fixture.accept_with(plan.clone(), Some(broken)) {
            Err(ValidationError::Violated { check, detail }) => {
                assert_eq!(check, "exact subset");
                assert!(detail.contains("is not"), "{detail}");
            }
            other => panic!("{other:?}"),
        }
    }
}

/// A return item the lowering folds to a constant (`@type` of a binding
/// with one edge type) cannot tell two rows apart, so ordering by the other
/// returns completes the comparator without identities.
#[test]
fn a_constant_return_needs_no_tiebreak() {
    let fixture = Fixture::new(
        r#"query q() {
    match { $p: Doc $d: Doc $p $e:cites $d }
    return { $p.slug as source, $d.slug as target, $e.@type as edge_type }
    order { $p.slug, $d.slug, $e.@type }
}"#,
        &[],
    );
    assert!(
        fixture
            .ir
            .return_exprs
            .iter()
            .any(|projection| matches!(projection.expr, IRExpr::Literal(_, _))),
        "the lowering folds the single edge type"
    );
    fixture
        .accept(fixture.plan())
        .expect("a constant return is covered by the other keys");
}

/// An `order` clause whose every key folds to a constant still orders its
/// rows, by the identity tie-break alone (or groups, by nothing more), so the
/// plan's sort is required rather than refused.
#[test]
fn a_constant_order_still_sorts() {
    for query in [
        r#"query q() {
    match { $p: Doc $d: Doc $p $e:cites $d }
    return { $d.slug as target }
    order { $e.@type }
}"#,
        r#"query q() {
    match { $p: Doc $d: Doc $p $e:cites $d }
    return { $p.slug as source, count($d) as n }
    order { $e.@type }
}"#,
    ] {
        let fixture = Fixture::new(query, &[]);
        assert!(
            fixture
                .ir
                .order_by
                .iter()
                .all(|key| matches!(key.expr, IRExpr::Literal(_, _))),
            "the lowering folds the single edge type: {query}"
        );
        fixture
            .accept(fixture.plan())
            .unwrap_or_else(|error| panic!("{query}: {error:?}"));
    }
}

/// `return distinct` groups rows like an aggregate: the planner binds its
/// order keys to return items, completes the order with every unwritten
/// group key instead of an identity tie-break, and the query is outside the
/// exact fragment.
#[test]
fn a_distinct_return_sorts_its_groups() {
    for query in [
        r#"query q() {
    match { $d: Doc }
    return distinct { $d.year, $d.title }
    order { $d.year }
    limit 2
}"#,
        r#"query q() {
    match { $d: Doc }
    return distinct { $d.title, 1 as one }
    order { $d.title desc, 1 }
}"#,
    ] {
        let fixture = Fixture::new(query, &[]);
        assert!(fixture.ir.distinct, "{query}");
        let accepted = fixture
            .accept(fixture.plan())
            .unwrap_or_else(|error| panic!("{query}: {error:?}"));
        assert_eq!(accepted.scope(), ValidationScope::InvariantsOnly, "{query}");
    }
}

/// A full-text call reads its property's index segment, which carries the
/// analyzer: planning refuses an absent one with the typed conflict (for a
/// search filter and for a bm25 order alike), and acceptance refuses a plan
/// that records no coverage, or an absent one, for a call it makes.
#[test]
fn a_full_text_call_needs_a_recorded_index_segment() {
    use crate::source::FullTextCoverage;
    let search = r#"query q($q: String) {
    match { $d: Doc search($d.title, $q) }
    return { $d.slug }
}"#;
    let inherited = r#"query q($q: String) {
    match { $d: Doc not { $d cites $x search($d.title, $q) } }
    return { $d.slug }
}"#;
    let nested = r#"query q($q: String) {
    match {
        $p: Doc
        not {
            $p cites $d
            not { $d cites $x search($d.title, $q) }
        }
    }
    return { $p.slug }
}"#;
    for query in [search, RANKED, inherited, nested] {
        let mut fixture = Fixture::new(query, &[("q", Literal::String("graph".into()))]);
        fixture.source = std::mem::take(&mut fixture.source).with_full_text_coverage(
            "node:Doc",
            "title",
            FullTextCoverage::Absent,
        );
        match crate::gate::plan_traced(&fixture.ir, &fixture.source, &BOUNDS, false).err() {
            Some(crate::gate::Unrouted::FullTextIndexRequired { index }) => {
                assert_eq!(index, "Doc.title", "{query}")
            }
            other => panic!("{query}: an absent index plans: {other:?}"),
        }
    }

    let fixture = Fixture::new(search, &[("q", Literal::String("graph".into()))]);
    let plan = fixture.plan();
    let key = crate::physical::Assumptions::full_text_key("node:Doc", "title");
    assert_eq!(
        plan.assumptions().full_text.get(&key),
        Some(&FullTextCoverage::Partial),
        "planning records the coverage a search filter reads"
    );
    fixture
        .accept(plan.clone())
        .expect("a recorded segment is accepted");
    for recorded in [None, Some(FullTextCoverage::Absent)] {
        let mut edited = plan.clone();
        let mut assumptions = edited.assumptions().clone();
        match recorded {
            None => assumptions.full_text.remove(&key),
            Some(coverage) => assumptions.full_text.insert(key.clone(), coverage),
        };
        edited.set_assumptions(assumptions);
        let (check, detail) = fixture.refused(edited);
        assert_eq!(check, "prerequisite", "{recorded:?}: {detail}");
        assert!(detail.contains("Doc.title"), "{detail}");
    }

    // Sibling blocks have independent local bindings. Each `$d.title`
    // needs its own type's coverage, even when the other sibling has it.
    let schema = format!(
        "{SCHEMA}\nnode Note {{ slug: String @key title: String @index }}\nedge Annotates: Doc -> Note"
    );
    let query = r#"query q($q: String) {
    match {
        $p: Doc
        not { $d: Doc $p cites $d search($d.title, $q) }
        not { $d: Note $p annotates $d search($d.title, $q) }
    }
    return { $p.slug }
}"#;
    let mut fixture =
        Fixture::with_schema(&schema, query, &[("q", Literal::String("graph".into()))]);
    fixture.source = std::mem::take(&mut fixture.source).with_edge_version("Annotates", 1);
    let plan = fixture.plan();
    fixture
        .accept(plan.clone())
        .expect("both sibling blocks' recorded segments are accepted");
    for type_name in ["Doc", "Note"] {
        let type_key = format!("node:{type_name}");
        let key = crate::physical::Assumptions::full_text_key(&type_key, "title");
        let index = format!("{type_name}.title");
        for recorded in [None, Some(FullTextCoverage::Absent)] {
            let mut edited = plan.clone();
            let mut assumptions = edited.assumptions().clone();
            match recorded {
                None => assumptions.full_text.remove(&key),
                Some(coverage) => assumptions.full_text.insert(key.clone(), coverage),
            };
            edited.set_assumptions(assumptions);
            let (check, detail) = fixture.refused(edited);
            assert_eq!(check, "prerequisite", "{index}: {recorded:?}: {detail}");
            assert!(detail.contains(&index), "{detail}");
        }
        fixture.source = std::mem::take(&mut fixture.source).with_full_text_coverage(
            &type_key,
            "title",
            FullTextCoverage::Absent,
        );
        match crate::gate::plan_traced(&fixture.ir, &fixture.source, &BOUNDS, false).err() {
            Some(crate::gate::Unrouted::FullTextIndexRequired { index: refused }) => {
                assert_eq!(refused, index)
            }
            other => panic!("{index}: an absent sibling's index plans: {other:?}"),
        }
        fixture.source = std::mem::take(&mut fixture.source).with_full_text_coverage(
            &type_key,
            "title",
            FullTextCoverage::Partial,
        );
    }
}
