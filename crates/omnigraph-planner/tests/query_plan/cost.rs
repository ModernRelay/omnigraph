use omnigraph_planner::{
    CoverageProvenance, FragmentCoverage, IndexCoverage, IndexFact, IndexKind, RuntimeFilterKind,
    RuntimeFilterSpec,
};

use super::*;

fn btree(column: &str, covered: u64) -> IndexFact {
    IndexFact {
        name: format!("{column}_idx"),
        column: column.into(),
        kind: IndexKind::Btree { usable: true },
        coverage: Some(FragmentCoverage { covered, total: 2 }),
    }
}

fn expand_inputs(plan: &PhysicalPlan) -> &omnigraph_planner::ExpandCostInputs {
    plan.live()
        .find_map(|(_, node)| match node {
            PhysicalNode::Expand { policy, .. } => policy.cost(),
            _ => None,
        })
        .unwrap()
}

#[test]
fn coverage_requires_every_endpoint_and_every_candidate_to_be_complete() {
    let ty = node_type("T", Some(1));
    let columns = ty.columns;
    for direction in [Direction::Out, Direction::In, Direction::Both] {
        let src = btree(columns.src, 2);
        let dst = btree(columns.dst, 2);
        let mut duplicate = src.clone();
        duplicate.name = "other_src".into();
        duplicate.coverage.as_mut().unwrap().covered = 1;
        let mut unknown = src.clone();
        unknown.coverage = None;
        let mut unusable = src.clone();
        unusable.kind = IndexKind::Btree { usable: false };
        for (facts, expected) in [
            (vec![], false),
            (vec![src.clone()], direction == Direction::Out),
            (vec![dst.clone()], direction == Direction::In),
            (vec![src.clone(), dst.clone()], true),
            (
                vec![btree(columns.src, 1), dst.clone()],
                direction == Direction::In,
            ),
            (vec![unknown, dst.clone()], direction == Direction::In),
            (vec![unusable, dst.clone()], direction == Direction::In),
            (vec![src, duplicate, dst], direction == Direction::In),
        ] {
            let mut hop = expand("a", "b");
            let PatternStep::Expand { edges, .. } = &mut hop else {
                unreachable!()
            };
            *edges = EdgeSelection::Named(EdgeMember {
                edge_type: "knows".into(),
                direction,
            });
            let op = ir(vec![scan("a"), hop], vec![prop("b", "slug")], vec![]);
            let source = MemorySource::default()
                .with_node_type("T", ty.clone())
                .with_expand_statistics("knows", direction, knows_statistics(1))
                .with_index_facts("edge:knows", facts.clone());
            let (plan, _) = physical(&op, &source);
            let inputs = expand_inputs(&plan);
            assert_eq!(
                inputs.coverage == IndexCoverage::Indexed,
                expected,
                "{columns:?} {direction:?} {facts:?}"
            );
            assert_eq!(
                inputs.coverage_provenance,
                CoverageProvenance::PinnedIndexFacts
            );
        }
    }
}

/// GQT cannot omit fields from an accepted saved-plan envelope.
#[test]
fn bound_expand_coverage_requires_pinned_provenance() {
    let op = ir(
        vec![scan("a"), expand("a", "b")],
        vec![prop("b", "slug")],
        vec![],
    );
    let source = source_with_rows(Some(1)).with_expand_statistics(
        "knows",
        Direction::Out,
        knows_statistics(1),
    );
    let (plan, _) = physical(&op, &source);
    let bound = omnigraph_planner::BoundPlan {
        plan,
        values: Default::default(),
    };
    let encoded = serde_json::to_value(&bound).unwrap();
    fn edit(value: &mut serde_json::Value, coverage: IndexCoverage, provenance: Option<&str>) {
        match value {
            serde_json::Value::Object(object) => {
                if object.contains_key("coverage_provenance") {
                    object.insert("coverage".into(), serde_json::json!(coverage));
                    match provenance {
                        Some(p) => {
                            object.insert("coverage_provenance".into(), serde_json::json!(p));
                        }
                        None => {
                            object.remove("coverage_provenance");
                        }
                    }
                }
                for child in object.values_mut() {
                    edit(child, coverage, provenance);
                }
            }
            serde_json::Value::Array(values) => {
                for child in values {
                    edit(child, coverage, provenance);
                }
            }
            _ => {}
        }
    }
    for coverage in [IndexCoverage::Indexed, IndexCoverage::Degraded] {
        for provenance in [None, Some("legacy_assumed"), Some("future_provenance")] {
            let mut bytes = encoded.clone();
            edit(&mut bytes, coverage, provenance);
            assert!(serde_json::from_value::<omnigraph_planner::BoundPlan>(bytes).is_err());
        }
        let mut bytes = encoded.clone();
        edit(&mut bytes, coverage, Some("pinned_index_facts"));
        let decoded: omnigraph_planner::BoundPlan = serde_json::from_value(bytes.clone()).unwrap();
        assert_eq!(expand_inputs(&decoded.plan).coverage, coverage);
        assert_eq!(serde_json::to_value(&decoded).unwrap(), bytes);
    }
}

#[test]
fn expand_mode_records_the_frontier_and_applies_its_hard_cap() {
    let op = ir(
        vec![scan("a"), expand("a", "b")],
        vec![prop("b", "slug")],
        vec![],
    );
    let small = source_with_rows(Some(10)).with_expand_statistics(
        "knows",
        Direction::Out,
        knows_statistics(10),
    );
    let (plan, fired) = physical(&op, &small);
    assert_eq!(
        expand_modes(&plan),
        vec![(ExpandMode::IndexedScan, Some(10))]
    );
    assert!(fired.contains(&"expand_mode"), "{fired:?}");
    let mut expands = Vec::new();
    expand_json(&plan.to_json(), &mut expands);
    assert_eq!(expands[0]["mode"], "indexed_scan");
    assert_eq!(expands[0]["frontier_estimate"], 10);

    let large = source_with_rows(Some(5_000)).with_expand_statistics(
        "knows",
        Direction::Out,
        knows_statistics(5000),
    );
    let (plan, fired) = physical(&op, &large);
    assert_eq!(expand_modes(&plan), vec![(ExpandMode::Csr, Some(5_000))]);
    assert!(fired.contains(&"expand_mode"), "{fired:?}");
    let mut expands = Vec::new();
    expand_json(&plan.to_json(), &mut expands);
    assert_eq!(expands[0]["mode"], "csr");
    assert_eq!(expands[0]["frontier_estimate"], 5_000);
}

#[test]
fn a_forced_traversal_overrides_the_cost_model() {
    let op = ir(
        vec![scan("a"), expand("a", "b")],
        vec![prop("b", "slug")],
        vec![],
    );
    let source = source_with_rows(Some(10))
        .with_expand_statistics("knows", Direction::Out, knows_statistics(10))
        .with_traversal(Traversal::Csr);
    let (plan, fired) = physical(&op, &source);
    assert_eq!(expand_modes(&plan), vec![(ExpandMode::Csr, Some(10))]);
    assert!(!fired.contains(&"expand_mode"), "{fired:?}");
    assert!(
        plan.live().any(|(_, node)| matches!(
            node,
            PhysicalNode::Expand {
                policy: ExpandPolicy::Pinned,
                ..
            }
        )),
        "a pinned mode declares no alternative"
    );
    let source = source_with_rows(Some(5_000))
        .with_expand_statistics("knows", Direction::Out, knows_statistics(5000))
        .with_traversal(Traversal::Indexed);
    let (plan, _) = physical(&op, &source);
    assert_eq!(
        expand_modes(&plan),
        vec![(ExpandMode::IndexedScan, Some(5_000))]
    );
}

/// The pass of every decision record of `op` planned over `source`.
fn recorded_passes(op: &Operation, source: &MemorySource) -> Vec<&'static str> {
    use omnigraph_planner::CostDecision;

    let mut plan = resolve(op, source).expect("resolve");
    omnigraph_planner::optimizer::optimize(&mut plan, source, &bounds())
        .expect("optimize")
        .decisions
        .iter()
        .map(|decision| match decision {
            CostDecision::AccessPath { .. } => "access_path",
            CostDecision::ExpandMode { .. } => "expand_mode",
            CostDecision::AntiJoinStrategy { .. } => "anti_join_strategy",
            CostDecision::LateMaterialization { .. } => "late_materialization",
        })
        .collect()
}

/// The `pin.` entries of the settings `op`'s plan over `source` assumes.
fn listed_pins(op: &Operation, source: &MemorySource) -> Vec<(String, String)> {
    let Operation::Query(query) = op else {
        panic!("`ir` builds a query");
    };
    futures::executor::block_on(omnigraph_planner::plan_query(query, source, &bounds()))
        .unwrap()
        .assumptions()
        .settings
        .clone()
        .into_iter()
        .filter(|(key, _)| key.starts_with("pin."))
        .collect()
}

/// A pinned decision replaces its rule: no record is pushed, the plan lists the pin,
/// and `expand_mode` and `access_path` do not fire. A pin that names no decision site
/// of the plan, or no choice of its pass, is listed nowhere.
#[test]
fn a_pinned_decision_replaces_its_rule_and_the_plan_lists_it() {
    let op = ir(
        vec![scan("a"), expand("a", "b")],
        vec![prop("b", "slug")],
        vec![],
    );
    let source = || {
        pooled(source_with_rows(Some(20_000))).with_expand_statistics(
            "knows",
            Direction::Out,
            knows_statistics(20_000),
        )
    };
    let (unpinned, fired) = physical(&op, &source());
    let mode = expand_modes(&unpinned)[0].0;
    let path = access_paths(&unpinned).0[0];
    assert!(
        fired.contains(&"expand_mode") && fired.contains(&"access_path"),
        "{fired:?}"
    );
    let recorded = recorded_passes(&op, &source());
    assert!(
        recorded.contains(&"expand_mode") && recorded.contains(&"access_path"),
        "{recorded:?}"
    );
    assert!(listed_pins(&op, &source()).is_empty());

    let other_mode = match mode {
        ExpandMode::Csr => ExpandMode::IndexedScan,
        ExpandMode::IndexedScan => ExpandMode::Csr,
    };
    let other_path = match path {
        AccessPath::HashJoin => AccessPath::IdLookup,
        AccessPath::IdLookup => AccessPath::HashJoin,
    };
    let pinned = source()
        .with_pin(
            omnigraph_planner::PassId::ExpandMode,
            &["a", "b"],
            other_mode.word(),
        )
        .with_pin(
            omnigraph_planner::PassId::AccessPath,
            &["b"],
            other_path.word(),
        )
        .with_pin(
            omnigraph_planner::PassId::AccessPath,
            &["nobody"],
            "hash_join",
        )
        .with_pin(omnigraph_planner::PassId::AccessPath, &["a"], "sideways");
    let (plan, fired) = physical(&op, &pinned);
    assert_eq!(expand_modes(&plan)[0].0, other_mode);
    assert_eq!(access_paths(&plan).0, vec![other_path]);
    assert!(
        !fired.contains(&"expand_mode") && !fired.contains(&"access_path"),
        "{fired:?}"
    );
    let recorded = recorded_passes(&op, &pinned);
    assert!(
        !recorded.contains(&"expand_mode") && !recorded.contains(&"access_path"),
        "{recorded:?}"
    );
    assert_eq!(
        listed_pins(&op, &pinned),
        vec![
            (
                "pin.access_path.b".to_string(),
                other_path.word().to_string()
            ),
            (
                "pin.expand_mode.a.b".to_string(),
                other_mode.word().to_string()
            ),
        ]
    );
}

/// A pinned `late_materialization` pushes no record and is listed in the plan;
/// the pass lists itself as fired when its rewrite ran, so under `late` alone.
/// No GQT claim reads the assumptions.
#[test]
fn a_pinned_late_materialization_fires_only_when_its_rewrite_runs() {
    use omnigraph_planner::{Materialization, PassId};

    let op = ir(vec![scan("c")], vec![prop("c", "body")], vec![]);
    let hydrated = Some(vec![("c".to_string(), vec![(0, "body".to_string())])]);
    for (rows, choice) in [(40, Materialization::Late), (1_000, Materialization::Early)] {
        let late = choice == Materialization::Late;
        let source = || source_with_rows(Some(rows));
        let (unpinned, _) = physical(&op, &source());
        assert_eq!(root_hydration(&unpinned).is_some(), !late, "{choice:?}");
        assert_eq!(
            recorded_passes(&op, &source()),
            ["late_materialization"],
            "{choice:?}"
        );

        let pinned = source().with_pin(PassId::LateMaterialization, &["c"], choice.word());
        let (plan, fired) = physical(&op, &pinned);
        assert_eq!(
            root_hydration(&plan),
            hydrated.clone().filter(|_| late),
            "{choice:?}"
        );
        assert_eq!(
            fired.contains(&"late_materialization"),
            late,
            "{choice:?}: {fired:?}"
        );
        let recorded = recorded_passes(&op, &pinned);
        assert!(
            !recorded.contains(&"late_materialization"),
            "{choice:?}: {recorded:?}"
        );
        assert_eq!(
            listed_pins(&op, &pinned),
            vec![(
                "pin.late_materialization.c".to_string(),
                choice.word().to_string()
            )]
        );
    }
}

/// A block with a key-set tree takes the pinned strategy against its rule's, with
/// no record and without firing the pass; the plan lists the pin under the outer
/// variable. No GQT claim reads the assumptions.
#[test]
fn a_pinned_anti_join_strategy_replaces_its_rule_both_ways() {
    use omnigraph_planner::{AntiJoinStrategy, PassId};

    for (in_fanout, outer_filters, ruled, choice) in [
        (
            10,
            vec![],
            AntiJoinStrategy::KeySet,
            AntiJoinStrategy::Correlated,
        ),
        (
            100,
            vec![equals("a", "slug", "a1")],
            AntiJoinStrategy::Correlated,
            AntiJoinStrategy::KeySet,
        ),
    ] {
        let op = negated_two_hops(outer_filters, vec![equals("k", "slug", "k1")], vec![]);
        let (unpinned, fired) = physical(&op, &anti_join_source(in_fanout));
        assert_eq!(anti_join_of(&unpinned).0, ruled);
        assert!(fired.contains(&"anti_join_strategy"), "{fired:?}");
        let recorded = recorded_passes(&op, &anti_join_source(in_fanout));
        assert!(recorded.contains(&"anti_join_strategy"), "{recorded:?}");

        let pinned =
            anti_join_source(in_fanout).with_pin(PassId::AntiJoinStrategy, &["a"], choice.word());
        let (plan, fired) = physical(&op, &pinned);
        assert_eq!(anti_join_of(&plan).0, choice);
        assert!(!fired.contains(&"anti_join_strategy"), "{fired:?}");
        let recorded = recorded_passes(&op, &pinned);
        assert!(!recorded.contains(&"anti_join_strategy"), "{recorded:?}");
        assert_eq!(
            listed_pins(&op, &pinned),
            vec![(
                "pin.anti_join_strategy.a".to_string(),
                choice.word().to_string()
            )]
        );
    }
}

#[test]
fn a_second_expand_after_a_csr_expand_reuses_the_warm_csr() {
    let op = ir(
        vec![scan("a"), expand("a", "b"), expand("b", "c")],
        vec![prop("c", "slug")],
        vec![],
    );
    let source = source_with_rows(Some(5_000)).with_expand_statistics(
        "knows",
        Direction::Out,
        knows_statistics(5000),
    );
    let (plan, _) = physical(&op, &source);
    let modes = expand_modes(&plan);
    assert_eq!(modes[0], (ExpandMode::Csr, Some(5_000)));
    assert_eq!(modes[1].0, ExpandMode::Csr);
    let csr_cached = plan
        .post_order()
        .into_iter()
        .filter_map(|id| match plan.node(id) {
            Some(PhysicalNode::Expand { policy, .. }) => policy.cost().map(|cost| cost.csr_cached),
            _ => None,
        });
    assert_eq!(csr_cached.collect::<Vec<bool>>(), vec![false, true]);

    let selective = source_with_rows(Some(1)).with_expand_statistics(
        "knows",
        Direction::Out,
        ExpandStatistics {
            edge_count: 1,
            src_node_count: 1,
            dst_node_count: 1,
            max_frontier_cap: 1024,
            max_hops_cap: 6,
        },
    );
    let (plan, _) = physical(&op, &selective);
    assert_eq!(
        expand_modes(&plan),
        vec![
            (ExpandMode::IndexedScan, Some(1)),
            (ExpandMode::IndexedScan, Some(1))
        ],
        "the dependent scan of `b` is bounded by T's one row"
    );
}

/// `rows <= frontier * 8` joins: 20,000 rows under a 20,000 frontier (the
/// benchmark fixture) and 6 under 6 (3 sources of `S`, 6 edges); 20 rows
/// under a frontier of 1 look ids up. The pass fires when both were known.
#[test]
fn access_path_follows_the_frontier_estimate_and_the_table_row_count() {
    let op = ir(
        vec![scan("a"), expand("a", "b")],
        vec![prop("b", "slug")],
        vec![],
    );
    let statistics = |edge_count, src_node_count, dst_node_count| ExpandStatistics {
        edge_count,
        src_node_count,
        dst_node_count,
        max_frontier_cap: 1 << 20,
        max_hops_cap: 6,
    };
    let fixture = pooled(source_with_rows(Some(20_000))).with_expand_statistics(
        "knows",
        Direction::Out,
        statistics(100_000, 20_000, 20_000),
    );
    let (plan, fired) = physical(&op, &fixture);
    let (paths, json) = access_paths(&plan);
    assert_eq!(paths, vec![AccessPath::HashJoin]);
    assert_eq!(json, "hash_join");
    assert!(fired.contains(&"access_path"), "{fired:?}");

    let from_s = ir(
        vec![scan_of("a", "S"), expand("a", "b")],
        vec![prop("b", "slug")],
        vec![],
    );
    let dense = pooled(source_with_rows(Some(6)))
        .with_node_type("S", node_type("S", Some(3)))
        .with_expand_statistics("knows", Direction::Out, statistics(6, 3, 6));
    let (plan, fired) = physical(&from_s, &dense);
    let (paths, json) = access_paths(&plan);
    assert_eq!(paths, vec![AccessPath::HashJoin]);
    assert_eq!(json, "hash_join");
    assert!(fired.contains(&"access_path"), "{fired:?}");

    let sparse = pooled(source_with_rows(Some(20)))
        .with_node_type("S", node_type("S", Some(1)))
        .with_expand_statistics("knows", Direction::Out, statistics(1, 1, 20));
    assert!(
        omnigraph_planner::optimizer::column_statistics_needed(&from_s, &sparse)
            .unwrap()
            .is_empty()
    );
    let (plan, fired) = physical(&from_s, &sparse);
    let (paths, json) = access_paths(&plan);
    assert_eq!(paths, vec![AccessPath::IdLookup]);
    assert_eq!(json, "id_lookup");
    assert!(fired.contains(&"access_path"), "{fired:?}");
    let json = plan.to_json();
    let root = &under_cut(&json)["inputs"][0]["inputs"][0]["inputs"][0];
    assert_eq!(root["node"], "Scan");
    assert!(root.get("access").is_none());
}

/// The benchmark fixture's row ratio joins, so the build side decides: 40 MiB
/// of data files under the 150 MiB pool (budget 37.5 MiB), unknown data-file
/// bytes, and a source with no pool each look ids up; the pass still fires.
#[test]
fn access_path_looks_ids_up_when_the_build_side_does_not_fit_the_pool() {
    let op = ir(
        vec![scan("a"), expand("a", "b")],
        vec![prop("b", "slug")],
        vec![],
    );
    let fixture = || {
        source_with_rows(Some(20_000)).with_expand_statistics(
            "knows",
            Direction::Out,
            ExpandStatistics {
                edge_count: 100_000,
                src_node_count: 20_000,
                dst_node_count: 20_000,
                max_frontier_cap: 1 << 20,
                max_hops_cap: 6,
            },
        )
    };
    let too_wide = fixture()
        .with_query_memory_pool_bytes(POOL_BYTES)
        .with_table_data_bytes("node:T", 40 * 1024 * 1024);
    let unknown_bytes = fixture().with_query_memory_pool_bytes(POOL_BYTES);
    let no_pool = fixture().with_table_data_bytes("node:T", 4 * 1024 * 1024);
    for source in [too_wide, unknown_bytes, no_pool] {
        let optimized = {
            let mut plan = resolve(&op, &source).expect("resolve traversal");
            let fired = rewrite(&mut plan, &source).expect("rewrite traversal");
            omnigraph_planner::physical_plan(&mut plan, &source, &bounds(), fired)
                .expect("lower traversal")
        };
        let (paths, json) = access_paths(&optimized.physical);
        assert_eq!(paths, vec![AccessPath::IdLookup]);
        assert_eq!(json, "id_lookup");
        assert!(optimized.fired.contains(&"access_path"));
        assert!(
            optimized
                .statistics
                .iter()
                .any(|read| read.statistic == "hash_join_build_bytes(node:T)"),
            "{:?}",
            optimized.statistics
        );
    }
    let embedding_only = omnigraph_planner::optimizer::build_side_bytes(
        10,
        None,
        &schema(),
        Some(&["embedding".to_string()]),
        |_| None,
    );
    assert_eq!(
        embedding_only,
        Some(160),
        "4 x f32 per row, no data-file bytes needed"
    );
    let with_id = omnigraph_planner::optimizer::build_side_bytes(
        10,
        Some(1_160),
        &schema(),
        Some(&["__id".to_string(), "embedding".to_string()]),
        |_| None,
    );
    assert_eq!(
        with_id,
        Some(160 + 1_160 + 44),
        "file bytes are additive; decoded fixed widths cannot be subtracted from compressed data"
    );
    assert_eq!(
        omnigraph_planner::optimizer::build_side_bytes(
            10,
            Some(8),
            &schema(),
            Some(&["__id".to_string()]),
            |_| None,
        ),
        Some(8 + 44),
        "a compressed table smaller than its decoded fixed columns still charges variable storage"
    );
}

/// Unread vectors must not disqualify a narrow destination hash build.
#[test]
fn access_path_sizes_only_projected_columns() {
    let op = ir(
        vec![scan("a"), expand("a", "b")],
        vec![prop("b", "slug")],
        vec![],
    );
    let manifest = source_with_rows(Some(20_000))
        .with_expand_statistics(
            "knows",
            Direction::Out,
            ExpandStatistics {
                edge_count: 100_000,
                src_node_count: 20_000,
                dst_node_count: 20_000,
                max_frontier_cap: 1 << 20,
                max_hops_cap: 6,
            },
        )
        .with_query_memory_pool_bytes(POOL_BYTES)
        .with_table_data_bytes("node:T", 80 * 1024 * 1024);
    assert_eq!(
        omnigraph_planner::optimizer::column_statistics_needed(&op, &manifest).unwrap(),
        BTreeSet::from(["node:T".to_string()])
    );
    let source = manifest
        .with_column_data_bytes("node:T", "embedding", 78 * 1024 * 1024)
        .with_column_data_bytes("node:T", "__id", 512 * 1024)
        .with_column_data_bytes("node:T", "slug", 128 * 1024);
    let (plan, _) = physical(&op, &source);
    assert_eq!(access_paths(&plan).0, vec![AccessPath::HashJoin]);
    assert!(
        omnigraph_planner::optimizer::column_statistics_needed(&op, &source)
            .unwrap()
            .is_empty()
    );

    let wide = source.with_column_data_bytes("node:T", "slug", 40 * 1024 * 1024);
    let (plan, _) = physical(&op, &wide);
    assert_eq!(access_paths(&plan).0, vec![AccessPath::IdLookup]);
}

#[test]
fn hash_build_estimate_requires_all_projected_variable_statistics() {
    let projection = ["__id".to_string(), "slug".to_string()];
    let partial = |name: &str| (name == "__id").then_some(32);
    let estimate = omnigraph_planner::optimizer::build_side_bytes;
    assert_eq!(
        estimate(10, None, &schema(), Some(&projection), partial),
        None
    );
    assert_eq!(
        estimate(10, Some(1000), &schema(), Some(&projection), partial),
        Some(1088)
    );
    assert_eq!(
        omnigraph_planner::optimizer::build_side_bytes(
            10,
            None,
            &schema(),
            Some(&projection),
            |_| Some(32)
        ),
        Some(152)
    );

    let nested = Arc::new(Schema::new(vec![Field::new(
        "object",
        DataType::Struct(
            vec![
                Field::new("number", DataType::Int64, false),
                Field::new("text", DataType::Utf8, true),
            ]
            .into(),
        ),
        true,
    )]));
    assert_eq!(
        omnigraph_planner::optimizer::build_side_bytes(10, None, &nested, None, |_| None),
        None
    );
    assert_eq!(
        omnigraph_planner::optimizer::build_side_bytes(10, None, &nested, None, |_| Some(200)),
        Some(324)
    );
}

/// A whole-`@key` equality reads one row and keeps the id lookup whatever the
/// table's size; any other equality keeps one in a hundred (50 of 5,000): the
/// hop indexed, the 500-row frontier it reaches a hash join under 16.
#[test]
fn a_key_equality_on_the_source_scan_bounds_the_frontier_to_one_row() {
    let filtered = |property: &str| {
        ir(
            vec![
                PatternStep::NodeScan {
                    variable: "a".to_string(),
                    type_name: "T".to_string(),
                },
                PatternStep::Filter {
                    pred: IRExpr::comparison(
                        prop("a", property),
                        CompOp::Eq,
                        IRExpr::Literal(
                            Literal::String("x".into()),
                            value_type(ScalarType::String, false),
                        ),
                    ),
                    fails: false,
                },
                expand("a", "b"),
            ],
            vec![prop("b", "slug")],
            vec![],
        )
    };
    let source = pooled(source_with_rows(Some(5_000))).with_expand_statistics(
        "knows",
        Direction::Out,
        knows_statistics(5_000),
    );
    let (plan, _) = physical(&filtered("slug"), &source);
    assert_eq!(
        expand_modes(&plan),
        vec![(ExpandMode::IndexedScan, Some(1))]
    );
    assert_eq!(access_paths(&plan).0, vec![AccessPath::IdLookup]);
    let root_rows = |plan: &PhysicalPlan| {
        plan.live()
            .find_map(|(id, node)| match node {
                PhysicalNode::Scan {
                    source: omnigraph_planner::ScanInput::Table,
                    ..
                } => plan.properties(id).map(|p| p.rows),
                _ => None,
            })
            .expect("root scan properties")
    };
    assert_eq!(root_rows(&plan), omnigraph_planner::Estimate::Known(1));

    let (plan, _) = physical(&filtered("state"), &source);
    assert_eq!(
        expand_modes(&plan),
        vec![(ExpandMode::IndexedScan, Some(50))]
    );
    assert_eq!(access_paths(&plan).0, vec![AccessPath::HashJoin]);
    assert_eq!(root_rows(&plan), omnigraph_planner::Estimate::Known(50));

    let (plan, _) = physical(&filtered("state"), &source_with_rows(None));
    assert_eq!(root_rows(&plan), omnigraph_planner::Estimate::Unknown);
}

/// Without statistics the frontier is unknown: the per-batch id lookup, no pass.
#[test]
fn no_statistics_keeps_the_id_lookup_and_records_no_access_pass() {
    let op = ir(
        vec![scan("a"), expand("a", "b")],
        vec![prop("b", "slug")],
        vec![],
    );
    let (plan, fired) = physical(&op, &source());
    let (paths, json) = access_paths(&plan);
    assert_eq!(paths, vec![AccessPath::IdLookup]);
    assert_eq!(json, "id_lookup");
    assert!(!fired.contains(&"access_path"), "{fired:?}");
    let (plan, fired) = physical(&op, &source_with_rows(Some(20)));
    let (paths, _) = access_paths(&plan);
    assert_eq!(
        paths,
        vec![AccessPath::IdLookup],
        "a row count without edge statistics leaves the frontier unknown"
    );
    assert!(!fired.contains(&"access_path"), "{fired:?}");
}

/// The source holds `T`'s row count, so the null estimate comes from the
/// missing edge statistics alone.
#[test]
fn no_statistics_records_csr_with_no_estimate() {
    let op = ir(
        vec![scan("a"), expand("a", "b")],
        vec![prop("b", "slug")],
        vec![],
    );
    let (plan, fired) = physical(&op, &source_with_rows(Some(20)));
    assert_eq!(expand_modes(&plan), vec![(ExpandMode::Csr, None)]);
    assert!(!fired.contains(&"expand_mode"), "{fired:?}");
    let mut expands = Vec::new();
    expand_json(&plan.to_json(), &mut expands);
    assert_eq!(expands[0]["mode"], "csr");
    assert_eq!(
        expands[0].get("frontier_estimate"),
        Some(&serde_json::Value::Null)
    );
    assert!(matches!(
        plan.node(plan.post_order()[1]),
        Some(PhysicalNode::Expand {
            policy: ExpandPolicy::Uncosted,
            ..
        })
    ));
    assert_eq!(expands[0]["alternatives"], serde_json::json!([]));
}

/// Synthetic caps isolate the cold cost comparison from hard-cap decisions.
#[test]
fn two_hops_choose_a_cold_csr_below_both_caps() {
    let mut step = expand("a", "b");
    if let PatternStep::Expand { max_hops, .. } = &mut step {
        *max_hops = Some(2);
    }
    let op = ir(vec![scan("a"), step], vec![prop("b", "slug")], vec![]);
    let source = source_with_rows(Some(1_000)).with_expand_statistics(
        "knows",
        Direction::Out,
        knows_statistics(1_000),
    );
    let (plan, _) = physical(&op, &source);
    assert_eq!(expand_modes(&plan), vec![(ExpandMode::Csr, Some(1_000))]);
    let cost = plan
        .live()
        .find_map(|(_, node)| match node {
            PhysicalNode::Expand { policy, .. } => policy.cost(),
            _ => None,
        })
        .expect("cost inputs");
    assert!(!cost.csr_cached);
    assert!(cost.frontier_rows <= cost.max_frontier_cap);
    assert!(cost.effective_max_hops <= cost.max_hops_cap);
}

/// The bindings of the plan's join scans as `(left, right)`, with the join
/// node's name.
fn join_sides(plan: &PhysicalPlan) -> (String, String, &'static str) {
    let binding = |id| match plan.node(id) {
        Some(PhysicalNode::Scan { spec, .. }) => spec.binding.clone().expect("a bound scan"),
        other => panic!("a join side is a scan, not {other:?}"),
    };
    plan.live()
        .find_map(|(_, node)| match node {
            PhysicalNode::CrossJoin { left, right, .. }
            | PhysicalNode::ContainsJoin { left, right, .. } => {
                Some((binding(*left), binding(*right), node.name()))
            }
            _ => None,
        })
        .expect("a join")
}

/// `$m.title contains $w.title`, Matter written first: the searched Matter
/// scan streams on the right only when its known rows are at least Word's, and
/// the sides never swap when `$w.title contains $m.title` searches back too.
#[test]
fn a_contains_join_streams_the_searched_side_only_when_it_has_no_fewer_rows() {
    let contains = |haystack: &str, needle: &str| {
        IRExpr::comparison(
            prop(haystack, "title"),
            CompOp::StringContains,
            prop(needle, "title"),
        )
    };
    let query = |filter: IRExpr| {
        ir(
            vec![
                scan_of("m", "Matter"),
                scan_of("w", "Word"),
                PatternStep::Filter {
                    pred: filter,
                    fails: false,
                },
            ],
            vec![prop("m", "slug"), prop("w", "slug")],
            vec![],
        )
    };
    let plan_sides = |op: &Operation, matters: Option<u64>, words: Option<u64>| {
        let source = MemorySource::default()
            .with_node_type("Matter", node_type("Matter", matters))
            .with_node_type("Word", node_type("Word", words));
        join_sides(&physical(op, &source).0)
    };
    let both_ways =
        query(IRExpr::and_all([contains("m", "w"), contains("w", "m")]).expect("two conjuncts"));
    assert_eq!(
        plan_sides(&both_ways, Some(1_000), Some(3)),
        ("m".to_string(), "w".to_string(), "ContainsJoin"),
        "a pair searching both ways keeps the written order"
    );
    let op = query(contains("m", "w"));
    let sides = |matters: Option<u64>, words: Option<u64>| plan_sides(&op, matters, words);
    let written = ("m".to_string(), "w".to_string(), "CrossJoin");
    let swapped = ("w".to_string(), "m".to_string(), "ContainsJoin");
    assert_eq!(
        sides(Some(3), Some(1_000)),
        written,
        "1,000 words collected as needles against 3 titles gain no filter"
    );
    assert_eq!(sides(Some(1_000), Some(3)), swapped);
    assert_eq!(
        sides(Some(3), Some(3)),
        swapped,
        "ties stream the searched side"
    );
    assert_eq!(sides(None, Some(3)), written);
    assert_eq!(sides(Some(1_000), None), written);
}

/// `$p.text contains $m.title` with the searched Passage scan on the right
/// plans a `ContainsJoin` with the other conjunct as residual and the scan
/// marked, under `join_algorithm`; a non-text `title` keeps the `CrossJoin`.
#[test]
fn a_contains_join_marks_its_right_scan_and_keeps_the_other_conjunct() {
    let contains = IRExpr::comparison(
        prop("p", "text"),
        CompOp::StringContains,
        prop("m", "title"),
    );
    let other = IRExpr::comparison(prop("m", "slug"), CompOp::Ne, prop("p", "slug"));
    let op = ir(
        vec![
            scan_of("m", "Matter"),
            scan_of("p", "Passage"),
            PatternStep::Filter {
                pred: IRExpr::and_all([contains.clone(), other.clone()]).expect("two"),
                fails: false,
            },
        ],
        vec![prop("m", "slug"), prop("p", "slug")],
        vec![],
    );
    let typed = |title: DataType| {
        let mut matter = node_type("Matter", None);
        let fields: Vec<Field> = schema()
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "title" => Field::new("title", title.clone(), true),
                _ => field.as_ref().clone(),
            })
            .collect();
        matter.schema = Arc::new(Schema::new(fields));
        MemorySource::default()
            .with_node_type("Matter", matter)
            .with_node_type("Passage", node_type("Passage", None))
    };
    let (plan, fired) = physical(&op, &typed(DataType::Utf8));
    assert!(fired.contains(&"join_algorithm"), "{fired:?}");
    let (join, node) = plan
        .live()
        .find(|(_, node)| matches!(node, PhysicalNode::ContainsJoin { .. }))
        .expect("a ContainsJoin");
    let PhysicalNode::ContainsJoin {
        right,
        haystack,
        needle,
        residual,
        ..
    } = node
    else {
        unreachable!("selected above");
    };
    assert_eq!(haystack, &("p".to_string(), "text".to_string()));
    assert_eq!(needle, &("m".to_string(), "title".to_string()));
    assert_eq!(residual, std::slice::from_ref(&other));
    let Some(PhysicalNode::Scan { spec, .. }) = plan.node(*right) else {
        panic!("the right side is a scan");
    };
    assert_eq!(spec.binding.as_deref(), Some("p"));
    assert_eq!(
        spec.runtime_filter,
        Some(RuntimeFilterSpec {
            column: "text".to_string(),
            needle: ("m".to_string(), "title".to_string()),
            kind: RuntimeFilterKind::TextContainsAny,
        })
    );
    let json = plan.to_json();
    let printed = find_node(&json, "ContainsJoin").expect("the join prints");
    assert_eq!(printed["id"], join);
    assert_eq!(printed["haystack"], "$p.text");
    assert_eq!(printed["needle"], "$m.title");
    assert_eq!(printed["residual"], serde_json::json!([other.to_string()]));
    let scan = &printed["inputs"][1];
    assert_eq!(scan["binding"], "p");
    assert_eq!(scan["runtime_filter"]["column"], "text");
    assert_eq!(
        scan["runtime_filter"]["needle"],
        serde_json::json!(["m", "title"])
    );
    assert_eq!(scan["runtime_filter"]["kind"], "text_contains_any");
    assert!(
        printed["inputs"][0].get("runtime_filter").is_none(),
        "the collected side carries no filter"
    );

    let (plan, fired) = physical(&op, &typed(DataType::Int64));
    assert!(!fired.contains(&"join_algorithm"), "{fired:?}");
    let filters = plan
        .live()
        .find_map(|(_, node)| match node {
            PhysicalNode::CrossJoin { filters, .. } => Some(filters.clone()),
            _ => None,
        })
        .expect("a CrossJoin over a numeric needle");
    assert_eq!(filters, [contains, other]);
    let marked: Vec<Option<String>> = plan
        .live()
        .filter_map(|(_, node)| match node {
            PhysicalNode::Scan { spec, .. } if spec.runtime_filter.is_some() => {
                Some(spec.binding.clone())
            }
            _ => None,
        })
        .collect();
    assert!(marked.is_empty(), "no scan is marked, but {marked:?} are");
}

/// The first node named `name` in pre-order.
fn find_node<'j>(node: &'j serde_json::Value, name: &str) -> Option<&'j serde_json::Value> {
    if node["node"] == name {
        return Some(node);
    }
    node["inputs"]
        .as_array()
        .into_iter()
        .flatten()
        .find_map(|input| find_node(input, name))
}

/// The physical scan of `binding`'s projection after every pass.
fn physical_projection(plan: &PhysicalPlan, binding: &str) -> BTreeSet<String> {
    plan.live()
        .find_map(|(_, node)| match node {
            PhysicalNode::Scan { spec, .. } if spec.binding.as_deref() == Some(binding) => {
                spec.projection.clone()
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no physical scan bound to `{binding}`"))
        .into_iter()
        .collect()
}

/// One hydrated binding: its name and `(return position, property)` per
/// fetched column.
type Hydrated = (String, Vec<(usize, String)>);

/// The root `HydrateColumns`: per binding, the properties it fetches with
/// the return positions they fill.
fn root_hydration(plan: &PhysicalPlan) -> Option<Vec<Hydrated>> {
    match plan.node(plan.root()) {
        Some(PhysicalNode::HydrateColumns { bindings, .. }) => Some(
            bindings
                .iter()
                .map(|binding| {
                    (
                        binding.binding.clone(),
                        binding
                            .columns
                            .iter()
                            .map(|column| (column.position, column.property.clone()))
                            .collect(),
                    )
                })
                .collect(),
        ),
        _ => None,
    }
}

/// A top-k over a table four times its limit or larger, or of unknown size,
/// fetches the column only its output reads by row address above the limit;
/// the scan reads the row address in its place. The logical plan keeps the
/// column, and a table within four times the limit keeps it on the scan.
#[test]
fn a_top_k_fetches_its_return_only_column_by_row_address() {
    let op = ir(
        vec![scan("c")],
        vec![prop("c", "slug"), prop("c", "body"), prop("c", "rank")],
        vec![prop("c", "rank")],
    );
    for rows in [Some(41), None] {
        let source = source_with_rows(rows);
        let mut logical = resolve(&op, &source).expect("resolve");
        let fired = rewrite(&mut logical, &source).expect("rewrite");
        let optimized = omnigraph_planner::physical_plan(&mut logical, &source, &bounds(), fired)
            .expect("lower");
        let plan = optimized.physical;
        assert!(
            optimized.fired.contains(&"late_materialization"),
            "{rows:?}: {:?}",
            optimized.fired
        );
        assert_eq!(
            root_hydration(&plan),
            Some(vec![("c".to_string(), vec![(1, "body".to_string())])]),
            "{rows:?}"
        );
        assert_eq!(
            physical_projection(&plan, "c"),
            set(&["__id", "slug", "rank", "_rowaddr"])
        );
        assert_eq!(
            projection_of(&logical, "c"),
            set(&["__id", "slug", "rank", "body"])
        );
        let json = plan.to_json();
        assert_eq!(json["node"], "HydrateColumns");
        assert_eq!(json["bindings"][0]["columns"], serde_json::json!(["body"]));
        assert!(json["properties"]["retained_limit"].as_u64().is_some());
        let kept = serde_json::json!({
            "rows": 10,
            "kind": "at_most",
            "rule": "pass_through",
            "inputs": {"input_rows": 10, "input_kind": "at_most", "narrows": false},
        });
        assert_eq!(
            json["properties"]["estimate"],
            rows.map_or(serde_json::Value::Null, |_| kept),
            "{rows:?}: a hydration keeps its input's estimate, the limit's, and has none where the limit has none"
        );
    }
    let (plan, fired) = physical(&op, &source_with_rows(Some(40)));
    assert!(!fired.contains(&"late_materialization"), "{fired:?}");
    assert_eq!(root_hydration(&plan), None);
    assert_eq!(
        physical_projection(&plan, "c"),
        set(&["__id", "slug", "rank", "body"])
    );
}

/// A return item typed as its expression, named `column` (the alias when it
/// has one).
fn returned(expr: IRExpr, alias: Option<&str>, column: &str) -> IRProjection {
    IRProjection {
        ty: expr.ty().clone(),
        expr,
        alias: alias.map(str::to_string),
        column: column.to_string(),
    }
}

/// Under a limit, a scan whose row estimate is above four times the limit
/// hydrates its return-only column, a bare table scan as much as a traversal
/// destination: Lance reads ahead of a consumer that stops early. A scan a key
/// equality bounds to one row keeps its column.
#[test]
fn a_limit_hydrates_every_large_scan_but_not_a_key_lookup() {
    let bare = ir(vec![scan("c")], vec![prop("c", "body")], vec![]);
    let (plan, fired) = physical(&bare, &source_with_rows(Some(1_000)));
    assert!(fired.contains(&"late_materialization"), "{fired:?}");
    assert_eq!(
        root_hydration(&plan),
        Some(vec![("c".to_string(), vec![(0, "body".to_string())])])
    );

    let lookup = ir(
        vec![
            PatternStep::NodeScan {
                variable: "c".to_string(),
                type_name: "T".to_string(),
            },
            PatternStep::Filter {
                pred: IRExpr::comparison(
                    prop("c", "slug"),
                    CompOp::Eq,
                    IRExpr::Literal(
                        Literal::String("one".to_string()),
                        value_type(ScalarType::String, false),
                    ),
                ),
                fails: false,
            },
        ],
        vec![prop("c", "body")],
        vec![],
    );
    let (plan, fired) = physical(&lookup, &source_with_rows(Some(1_000)));
    assert!(!fired.contains(&"late_materialization"), "{fired:?}");
    assert_eq!(root_hydration(&plan), None);

    let traversal = ir(
        vec![scan("a"), expand("a", "b")],
        vec![prop("a", "slug"), prop("b", "body")],
        vec![],
    );
    let (plan, fired) = physical(&traversal, &source_with_rows(Some(1_000)));
    assert!(fired.contains(&"late_materialization"), "{fired:?}");
    assert_eq!(
        root_hydration(&plan),
        Some(vec![("b".to_string(), vec![(1, "body".to_string())])])
    );
    assert!(physical_projection(&plan, "b").contains("_rowaddr"));
    assert!(!physical_projection(&plan, "b").contains("body"));
}

/// Only a bare return-only property is hydrated: the key, a sort key, a filter's
/// column, computed returns (blocking no other) and a sort's alias stay on the
/// scan; the `state` equality keeps 100 of 10,000 rows, above the limit's 20.
#[test]
fn hydration_keeps_every_column_something_besides_the_output_reads() {
    let op = Operation::Query(Box::new(ReadShape {
        name: "q".to_string(),
        params: vec![],
        pipeline: vec![
            PatternStep::NodeScan {
                variable: "c".to_string(),
                type_name: "T".to_string(),
            },
            PatternStep::Filter {
                pred: IRExpr::comparison(
                    prop("c", "state"),
                    CompOp::Eq,
                    IRExpr::Literal(
                        Literal::String("open".to_string()),
                        value_type(ScalarType::String, false),
                    ),
                ),
                fails: false,
            },
        ],
        return_exprs: vec![
            returned(prop("c", "slug"), None, "c.slug"),
            returned(prop("c", "rank"), None, "c.rank"),
            returned(prop("c", "state"), None, "c.state"),
            returned(prop("c", "title"), Some("t"), "t"),
            returned(
                IRExpr::comparison(
                    prop("c", "kind"),
                    CompOp::Eq,
                    IRExpr::Literal(
                        Literal::String("x".to_string()),
                        value_type(ScalarType::String, false),
                    ),
                ),
                Some("is_x"),
                "is_x",
            ),
            returned(
                IRExpr::comparison(
                    prop("c", "edits"),
                    CompOp::Eq,
                    IRExpr::Literal(
                        Literal::String("0".to_string()),
                        value_type(ScalarType::String, false),
                    ),
                ),
                None,
                "edits_eq",
            ),
            returned(prop("c", "body"), Some("text"), "text"),
        ],
        distinct: false,
        order_by: vec![
            IROrdering {
                expr: prop("c", "rank"),
                descending: false,
                nulls_first: None,
            },
            IROrdering {
                expr: IRExpr::AliasRef("t".to_string(), property_type("title")),
                descending: true,
                nulls_first: None,
            },
        ],
        limit: Some(5),
        limit_param: None,
        inherited_order: false,
        written_columns: Vec::new(),
        made_up: Default::default(),
        work: Default::default(),
    }));
    let (plan, fired) = physical(&op, &source_with_rows(Some(10_000)));
    assert!(fired.contains(&"late_materialization"), "{fired:?}");
    assert_eq!(
        root_hydration(&plan),
        Some(vec![("c".to_string(), vec![(6, "body".to_string())])])
    );
    assert_eq!(
        physical_projection(&plan, "c"),
        set(&[
            "__id", "slug", "rank", "state", "title", "kind", "edits", "_rowaddr"
        ])
    );
}

/// `$x.prop = "value"`, a bound equality on one binding.
fn equals(variable: &str, property: &str, value: &str) -> IRExpr {
    IRExpr::comparison(
        prop(variable, property),
        CompOp::Eq,
        IRExpr::Literal(
            Literal::String(value.to_string()),
            value_type(ScalarType::String, false),
        ),
    )
}

/// `not { $a knows $m  $m knows $k  <inner filters> }` over every `T` as `$a`,
/// `$k`'s own filters `k_filters`.
fn negated_two_hops(
    outer_filters: Vec<IRExpr>,
    k_filters: Vec<IRExpr>,
    inner_filters: Vec<PatternStep>,
) -> Operation {
    let mut inner = vec![expand("a", "m"), expand("m", "k")];
    inner.extend(filters(k_filters));
    inner.extend(inner_filters);
    let mut pipeline = vec![scan("a")];
    pipeline.extend(filters(outer_filters));
    pipeline.push(PatternStep::AntiJoin {
        fails: false,
        outer_var: "a".to_string(),
        inner,
        predicate: omnigraph_compiler::ir::SubqueryPredicate::not_exists(),
    });
    ir(pipeline, vec![prop("a", "slug")], vec![])
}

/// 1,000 `T` rows; `knows` fans out ten per source going out and `in_fanout`
/// per destination coming in.
fn anti_join_source(in_fanout: u64) -> MemorySource {
    MemorySource::default()
        .with_node_type("T", node_type("T", Some(1_000)))
        .with_expand_statistics("knows", Direction::Out, knows_statistics(1_000))
        .with_expand_statistics(
            "knows",
            Direction::In,
            ExpandStatistics {
                edge_count: 10_000,
                src_node_count: 10_000 / in_fanout,
                dst_node_count: 1_000,
                max_frontier_cap: 1024,
                max_hops_cap: 6,
            },
        )
}

/// The block's strategy and its inner tree's nodes, in pre-order.
fn anti_join_of(plan: &PhysicalPlan) -> (omnigraph_planner::AntiJoinStrategy, Vec<&PhysicalNode>) {
    let (strategy, inner) = plan
        .live()
        .find_map(|(_, node)| match node {
            PhysicalNode::AntiJoin {
                strategy, inner, ..
            } => Some((*strategy, *inner)),
            _ => None,
        })
        .expect("the plan holds the block's AntiJoin");
    let mut nodes = Vec::new();
    let mut pending = vec![inner];
    while let Some(id) = pending.pop() {
        let node = plan.node(id).unwrap();
        nodes.push(node);
        pending.extend(node.inputs().into_iter().rev());
    }
    (strategy, nodes)
}

/// A block bounded by a key equality on its own binding runs from it when its
/// chain is cheaper (one `$k`, ten `$m`, a hundred `$a` keys against 1,000 outer
/// rows growing tenfold a hop): `$k`'s scan, both hops reversed, no scan of `$a`.
/// Nothing reads `$m` beyond its identity, so neither tree scans it.
#[test]
fn bounded_block_runs_from_its_key_set_when_its_rows_are_fewer() {
    use omnigraph_planner::AntiJoinStrategy;

    let source = anti_join_source(10);
    let op = negated_two_hops(vec![], vec![equals("k", "slug", "k1")], vec![]);
    let mut plan = resolve(&op, &source).expect("resolve");
    let fired = rewrite(&mut plan, &source).expect("rewrite");
    let optimized =
        omnigraph_planner::physical_plan(&mut plan, &source, &bounds(), fired).expect("lower");
    assert!(optimized.fired.contains(&"anti_join_strategy"));
    assert!(
        optimized.statistics.iter().any(|statistic| {
            statistic.statistic == "anti_join_rows($a)"
                && statistic.value == "correlated 111100 estimated, key_set 111 estimated"
        }),
        "{:?}",
        optimized.statistics
    );
    let (strategy, inner) = anti_join_of(&optimized.physical);
    assert_eq!(strategy, AntiJoinStrategy::KeySet);
    let shape: Vec<String> = inner
        .iter()
        .map(|node| match node {
            PhysicalNode::Scan {
                source: omnigraph_planner::ScanInput::Table,
                spec,
                ..
            } => format!(
                "table scan ${} filtered {}",
                spec.binding.as_deref().unwrap_or_default(),
                spec.filter.is_some()
            ),
            PhysicalNode::Scan { spec, .. } => format!(
                "dependent scan ${}",
                spec.binding.as_deref().unwrap_or_default()
            ),
            PhysicalNode::Expand {
                src, dst, edges, ..
            } => format!(
                "expand ${src} {:?} ${dst}",
                edges.named().map(|member| member.direction)
            ),
            other => other.name().to_string(),
        })
        .collect();
    assert_eq!(
        shape,
        [
            "expand $m Some(In) $a",
            "expand $k Some(In) $m",
            "table scan $k filtered true",
        ]
    );
    let json = optimized.physical.to_json();
    assert_eq!(
        under_cut(&json)["inputs"][0]["strategy"],
        "key_set",
        "{json}"
    );
}

/// The same block over one outer row stays correlated: its 112 rows beat the
/// 10,101 the key set reaches when each destination has a hundred sources.
#[test]
fn bounded_block_stays_correlated_when_the_outer_side_is_smaller() {
    use omnigraph_planner::AntiJoinStrategy;

    let source = anti_join_source(100);
    let op = negated_two_hops(
        vec![equals("a", "slug", "a1")],
        vec![equals("k", "slug", "k1")],
        vec![],
    );
    let mut plan = resolve(&op, &source).expect("resolve");
    let fired = rewrite(&mut plan, &source).expect("rewrite");
    let optimized =
        omnigraph_planner::physical_plan(&mut plan, &source, &bounds(), fired).expect("lower");
    assert!(optimized.fired.contains(&"anti_join_strategy"));
    assert!(
        optimized.statistics.iter().any(|statistic| {
            statistic.statistic == "anti_join_rows($a)"
                && statistic.value == "correlated 112 estimated, key_set 10101 estimated"
        }),
        "{:?}",
        optimized.statistics
    );
    let (strategy, inner) = anti_join_of(&optimized.physical);
    assert_eq!(strategy, AntiJoinStrategy::Correlated);
    assert!(
        inner
            .iter()
            .any(|node| matches!(node, PhysicalNode::OuterReference { .. }))
    );
}

/// No key set without a bounded binding (an equality or a list membership on
/// its own scan; `!=` bounds nothing) or when the block reads the outer rows
/// beyond the correlation binding's identity: the correlated tree stays.
#[test]
fn unbounded_or_outer_reading_blocks_stay_correlated() {
    use omnigraph_planner::AntiJoinStrategy;

    let reads_outer = PatternStep::Filter {
        pred: IRExpr::comparison(prop("m", "state"), CompOp::Eq, prop("a", "state")),
        fails: false,
    };
    for (what, op) in [
        (
            "a non-equality filter bounds nothing",
            negated_two_hops(
                vec![],
                vec![IRExpr::comparison(
                    prop("k", "state"),
                    CompOp::Ne,
                    IRExpr::Literal(
                        Literal::String("open".to_string()),
                        value_type(ScalarType::String, false),
                    ),
                )],
                vec![],
            ),
        ),
        (
            "a filter reads the outer row",
            negated_two_hops(vec![], vec![equals("k", "slug", "k1")], vec![reads_outer]),
        ),
    ] {
        let source = anti_join_source(10);
        let (plan, fired) = physical(&op, &source);
        assert!(!fired.contains(&"anti_join_strategy"), "{what}: {fired:?}");
        let (strategy, inner) = anti_join_of(&plan);
        assert_eq!(strategy, AntiJoinStrategy::Correlated, "{what}");
        assert!(
            inner
                .iter()
                .any(|node| matches!(node, PhysicalNode::OuterReference { .. })),
            "{what}"
        );
    }
}

/// A non-key equality bounds its binding to one row in a hundred, so the
/// block runs from `$k`'s ten rows: 1,110 rows against the 112,000 of the
/// correlated tree.
#[test]
fn a_non_key_equality_bounds_a_key_set_root() {
    use omnigraph_planner::AntiJoinStrategy;

    let source = anti_join_source(10);
    let op = negated_two_hops(vec![], vec![equals("k", "state", "open")], vec![]);
    let mut plan = resolve(&op, &source).expect("resolve");
    let fired = rewrite(&mut plan, &source).expect("rewrite");
    let optimized =
        omnigraph_planner::physical_plan(&mut plan, &source, &bounds(), fired).expect("lower");
    assert!(optimized.fired.contains(&"anti_join_strategy"));
    assert!(
        optimized.statistics.iter().any(|statistic| {
            statistic.statistic == "anti_join_rows($a)"
                && statistic.value == "correlated 112000 estimated, key_set 1110 estimated"
        }),
        "{:?}",
        optimized.statistics
    );
    let (strategy, _) = anti_join_of(&optimized.physical);
    assert_eq!(strategy, AntiJoinStrategy::KeySet);
    assert_eq!(key_set_root(&optimized.physical), "k");
}

/// `$x.prop` in a list of `values`, a binding bounded to that many rows.
fn member_of(variable: &str, property: &str, values: &[&str]) -> IRExpr {
    IRExpr::comparison(
        IRExpr::Literal(
            Literal::List(
                values
                    .iter()
                    .map(|value| Literal::String(value.to_string()))
                    .collect(),
            ),
            ExprType::Value {
                scalar: ScalarType::String,
                list: true,
                nullable: false,
            },
        ),
        CompOp::Contains,
        prop(variable, property),
    )
}

/// The binding of the table scan a key-set tree starts from.
fn key_set_root(plan: &PhysicalPlan) -> String {
    let (strategy, inner) = anti_join_of(plan);
    assert_eq!(strategy, omnigraph_planner::AntiJoinStrategy::KeySet);
    inner
        .iter()
        .find_map(|node| match node {
            PhysicalNode::Scan {
                source: omnigraph_planner::ScanInput::Table,
                spec,
                ..
            } => spec.binding.clone(),
            _ => None,
        })
        .expect("a key-set tree starts from a table scan")
}

/// The key set starts from the binding with the fewest estimated rows: `$k`
/// under a key equality (one row) over `$m` in a three-value list; between
/// two equal bounds, from the binding the correlated tree reaches first.
#[test]
fn key_set_starts_from_the_most_bounded_binding_and_the_first_on_a_tie() {
    let block = |m_filters: Vec<IRExpr>, k_filters: Vec<IRExpr>| {
        ir(
            vec![
                scan("a"),
                PatternStep::AntiJoin {
                    fails: false,
                    outer_var: "a".to_string(),
                    inner: [vec![expand("a", "m")], filters(m_filters)]
                        .into_iter()
                        .chain([vec![expand("m", "k")], filters(k_filters)])
                        .flatten()
                        .collect(),
                    predicate: omnigraph_compiler::ir::SubqueryPredicate::not_exists(),
                },
            ],
            vec![prop("a", "slug")],
            vec![],
        )
    };
    let source = anti_join_source(10);
    for (what, op, root) in [
        (
            "a key equality over a list",
            block(
                vec![member_of("m", "slug", &["m1", "m2", "m3"])],
                vec![equals("k", "slug", "k1")],
            ),
            "k",
        ),
        (
            "a list under a key equality",
            block(
                vec![equals("m", "slug", "m1")],
                vec![member_of("k", "slug", &["k1", "k2", "k3"])],
            ),
            "m",
        ),
        (
            "two key equalities",
            block(
                vec![equals("m", "slug", "m1")],
                vec![equals("k", "slug", "k1")],
            ),
            "m",
        ),
    ] {
        let (plan, _) = physical(&op, &source);
        assert_eq!(key_set_root(&plan), root, "{what}");
    }
}
