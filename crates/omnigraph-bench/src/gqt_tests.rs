//! The public catalog and the measured adapter share these owning-layer tests.
use crate::gqt_case::*;
use crate::gqt_evidence::{LocalRoute, LocalRouteKind};
use crate::gqt_runner::{GqtRepObservation, execute_gqt_rep_signaled, validate_sample};
use crate::runner::{MeasurementSignals, RunnerResult};
use omnigraph::db::{GraphCommit, GraphCommitKind, Omnigraph};
use omnigraph_gqt_core::StepKind;
use std::path::{Path, PathBuf};

const END_TO_END: [(&str, StepKind); 14] = [
    ("e2e-merge-all-changed", StepKind::BranchMerge),
    ("e2e-merge-all-new", StepKind::BranchMerge),
    ("e2e-merge-diverged-updates", StepKind::BranchMerge),
    ("e2e-mixed-load", StepKind::Load),
    ("e2e-branch-create", StepKind::BranchCreate),
    ("e2e-branch-create-from", StepKind::BranchCreate),
    ("e2e-branch-list", StepKind::BranchList),
    ("e2e-branch-delete", StepKind::BranchDelete),
    ("e2e-branch-adopt-untouched", StepKind::BranchMerge),
    ("e2e-branch-adopt-written", StepKind::BranchMerge),
    ("e2e-branch-first-write", StepKind::Mutate),
    ("e2e-nearest-prefilter", StepKind::Query),
    ("e2e-nearest-nprobes-one", StepKind::Query),
    ("e2e-rrf-exact-traversal", StepKind::Query),
];
const QUERY_SHAPES: [&str; 14] = [
    "e2e-query-scan",
    "e2e-query-wide-scan",
    "e2e-query-filter",
    "e2e-query-lookup",
    "e2e-query-count",
    "e2e-query-grouped",
    "e2e-query-top-people",
    "e2e-query-friends",
    "e2e-query-filtered-friends",
    "e2e-query-no-friends",
    "e2e-query-count-bare",
    "e2e-query-destination-projection",
    "e2e-query-grouped-fanout",
    "e2e-query-destination-search",
];
const TRAVERSAL_SHAPES: [(&str, bool); 5] = [
    ("e2e-traversal-hop1", true),
    ("e2e-traversal-hop2", true),
    ("e2e-traversal-hop3", true),
    ("e2e-traversal-selective-csr", false),
    ("e2e-traversal-selective-indexed", false),
];

fn query_shape_cases() -> impl Iterator<Item = (&'static str, bool)> {
    QUERY_SHAPES
        .into_iter()
        .map(|id| (id, true))
        .chain(TRAVERSAL_SHAPES)
}

macro_rules! scenario_tests {
    ($run:ident, $covered:ident, [$($test:ident => $name:literal),* $(,)?]) => {
        $(
            #[tokio::test]
            async fn $test() {
                $run($name).await;
            }
        )*
        const $covered: &[&str] = &[$($name),*];
    };
}

fn catalog() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../benchmarks")
}
/// The recorded identities were taken on APFS with the clonefile reset.
fn recorded_catalog() -> crate::catalog::Catalog {
    let mut catalog = crate::catalog::Catalog::load(&catalog().join("benchmarks.yaml")).unwrap();
    catalog.definition.defaults.protocol.reset = Some(crate::case::ResetMode::LocalClonefile);
    catalog
}
fn apfs_backend() -> crate::case::Backend {
    crate::case::Backend::LocalFs {
        filesystem: crate::case::LocalFilesystem::Apfs,
        storage_class: crate::case::LocalStorageClass::NvmeSsd,
    }
}
fn recorded_environment() -> GqtEnvironment {
    GqtEnvironment::embedded(apfs_backend())
}
fn plan(name: &str) -> PlannedGqt {
    recorded_catalog()
        .plan_in(name, &recorded_environment())
        .unwrap()
}
#[derive(Debug, Default)]
struct Signals {
    events: Vec<&'static str>,
    elapsed: Option<u64>,
}
impl MeasurementSignals for Signals {
    fn ready(&mut self) -> RunnerResult<()> {
        self.events.push("ready");
        Ok(())
    }
    fn settled(&mut self, elapsed: u64) -> RunnerResult<()> {
        self.events.push("settled");
        self.elapsed = Some(elapsed);
        Ok(())
    }
}
async fn run_sample(
    plan: &PlannedGqt,
) -> Result<(crate::gqt_runner::GqtRepObservation, Signals), crate::runner::RunnerError> {
    run_sample_with_logical(plan)
        .await
        .map(|(sample, signals, _)| (sample, signals))
}
async fn run_sample_with_logical(
    plan: &PlannedGqt,
) -> Result<
    (
        crate::gqt_runner::GqtRepObservation,
        Signals,
        crate::dataset_identity::DatasetLogicalV1,
    ),
    crate::runner::RunnerError,
> {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("active");
    let scratch = directory.path().join("scratch");
    std::fs::create_dir(&scratch).unwrap();
    let (logical, _) = crate::dataset_worker::build_dataset(
        &plan.dataset_build_plan().unwrap(),
        root.to_str().unwrap(),
        &scratch,
        None,
    )
    .await
    .unwrap();
    let retained_chain = if plan.definition.id == "unattached-chain-32-write" {
        Some(retained_unattached_chain(&root).await)
    } else {
        None
    };
    let physical =
        crate::reset::digest_physical_tree(&root, crate::reset::TraversalLimits::default())
            .unwrap();
    let metadata =
        crate::reset::digest_metadata_tree(&root, crate::reset::TraversalLimits::default())
            .unwrap();
    let bound = plan
        .bind(&logical.logical_content_sha256, &logical.algorithm)
        .unwrap();
    let mut signals = Signals::default();
    let sample = execute_gqt_rep_signaled(
        1,
        &root,
        &LocalRoute::Direct,
        &physical,
        &metadata,
        &bound,
        &mut signals,
    )
    .await?;
    validate_sample(
        &sample,
        &bound,
        1,
        &crate::gqt_protocol::PreparationProofV2::Embedded {
            physical_digest: physical,
            metadata_digest: metadata,
        },
        sample.elapsed_us,
        false,
    )
    .unwrap();
    assert_eq!(signals.events, vec!["ready", "settled"]);
    assert_eq!(signals.elapsed, Some(sample.elapsed_us));
    if let Some(before) = retained_chain {
        assert_eq!(
            retained_unattached_chain(&root).await,
            before,
            "the workload must preserve the retained chain and published history"
        );
    }
    Ok((sample, signals, logical))
}

async fn retained_unattached_chain(root: &Path) -> (Vec<GraphCommit>, Vec<GraphCommit>) {
    let db = Omnigraph::open_read_only(root.to_str().unwrap())
        .await
        .unwrap();
    let published = db.list_commits(None).await.unwrap();
    let mut chain = db.list_unattached_commits(None).await.unwrap();
    assert_eq!(chain.len(), 32, "the fixture must retain all 32 snapshots");
    chain.sort_by_key(|commit| commit.generation);
    let root_id = &chain[0].graph_commit_id;
    let mut parent = published.first().unwrap();
    for commit in &chain {
        assert_eq!(commit.kind, GraphCommitKind::Unattached);
        assert!(!commit.published);
        assert_eq!(commit.root_commit_id.as_ref(), Some(root_id));
        assert_eq!(
            commit.parent_commit_id.as_ref(),
            Some(&parent.graph_commit_id),
            "the retained snapshots must form one chain starting at main"
        );
        assert!(commit.merged_parent_commit_id.is_none());
        assert_eq!(commit.generation, parent.generation + 1);
        parent = commit;
    }
    (chain, published)
}
#[test]
fn original_pairs_and_suites_preserve_pre_migration_identity() {
    let catalog = recorded_catalog();
    let baseline: serde_json::Value =
        serde_json::from_str(include_str!("../tests/fixtures/gqt-catalog-identity.json")).unwrap();
    let baseline = baseline.as_object().unwrap();
    assert_eq!(baseline.len(), 40);
    let mut fresh = serde_json::Map::new();
    for id in baseline.keys() {
        let scenario = catalog
            .definition
            .scenarios
            .iter()
            .find(|scenario| scenario.id == *id)
            .unwrap_or_else(|| panic!("original scenario {id} is missing"));
        let plan = catalog
            .plan_in(&scenario.id, &recorded_environment())
            .unwrap();
        plan.revalidate().unwrap();
        let bound = plan
            .bind(
                &"a".repeat(64),
                crate::dataset_identity::DATASET_LOGICAL_ALGORITHM,
            )
            .unwrap();
        fresh.insert(
            id.clone(),
            serde_json::json!({
                "planned_sha256": plan.planned_sha256,
                "recipe_sha256": plan.recipe_sha256,
                "needs_indices": plan.needs_indices,
                "cache_condition": plan.cache_condition,
                "workload_sha256": plan.queries.sha256,
                "measured_step": plan.definition.workload.measured_step,
                "environment": plan.definition.environment,
                "protocol": plan.definition.protocol,
                "repetitions": scenario.repetitions(&catalog.definition.defaults),
                "bound_point_id": bound.point_id,
            }),
        );
    }
    if fresh != *baseline {
        let candidate = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/gqt-catalog-identity.candidate.json");
        std::fs::write(&candidate, serde_json::to_string_pretty(&fresh).unwrap()).unwrap();
        for (id, old) in baseline {
            assert_eq!(
                *old,
                fresh[id],
                "{id}: the recorded identity moved; the recomputed baseline is at {}",
                candidate.display()
            );
        }
    }
    let suites: std::collections::BTreeMap<String, Vec<(String, u32)>> =
        serde_json::from_str(include_str!("../tests/fixtures/gqt-catalog-suites.json")).unwrap();
    assert_eq!(suites.len(), 8);
    let selection = |name: Option<&str>| {
        catalog
            .resolve_in(name, None, &recorded_environment())
            .unwrap()
            .runs
            .into_iter()
            .map(|run| (run.case.definition.id, run.repetitions))
            .collect::<Vec<_>>()
    };
    for (suite, expected) in &suites {
        assert_eq!(selection(Some(suite)), *expected, "suite {suite}");
    }
    assert_eq!(selection(None), suites["local-fast"]);
    assert_eq!(
        selection(Some("search")),
        vec![
            ("nearest-ranks-updated-embedding".into(), 1),
            ("nearest-skips-deleted-rows-and-fills-limit".into(), 1),
        ]
    );
}

#[test]
fn end_to_end_catalog_selects_complete_public_operations() {
    use crate::case::{EnginePreparation, PageCacheCondition, ProcessLifecycle};

    let catalog = crate::catalog::Catalog::load(&catalog().join("benchmarks.yaml")).unwrap();
    let selected = catalog.resolve(Some("end-to-end"), None).unwrap();
    assert_eq!(
        selected
            .runs
            .iter()
            .map(|run| (run.case.definition.id.as_str(), run.repetitions))
            .collect::<Vec<_>>(),
        END_TO_END
            .iter()
            .map(|(id, _)| (*id, 1))
            .collect::<Vec<_>>()
    );
    for (name, kind) in END_TO_END {
        let p = catalog.plan(name).unwrap();
        p.revalidate().unwrap();
        p.dataset_build_plan().unwrap().revalidate().unwrap();
        crate::gqt_runner::preflight_acquisition_budget(&p, 1).unwrap();
        let parsed = p.queries.parse().unwrap();
        let steps = workload_steps(&parsed).unwrap();
        let measured = &p.definition.workload.measured_step;
        assert_eq!(measured.ordinal, 1, "{name}");
        assert_eq!(steps[0].kind, kind, "{name}");
        assert_eq!(steps[0].source.trim(), measured.text.trim(), "{name}");
        let restart = steps
            .iter()
            .position(|step| step.kind == StepKind::Restart)
            .unwrap_or_else(|| panic!("{name}: fresh-handle verification is missing"));
        assert!(
            steps[restart + 1..]
                .iter()
                .any(|step| step.kind == StepKind::Query),
            "{name}: reopen must be followed by an explicit row check"
        );
        assert_eq!(
            p.cache_condition.process,
            ProcessLifecycle::FreshPerRepetition
        );
        assert_eq!(p.cache_condition.engine, EnginePreparation::PreparationOnly);
        assert_eq!(
            p.cache_condition.page_cache,
            PageCacheCondition::Uncontrolled
        );
        assert_eq!(p.cache_condition.iterations, 0);
    }
}

async fn end_to_end_scenario(name: &str) {
    let kind = END_TO_END
        .iter()
        .find(|(id, _)| *id == name)
        .unwrap_or_else(|| panic!("{name}: not an END_TO_END scenario"))
        .1;
    let p = plan(name);
    let (sample, _) = run_sample(&p)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    assert_eq!(sample.outcome, "expectations-passed", "{name}");
    assert!(sample.verification.selected_assertion_passed, "{name}");
    assert!(sample.verification.following_assertions > 0, "{name}");
    assert_eq!(
        sample.steps.iter().filter(|step| step.ordinal == 1).count(),
        1,
        "{name}: one complete public operation is measured"
    );
    assert_eq!(
        sample.merge.is_some(),
        kind == StepKind::BranchMerge,
        "{name}"
    );
}

scenario_tests!(
    end_to_end_scenario,
    END_TO_END_SCENARIO_TESTS,
    [
        end_to_end_e2e_merge_all_changed => "e2e-merge-all-changed",
        end_to_end_e2e_merge_all_new => "e2e-merge-all-new",
        end_to_end_e2e_merge_diverged_updates => "e2e-merge-diverged-updates",
        end_to_end_e2e_mixed_load => "e2e-mixed-load",
        end_to_end_e2e_branch_create => "e2e-branch-create",
        end_to_end_e2e_branch_create_from => "e2e-branch-create-from",
        end_to_end_e2e_branch_list => "e2e-branch-list",
        end_to_end_e2e_branch_delete => "e2e-branch-delete",
        end_to_end_e2e_branch_adopt_untouched => "e2e-branch-adopt-untouched",
        end_to_end_e2e_branch_adopt_written => "e2e-branch-adopt-written",
        end_to_end_e2e_branch_first_write => "e2e-branch-first-write",
        end_to_end_e2e_nearest_prefilter => "e2e-nearest-prefilter",
        end_to_end_e2e_nearest_nprobes_one => "e2e-nearest-nprobes-one",
        end_to_end_e2e_rrf_exact_traversal => "e2e-rrf-exact-traversal",
    ]
);

#[test]
fn end_to_end_scenario_tests_cover_every_catalog_scenario() {
    assert_eq!(
        END_TO_END_SCENARIO_TESTS,
        END_TO_END.iter().map(|(id, _)| *id).collect::<Vec<_>>()
    );
}

#[test]
fn query_shape_catalog_selects_complete_queries_with_bounded_plans() {
    use crate::case::{EnginePreparation, PageCacheCondition, ProcessLifecycle};

    let catalog = crate::catalog::Catalog::load(&catalog().join("benchmarks.yaml")).unwrap();
    for (suite, expected) in [
        ("query-shapes", QUERY_SHAPES.to_vec()),
        (
            "traversal",
            TRAVERSAL_SHAPES.iter().map(|(id, _)| *id).collect(),
        ),
    ] {
        let selected = catalog.resolve(Some(suite), None).unwrap();
        assert_eq!(
            selected
                .runs
                .iter()
                .map(|run| (run.case.definition.id.as_str(), run.repetitions))
                .collect::<Vec<_>>(),
            expected.into_iter().map(|id| (id, 1)).collect::<Vec<_>>(),
            "{suite}"
        );
    }
    for (name, warm) in query_shape_cases() {
        let p = catalog.plan(name).unwrap();
        p.revalidate().unwrap();
        p.dataset_build_plan().unwrap().revalidate().unwrap();
        crate::gqt_runner::preflight_acquisition_budget(&p, 1).unwrap();
        let parsed = p.queries.parse().unwrap();
        let steps = workload_steps(&parsed).unwrap();
        let measured = &p.definition.workload.measured_step;
        let selected_index = usize::from(warm);
        assert_eq!(measured.ordinal, selected_index + 1, "{name}");
        assert_eq!(steps.len(), selected_index + 3, "{name}");
        assert_eq!(steps[selected_index].kind, StepKind::Query, "{name}");
        assert_eq!(
            steps[selected_index].source.trim(),
            measured.text.trim(),
            "{name}"
        );
        if warm {
            assert_eq!(steps[0].kind, StepKind::Query, "{name}");
            assert_eq!(steps[0].source.trim(), measured.text.trim(), "{name}");
        }
        assert_eq!(
            steps[selected_index + 1].kind,
            StepKind::Restart,
            "{name}: verification must reopen the fixture"
        );
        assert_eq!(steps[selected_index + 2].kind, StepKind::Query, "{name}");
        assert_eq!(
            steps[selected_index + 2].source.trim(),
            measured.text.trim(),
            "{name}: the reopened handle must return the same complete result"
        );
        assert_eq!(
            p.cache_condition.process,
            ProcessLifecycle::FreshPerRepetition
        );
        assert_eq!(
            p.cache_condition.engine,
            if warm {
                EnginePreparation::WarmedByProgram
            } else {
                EnginePreparation::PreparationOnly
            },
            "{name}"
        );
        assert_eq!(
            p.cache_condition.page_cache,
            if warm {
                PageCacheCondition::ProgramConditioned
            } else {
                PageCacheCondition::Uncontrolled
            },
            "{name}"
        );
        assert_eq!(p.cache_condition.iterations, u32::from(warm), "{name}");
        if !warm {
            assert!(
                p.needs_indices,
                "{name}: pinned traversal needs prepared indexes"
            );
        }
    }
}

async fn query_shape_scenario(name: &str) {
    let p = plan(name);
    let (sample, _) = run_sample(&p)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    assert_eq!(sample.outcome, "expectations-passed", "{name}");
    assert!(sample.verification.selected_assertion_passed, "{name}");
    assert!(sample.verification.following_assertions > 0, "{name}");
    assert_eq!(
        sample
            .steps
            .iter()
            .filter(|step| step.ordinal == p.definition.workload.measured_step.ordinal)
            .count(),
        1,
        "{name}: one complete query is measured"
    );
    assert!(sample.merge.is_none(), "{name}");
}

scenario_tests!(
    query_shape_scenario,
    QUERY_SHAPE_SCENARIO_TESTS,
    [
        query_shape_e2e_query_scan => "e2e-query-scan",
        query_shape_e2e_query_wide_scan => "e2e-query-wide-scan",
        query_shape_e2e_query_filter => "e2e-query-filter",
        query_shape_e2e_query_lookup => "e2e-query-lookup",
        query_shape_e2e_query_count => "e2e-query-count",
        query_shape_e2e_query_grouped => "e2e-query-grouped",
        query_shape_e2e_query_top_people => "e2e-query-top-people",
        query_shape_e2e_query_friends => "e2e-query-friends",
        query_shape_e2e_query_filtered_friends => "e2e-query-filtered-friends",
        query_shape_e2e_query_no_friends => "e2e-query-no-friends",
        query_shape_e2e_query_count_bare => "e2e-query-count-bare",
        query_shape_e2e_query_destination_projection => "e2e-query-destination-projection",
        query_shape_e2e_query_grouped_fanout => "e2e-query-grouped-fanout",
        query_shape_e2e_query_destination_search => "e2e-query-destination-search",
        query_shape_e2e_traversal_hop1 => "e2e-traversal-hop1",
        query_shape_e2e_traversal_hop2 => "e2e-traversal-hop2",
        query_shape_e2e_traversal_hop3 => "e2e-traversal-hop3",
        query_shape_e2e_traversal_selective_csr => "e2e-traversal-selective-csr",
        query_shape_e2e_traversal_selective_indexed => "e2e-traversal-selective-indexed",
    ]
);

#[test]
fn query_shape_scenario_tests_cover_every_catalog_scenario() {
    assert_eq!(
        QUERY_SHAPE_SCENARIO_TESTS,
        query_shape_cases().map(|(id, _)| id).collect::<Vec<_>>()
    );
}

/// A planned case with its reset and backend replaced, its identity recomputed.
fn with_reset(
    p: &PlannedGqt,
    backend: crate::case::Backend,
    reset: crate::case::ResetMode,
) -> PlannedGqt {
    let mut changed = p.clone();
    changed.definition.environment = GqtEnvironment::embedded(backend);
    changed.definition.protocol.reset = reset;
    changed.cache_condition = crate::gqt_case::admit_point_queries(
        &changed.queries.parse().unwrap(),
        &changed.definition.workload.measured_step,
        changed.definition.environment.target,
        changed.definition.environment.page_cache,
        reset,
    )
    .unwrap();
    changed.case_digest = crate::model::typed_sha256(&changed.definition).unwrap();
    changed.planned_sha256 = changed.planned_hash().unwrap();
    changed
}
/// CI declares the image it starts. Other fixture runs use a synthetic identity.
fn s3_backend() -> crate::case::Backend {
    let image = std::env::var("OMNIGRAPH_S3_TEST_RUSTFS_IMAGE")
        .unwrap_or_else(|_| format!("rustfs/rustfs:fixture@sha256:{}", "e".repeat(64)));
    let (version, digest) = image
        .strip_prefix("rustfs/rustfs:")
        .and_then(|reference| reference.split_once('@'))
        .expect("OMNIGRAPH_S3_TEST_RUSTFS_IMAGE must name rustfs/rustfs:<version>@<digest>");
    crate::case::Backend::S3 {
        implementation: crate::case::S3Implementation::Rustfs,
        implementation_version: version.into(),
        region: "us-east-1".into(),
        storage_class: "STANDARD".into(),
        versioning: crate::case::S3Versioning::Disabled,
        image_digest: Some(digest.into()),
    }
}
fn point_id(p: &PlannedGqt) -> String {
    p.bind(
        &"a".repeat(64),
        crate::dataset_identity::DATASET_LOGICAL_ALGORITHM,
    )
    .unwrap()
    .point_id
}

#[test]
fn clone_is_a_reset_level_of_its_own_on_local_and_s3_stores() {
    use crate::case::{Backend, LocalFilesystem, LocalStorageClass, ResetMode};
    let apfs = Backend::LocalFs {
        filesystem: LocalFilesystem::Apfs,
        storage_class: LocalStorageClass::NvmeSsd,
    };
    let xfs = Backend::LocalFs {
        filesystem: LocalFilesystem::Xfs,
        storage_class: LocalStorageClass::NvmeSsd,
    };
    let p = plan("tiny-read");
    assert_eq!(p.definition.protocol.reset, ResetMode::LocalClonefile);
    let admitted = [
        with_reset(&p, apfs.clone(), ResetMode::Clone),
        with_reset(&p, xfs.clone(), ResetMode::Clone),
        with_reset(&p, s3_backend(), ResetMode::Clone),
    ];
    for changed in &admitted {
        changed.revalidate().unwrap();
        changed.dataset_build_plan().unwrap().revalidate().unwrap();
        assert_ne!(
            point_id(changed),
            point_id(&p),
            "clone is a new point beside the restore level"
        );
    }
    assert_ne!(
        point_id(&admitted[0]),
        point_id(&admitted[2]),
        "the store's backend stays in the point"
    );
    for (backend, reset) in [
        (apfs.clone(), ResetMode::PlainCopy),
        (xfs, ResetMode::LocalClonefile),
        (s3_backend(), ResetMode::S3Versioning),
        (s3_backend(), ResetMode::LocalClonefile),
        (apfs, ResetMode::None),
    ] {
        let refused = with_reset(&p, backend.clone(), reset);
        assert!(
            refused.revalidate().is_err(),
            "{backend:?} under {reset:?} is not an admitted embedded pair"
        );
    }
    let mut served = with_reset(&p, s3_backend(), ResetMode::Clone);
    served.definition.environment.target = Target::Server;
    served.definition.environment.network_position = crate::case::NetworkPosition::SameHost;
    served.case_digest = crate::model::typed_sha256(&served.definition).unwrap();
    served.planned_sha256 = served.planned_hash().unwrap();
    assert!(
        served.revalidate().is_err(),
        "a served case keeps reset: none"
    );
}

#[test]
fn an_s3_environment_derives_the_clone_reset() {
    let catalog = crate::catalog::Catalog::load(&catalog().join("benchmarks.yaml")).unwrap();
    assert_eq!(catalog.definition.defaults.protocol.reset, None);
    assert_eq!(catalog.definition.scenarios.len(), 82);
    let plan = catalog
        .plan_in("tiny-read", &GqtEnvironment::embedded(s3_backend()))
        .unwrap();
    assert_eq!(
        plan.definition.protocol.reset,
        crate::case::ResetMode::Clone
    );
    assert_eq!(plan.definition.environment.backend, s3_backend());
    let local = catalog.plan("tiny-read").unwrap();
    assert_eq!(
        local.definition.environment,
        crate::catalog::local_environment()
    );
    assert_ne!(
        local.definition.protocol.reset,
        crate::case::ResetMode::Clone
    );
}

/// `p` with the run's page-cache treatment replaced, its identity recomputed.
fn with_page_cache(p: &PlannedGqt, page_cache: PageCacheTreatment) -> Result<PlannedGqt, String> {
    let mut changed = p.clone();
    changed.definition.environment.page_cache = page_cache;
    changed.cache_condition = crate::gqt_case::admit_point_queries(
        &changed.queries.parse().unwrap(),
        &changed.definition.workload.measured_step,
        changed.definition.environment.target,
        page_cache,
        changed.definition.protocol.reset,
    )?;
    changed.case_digest = crate::model::typed_sha256(&changed.definition).unwrap();
    changed.planned_sha256 = changed.planned_hash().unwrap();
    Ok(changed)
}

#[test]
fn page_cache_cold_is_a_point_of_its_own_on_a_process_cold_local_scenario() {
    use crate::case::{Backend, LocalFilesystem, LocalStorageClass, PageCacheCondition, ResetMode};
    use crate::record::{MeasurementAbsenceReasonV1, MeasurementPresenceV1};

    let p = plan("tiny-read");
    assert_eq!(
        p.definition.environment.page_cache,
        PageCacheTreatment::Uncontrolled
    );
    assert_eq!(
        p.cache_condition.page_cache,
        PageCacheCondition::Uncontrolled
    );
    let serialized = serde_json::to_value(&p.definition.environment).unwrap();
    assert!(
        serialized.get("page_cache").is_none(),
        "an uncontrolled page cache is not written, so no earlier identity moved: {serialized}"
    );

    let cold = with_page_cache(&p, PageCacheTreatment::Evicted).unwrap();
    cold.revalidate().unwrap();
    assert_eq!(cold.cache_condition.page_cache, PageCacheCondition::Evicted);
    assert_eq!(
        serde_json::to_value(&cold.definition.environment).unwrap()["page_cache"],
        "evicted"
    );
    let bound = cold
        .bind(
            &"a".repeat(64),
            crate::dataset_identity::DATASET_LOGICAL_ALGORITHM,
        )
        .unwrap();
    assert_ne!(
        bound.point_id,
        point_id(&p),
        "the treatment is in the point"
    );
    assert!(
        bound.point_name.starts_with("gqt-page-cache-cold-"),
        "{}",
        bound.point_name
    );
    assert_eq!(
        crate::gqt_record::layer_presence(&bound.identity).page_cache_eviction,
        MeasurementPresenceV1::Observed
    );
    let plain = p
        .bind(
            &"a".repeat(64),
            crate::dataset_identity::DATASET_LOGICAL_ALGORITHM,
        )
        .unwrap();
    assert_eq!(
        crate::gqt_record::layer_presence(&plain.identity).page_cache_eviction,
        MeasurementPresenceV1::Absent {
            reason: MeasurementAbsenceReasonV1::PageCacheEvictionNotRequested
        }
    );

    let xfs = Backend::LocalFs {
        filesystem: LocalFilesystem::Xfs,
        storage_class: LocalStorageClass::NvmeSsd,
    };
    for (backend, reset) in [
        (xfs.clone(), ResetMode::PlainCopy),
        (xfs, ResetMode::Clone),
        (apfs_backend(), ResetMode::Clone),
    ] {
        let cold = with_page_cache(
            &with_reset(&p, backend.clone(), reset),
            PageCacheTreatment::Evicted,
        )
        .unwrap();
        cold.revalidate()
            .unwrap_or_else(|error| panic!("{backend:?} under {reset:?}: {error}"));
        assert_eq!(cold.cache_condition.page_cache, PageCacheCondition::Evicted);
    }

    let mut forged = bound.identity.clone();
    forged.environment.page_cache = PageCacheTreatment::Uncontrolled;
    assert!(
        validate_point_spec(&forged)
            .unwrap_err()
            .contains("page-cache-cold"),
        "an evicted condition names the run that asked for it"
    );
    let mut forged = plain.identity.clone();
    forged.environment.page_cache = PageCacheTreatment::Evicted;
    assert!(
        validate_point_spec(&forged)
            .unwrap_err()
            .contains("page-cache-cold"),
        "a run that asked for the eviction names an evicted condition"
    );
}

#[test]
fn page_cache_cold_refuses_a_warm_program_an_s3_store_and_a_server() {
    use crate::case::ResetMode;
    use crate::record::page_cache_eviction_not_requested;

    let warm = plan("e2e-query-scan");
    assert!(warm.cache_condition.iterations > 0);
    let refused = with_page_cache(&warm, PageCacheTreatment::Evicted).unwrap_err();
    assert!(refused.contains("process-cold point"), "{refused}");

    let s3 = with_reset(&plan("tiny-read"), s3_backend(), ResetMode::Clone);
    let refused = with_page_cache(&s3, PageCacheTreatment::Evicted)
        .unwrap()
        .revalidate()
        .unwrap_err();
    assert!(refused.contains("local store"), "{refused}");
    assert_eq!(
        crate::gqt_record::layer_presence(
            &s3.bind(
                &"a".repeat(64),
                crate::dataset_identity::DATASET_LOGICAL_ALGORITHM
            )
            .unwrap()
            .identity
        )
        .page_cache_eviction,
        page_cache_eviction_not_requested(),
        "an S3 point never asks, so its record is written as it was before the treatment"
    );

    let mut served =
        crate::catalog::served_environment(apfs_backend(), crate::case::NetworkPosition::SameHost);
    let served_identity = GqtPointIdentityV1 {
        environment: served.clone(),
        ..plan("tiny-read")
            .bind(
                &"a".repeat(64),
                crate::dataset_identity::DATASET_LOGICAL_ALGORITHM,
            )
            .unwrap()
            .identity
    };
    assert_eq!(
        crate::gqt_record::layer_presence(&served_identity).page_cache_eviction,
        page_cache_eviction_not_requested(),
        "a server point never asks, so its record is written as it was before the treatment"
    );
    served.page_cache = PageCacheTreatment::Evicted;
    let refused = format!(
        "{:?}",
        crate::catalog::Catalog::load(&catalog().join("benchmarks.yaml"))
            .unwrap()
            .plan_in("tiny-read", &served)
            .map(|_| ())
            .unwrap_err()
    );
    assert!(refused.contains("read by the server"), "{refused}");
}

#[test]
fn page_cache_cold_runs_only_where_the_platform_evicts() {
    let cold = with_page_cache(&plan("tiny-read"), PageCacheTreatment::Evicted).unwrap();
    let options = crate::gqt_runner::RunOptions::default();
    crate::gqt_runner::validate_run_options(&plan("tiny-read"), &options).unwrap();
    let outcome = crate::gqt_runner::validate_run_options(&cold, &options);
    if cfg!(target_os = "linux") {
        outcome.unwrap();
    } else {
        let refused = outcome.unwrap_err();
        assert!(
            refused.message.contains("--page-cache-cold") && refused.message.contains("Linux"),
            "{}",
            refused.message
        );
    }
}

#[tokio::test]
async fn page_cache_cold_records_carry_the_witness_on_every_sample() {
    use crate::case::PageCacheCondition;
    use crate::gqt_runner::PageCacheWitnessV1;
    use crate::record::MeasurementPresenceV1;

    let plain = authority_fixture().await;
    let value = serde_json::to_value(&plain).unwrap();
    assert!(
        value["measurements"]["layer_presence"]
            .get("page_cache_eviction")
            .is_none(),
        "a record without the treatment serializes as before"
    );
    assert!(
        value["run"]["run_spec"]["environment"]
            .get("page_cache")
            .is_none()
    );

    let witness = PageCacheWitnessV1 {
        resident_before_bytes: 1 << 30,
        resident_after_bytes: 0,
        files: 12,
        bytes: 1 << 30,
    };
    let mut cold = plain.clone();
    cold.run.run_spec.environment.page_cache = PageCacheTreatment::Evicted;
    cold.run.run_spec.cache_condition.page_cache = PageCacheCondition::Evicted;
    cold.measurements.layer_presence = crate::gqt_record::layer_presence(&cold.run.run_spec);
    for sample in &mut cold.measurements.raw_samples {
        sample.page_cache = Some(witness);
    }
    rehash_record(&mut cold);
    crate::gqt_record::validate(&cold).unwrap();
    assert!(cold.run.point_name.starts_with("gqt-page-cache-cold-"));
    let value = serde_json::to_value(&cold).unwrap();
    assert_eq!(
        value["measurements"]["layer_presence"]["page_cache_eviction"]["status"],
        "observed"
    );
    assert_eq!(
        value["measurements"]["raw_samples"][0]["page_cache"]["resident_before_bytes"],
        1u64 << 30
    );
    assert_eq!(
        value["measurements"]["raw_samples"][0]["page_cache"]["resident_after_bytes"],
        0
    );
    let bytes = crate::gqt_record::canonical_bytes(&cold).unwrap();
    assert_eq!(
        crate::gqt_record::parse(&bytes).unwrap(),
        crate::gqt_record::AnyRunRecordV1::Gqt(Box::new(cold.clone()))
    );

    let mutations: &[fn(&mut crate::gqt_record::GqtRunRecordV1)] = &[
        |r| r.measurements.raw_samples[0].page_cache = None,
        |r| {
            r.measurements.raw_samples[0]
                .page_cache
                .as_mut()
                .unwrap()
                .resident_after_bytes = 4096
        },
        |r| {
            r.measurements.raw_samples[0]
                .page_cache
                .as_mut()
                .unwrap()
                .files = 0
        },
        |r| {
            r.measurements.raw_samples[0].page_cache = Some(PageCacheWitnessV1 {
                resident_before_bytes: 0,
                resident_after_bytes: 0,
                files: 0,
                bytes: 0,
            })
        },
        |r| {
            r.measurements.layer_presence.page_cache_eviction =
                crate::record::page_cache_eviction_not_requested()
        },
        |r| {
            r.measurements.layer_presence.page_cache_eviction =
                MeasurementPresenceV1::NotApplicable {
                    reason:
                        crate::record::MeasurementAbsenceReasonV1::PageCacheEvictionNotRequested,
                }
        },
    ];
    for mutate in mutations {
        let mut invalid = cold.clone();
        mutate(&mut invalid);
        assert!(crate::gqt_record::validate(&invalid).is_err());
    }
    let mut smuggled = plain.clone();
    smuggled.measurements.raw_samples[0].page_cache = Some(witness);
    assert!(
        crate::gqt_record::validate(&smuggled).is_err(),
        "a witness on an uncontrolled point is refused"
    );
}

#[test]
fn content_identity_excludes_authored_locations_and_selectors() {
    let p = plan("tiny-read");
    let mut moved = p.clone();
    moved.definition.id = "renamed-case".into();
    moved.definition.workload.queries = "elsewhere/query.gqt".into();
    moved.definition.fixture = GqtFixture::Dataset {
        path: "elsewhere/dataset.gqt".into(),
    };
    if let DatasetRecipe::Gqt { source } = &mut moved.dataset {
        source.stem = "renamed_dataset".into()
    }
    moved.queries.stem = "renamed_queries".into();
    moved.case_digest = crate::model::typed_sha256(&moved.definition).unwrap();
    moved.revalidate().unwrap();
    assert_eq!(
        p.bind(
            &"a".repeat(64),
            crate::dataset_identity::DATASET_LOGICAL_ALGORITHM
        )
        .unwrap()
        .point_id,
        moved
            .bind(
                &"a".repeat(64),
                crate::dataset_identity::DATASET_LOGICAL_ALGORITHM
            )
            .unwrap()
            .point_id
    );
    assert_ne!(
        p.bind(
            &"a".repeat(64),
            crate::dataset_identity::DATASET_LOGICAL_ALGORITHM
        )
        .unwrap()
        .point_id,
        p.bind(
            &"b".repeat(64),
            crate::dataset_identity::DATASET_LOGICAL_ALGORITHM
        )
        .unwrap()
        .point_id
    );
}
#[test]
fn selected_echo_loop_write_prefix_and_implicit_suffix_refuse() {
    let p = plan("tiny-read");
    let c = p.queries.parse().unwrap();
    let mut changed = p.definition.workload.measured_step.clone();
    changed.text.push_str(" changed");
    assert!(admit_queries(&c, &changed).is_err());
    let header = p.queries.text.split("--- query").next().unwrap();
    let implicit = format!(
        "{header}{}\n--- expect unordered\n{{\"key\":\"a\",\"val\":1}}\n{{\"key\":\"b\",\"val\":2}}\n--- expect shape\nkey: String\nval: I64\n\n--- restart\n",
        p.definition.workload.measured_step.text
    );
    let c = omnigraph_gqt_core::parse_case("implicit_suffix", &implicit).unwrap();
    assert!(admit_queries(&c, &p.definition.workload.measured_step).is_err());
    let first = p.queries.text.find("--- query").unwrap();
    let second = p.queries.text[first + 3..].find("--- query").unwrap() + first + 3;
    let looped = format!(
        "{}--- loop $i 0 2\n{}--- endloop\n{}",
        &p.queries.text[..first],
        &p.queries.text[first..second],
        &p.queries.text[second..]
    );
    let c = omnigraph_gqt_core::parse_case("selected_loop", &looped).unwrap();
    assert!(admit_queries(&c, &p.definition.workload.measured_step).is_err());
    let mut written = p.queries.text.clone();
    written.insert_str(
        first,
        "--- mutate\nbranch create \"child\" from main\n--- expect ok\n",
    );
    let c = omnigraph_gqt_core::parse_case("write_prefix", &written).unwrap();
    let mut selection = p.definition.workload.measured_step.clone();
    selection.ordinal = 2;
    assert!(admit_queries(&c, &selection).is_err());
    let dst = p.queries.text.replace(
        "target: omnigraph-engine",
        "target: omnigraph-engine-dst\n    seeds: [1]",
    );
    let c = omnigraph_gqt_core::parse_case("dst_only", &dst).unwrap();
    assert!(admit_queries(&c, &p.definition.workload.measured_step).is_err());
}
/// A workload file runs on the bench's store, so the pin's claim of `main`
/// would stay there.
#[test]
fn writer_pin_is_refused_on_a_workload_file() {
    let p = plan("tiny-read");
    let held = p
        .queries
        .text
        .replacen("# issue: none\n", "# issue: none\n# writer: held\n", 1);
    let c = omnigraph_gqt_core::parse_case("held_workload", &held).unwrap();
    let refused = admit_queries(&c, &p.definition.workload.measured_step)
        .err()
        .unwrap_or_default();
    assert!(refused.contains("`# writer: held` cannot"), "{refused}");
}
#[tokio::test]
async fn selected_read_restart_mutation_branch_and_single_load_use_engine_receipts() {
    for name in [
        "tiny-read",
        "tiny-restart",
        "tiny-post-reopen",
        "tiny-mutate",
        "tiny-mutate-unattached",
        "tiny-branch",
        "tiny-load",
        "tiny-optimize",
        "tiny-read-optimized",
    ] {
        let p = plan(name);
        let (sample, _) = run_sample(&p)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(
            sample
                .steps
                .iter()
                .filter(|s| s.ordinal == p.definition.workload.measured_step.ordinal)
                .count(),
            1
        );
        assert!(sample.verification.following_assertions > 0);
        assert!(sample.merge.is_none());
    }
}
/// The two tiny fixtures differ by the `--- optimize` line and hash apart; in
/// a workload the step is a write, refused as a prefix and admitted as the
/// measured step, and no verification on its own.
#[test]
fn optimize_is_in_the_recipe_identity_and_a_write_in_a_workload() {
    let loaded = plan("tiny-read");
    let optimized = plan("tiny-read-optimized");
    assert_ne!(loaded.recipe_sha256, optimized.recipe_sha256);
    assert_ne!(loaded.planned_sha256, optimized.planned_sha256);
    let selected = plan("tiny-optimize");
    assert_eq!(
        selected.definition.workload.measured_step.text.trim(),
        "--- optimize"
    );
    let c = selected.queries.parse().unwrap();
    assert_eq!(c.steps()[0].kind, StepKind::Optimize);
    let mut later = selected.definition.workload.measured_step.clone();
    later.ordinal = 2;
    later.text = loaded.definition.workload.measured_step.text.clone();
    let refused = admit_queries(&c, &later).unwrap_err();
    assert!(
        refused.contains("writes before the measured step are forbidden"),
        "{refused}"
    );
    assert!(!explicit_verification(StepKind::Optimize));
    let omnigraph_gqt_core::Item::Step(step) = &c.items[0] else {
        panic!("the workload's first item is its optimize step");
    };
    assert!(
        served_step_refusal(step, 1)
            .unwrap()
            .contains("a fixture of its own")
    );
}
/// A fixture's `load csv` steps read under a policy the build installs: a
/// `--- csv` section written beside the build, a `file://` source, and a second
/// one after a `--- restart` that reopens with the same policy; all three load.
#[tokio::test]
async fn an_authored_fixture_loads_its_csv_sections_and_uri_sources() {
    let directory = tempfile::tempdir().unwrap();
    let entry = directory.path().canonicalize().unwrap();
    let sources = entry.join("sources");
    std::fs::create_dir(&sources).unwrap();
    std::fs::write(sources.join("more.csv"), "key,val\nc,3\n").unwrap();
    std::fs::write(sources.join("after.csv"), "key,val\nd,4\n").unwrap();
    let fixture = format!(
        "# issue: none\n# notes: Seed rows, a section, a file source and a second one after a restart.\n\n\
         --- runner\ntimeout_ms: 60000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n\
         --- schema\nnode Item {{ key: String @key val: I64 }}\n\n\
         --- seed\n{{\"type\":\"Item\",\"data\":{{\"key\":\"a\",\"val\":1}}}}\n\n\
         --- csv people.csv\nkey,val\nb,2\n\n\
         --- mutate\nload csv \"people.csv\" into node:Item mode insert header\n--- expect ok\n\n\
         --- mutate\nload csv \"file://{sources}/more.csv\" into node:Item mode insert header\n--- expect ok\n\n\
         --- restart\n\n\
         --- mutate\nload csv \"file://{sources}/after.csv\" into node:Item mode insert header\n--- expect ok\n",
        sources = sources.display()
    );
    let fixture_path = entry.join("fixture.gqt");
    std::fs::write(&fixture_path, fixture).unwrap();
    let plan = DatasetBuildPlan {
        dataset: DatasetRecipe::Gqt {
            source: read_source(&fixture_path).unwrap(),
        },
        index_queries: None,
        recipe_sha256: "0".repeat(64),
        environment: recorded_environment(),
        reset: crate::case::ResetMode::LocalClonefile,
        needs_indices: false,
    };
    let active = entry.join("active");
    let scratch = entry.join("scratch");
    std::fs::create_dir(&scratch).unwrap();
    let (logical, _) =
        crate::dataset_worker::build_dataset(&plan, active.to_str().unwrap(), &scratch, None)
            .await
            .unwrap();
    assert!(
        scratch.join("people.csv").is_file(),
        "the section is written beside the build"
    );
    let main = logical
        .branches
        .iter()
        .find(|branch| branch.name == "main")
        .unwrap();
    let items = main
        .node_tables
        .iter()
        .find(|table| table.name == "Item")
        .unwrap();
    assert_eq!(items.rows, 4, "{logical:?}");
}
/// `repetitions` of `plan` on `kind` as the run loop prepares them: a
/// restored route gets a verified copy of the frozen template, read-through
/// an empty `active`. The template's bytes are checked after each one.
async fn run_on_route(
    plan: &PlannedGqt,
    kind: LocalRouteKind,
    repetitions: u32,
) -> Vec<GqtRepObservation> {
    let limits = crate::reset::TraversalLimits::default();
    let directory = tempfile::tempdir().unwrap();
    let entry = directory.path().canonicalize().unwrap();
    let active = entry.join("active");
    let scratch = entry.join("scratch");
    std::fs::create_dir(&scratch).unwrap();
    let (logical, _) = crate::dataset_worker::build_dataset(
        &plan.dataset_build_plan().unwrap(),
        active.to_str().unwrap(),
        &scratch,
        None,
    )
    .await
    .unwrap();
    let template =
        crate::reset::freeze_plain_copy_template(&active, &entry.join("root"), limits).unwrap();
    std::fs::remove_dir_all(&active).unwrap();
    let physical = template.physical_digest().clone();
    let route = kind.over(template.template_root());
    let bound = plan
        .bind(&logical.logical_content_sha256, &logical.algorithm)
        .unwrap();
    let mut samples = Vec::new();
    for repetition in 1..=repetitions {
        let metadata = match kind {
            LocalRouteKind::ReadThrough => {
                std::fs::create_dir(&active).unwrap();
                crate::reset::digest_metadata_tree(&active, limits).unwrap()
            }
            LocalRouteKind::Direct | LocalRouteKind::ObjectStore => {
                template.restore_active().unwrap().metadata_digest().clone()
            }
        };
        let context = format!("{} on {} #{repetition}", plan.definition.id, kind.name());
        let sample = execute_gqt_rep_signaled(
            repetition,
            &active,
            &route,
            &physical,
            &metadata,
            &bound,
            &mut Signals::default(),
        )
        .await
        .unwrap_or_else(|error| panic!("{context}: {error}"));
        validate_sample(
            &sample,
            &bound,
            repetition,
            &crate::gqt_protocol::PreparationProofV2::Embedded {
                physical_digest: physical.clone(),
                metadata_digest: metadata,
            },
            sample.elapsed_us,
            false,
        )
        .unwrap_or_else(|error| panic!("{context}: {error}"));
        assert_eq!(sample.outcome, "expectations-passed", "{context}");
        assert!(sample.verification.selected_assertion_passed, "{context}");
        crate::reset::verify_physical_tree(template.template_root(), &physical, limits)
            .unwrap_or_else(|error| panic!("{context}: the template's bytes changed: {error}"));
        std::fs::remove_dir_all(&active).unwrap();
        samples.push(sample);
    }
    samples
}

/// A scenario answers alike on the three routes to a local root, and the
/// read-through route asks storage for what the object-store route asks,
/// repetition after repetition over one template.
async fn routes_agree(name: &str) {
    let p = plan(name);
    let direct = run_on_route(&p, LocalRouteKind::Direct, 1).await;
    let object_store = run_on_route(&p, LocalRouteKind::ObjectStore, 1).await;
    let read_through = run_on_route(&p, LocalRouteKind::ReadThrough, 2).await;
    for (route, sample) in [
        ("direct", &direct[0]),
        ("object-store", &object_store[0]),
        ("read-through", &read_through[0]),
        ("read-through, second repetition", &read_through[1]),
    ] {
        eprintln!(
            "{name} on {route}: {} us, lance {:?}, control {:?}",
            sample.elapsed_us, sample.logical_store_calls, sample.control_store_calls
        );
        assert_eq!(
            sample.verification, direct[0].verification,
            "{name} on {route}"
        );
    }
    assert_eq!(
        direct[0].control_store_calls, object_store[0].control_store_calls,
        "{name}: control calls, direct against object-store"
    );
    for sample in &read_through {
        assert_eq!(
            sample.control_store_calls, object_store[0].control_store_calls,
            "{name}: control calls, read-through against object-store"
        );
        assert_eq!(
            sample.logical_store_calls, object_store[0].logical_store_calls,
            "{name}: Lance calls, read-through against object-store"
        );
    }
}

#[tokio::test]
async fn local_routes_agree_on_reads_and_reopens() {
    for name in ["tiny-read", "tiny-restart", "tiny-post-reopen"] {
        routes_agree(name).await;
    }
}

#[tokio::test]
async fn local_routes_agree_on_published_writes() {
    for name in ["tiny-mutate", "tiny-branch", "tiny-load"] {
        routes_agree(name).await;
    }
}

#[tokio::test]
async fn local_routes_agree_on_a_merge() {
    routes_agree("e2e-merge-all-changed").await;
}

#[tokio::test]
async fn local_routes_agree_on_a_branch_delete() {
    routes_agree("e2e-branch-delete").await;
}

#[tokio::test]
async fn local_routes_agree_on_a_write_over_a_long_history() {
    routes_agree("very-long-history-32-write").await;
}

#[tokio::test]
async fn local_routes_agree_on_writes_to_several_branches() {
    routes_agree("identity-lifecycle").await;
}

async fn bounded_scenario(name: &str) -> crate::dataset_identity::DatasetLogicalV1 {
    let p = plan(name);
    let (sample, _, logical) = run_sample_with_logical(&p)
        .await
        .unwrap_or_else(|e| panic!("{name}: {e}"));
    assert!(sample.verification.following_assertions > 0, "{name}");
    let main = logical.branches.iter().find(|b| b.name == "main").unwrap();
    if name.starts_with("very-long-history-32-") {
        assert_eq!(main.history_commits, 34, "{name}");
    }
    if name == "unattached-chain-32-write" {
        assert_eq!(
            main.history_commits, 2,
            "{name}: the chain never publishes on main"
        );
    }
    logical
}

scenario_tests!(
    bounded_scenario,
    BOUNDED_SCENARIO_TESTS,
    [
        bounded_very_long_history_32_read => "very-long-history-32-read",
        bounded_very_long_history_32_write => "very-long-history-32-write",
        bounded_very_long_history_32_reopen => "very-long-history-32-reopen",
        bounded_hot_table_idle_base => "hot-table-idle-base",
        bounded_hot_table_idle_tables_4 => "hot-table-idle-tables-4",
        bounded_hot_table_idle_branches_4 => "hot-table-idle-branches-4",
        bounded_hot_table_idle_branches_4_aged => "hot-table-idle-branches-4-aged",
        bounded_parallel_tables_1 => "parallel-tables-1",
        bounded_parallel_tables_2 => "parallel-tables-2",
        bounded_parallel_tables_4 => "parallel-tables-4",
        bounded_identity_lifecycle => "identity-lifecycle",
        bounded_repeated_deletion_recreation_rows => "repeated-deletion-recreation-rows",
        bounded_repeated_deletion_recreation_branches => "repeated-deletion-recreation-branches",
        bounded_threshold_crossings_before => "threshold-crossings-before",
        bounded_threshold_crossings_at => "threshold-crossings-at",
        bounded_threshold_crossings_after => "threshold-crossings-after",
        bounded_threshold_crossings_production_control => "threshold-crossings-production-control",
        bounded_very_long_history_32_write_unattached => "very-long-history-32-write-unattached",
        bounded_unattached_chain_32_write => "unattached-chain-32-write",
    ]
);

/// Equal current content across three different histories is one claim, so
/// the three `equal-current-*` scenarios stay in one test.
#[tokio::test]
async fn bounded_equal_current_histories_share_content_identity() {
    assert!(
        BOUNDED_SCENARIO_TESTS
            .iter()
            .all(|name| !name.starts_with("equal-current-")),
        "an equal-current scenario outside this test loses its cross-history claim"
    );
    let mut equal_current = Vec::new();
    for name in [
        "equal-current-narrow-one-batch",
        "equal-current-wide-one-batch",
        "equal-current-wide-four-batches",
    ] {
        let logical = bounded_scenario(name).await;
        let main = logical.branches.iter().find(|b| b.name == "main").unwrap();
        equal_current.push((name, main.clone()));
    }
    assert_eq!(equal_current.len(), 3);
    let narrow = &equal_current[0].1;
    let wide = &equal_current[1].1;
    let batched = &equal_current[2].1;
    assert_eq!(narrow.content_sha256, wide.content_sha256);
    assert_eq!(narrow.content_sha256, batched.content_sha256);
    assert_eq!(narrow.schema_sha256, batched.schema_sha256);
    assert_eq!(narrow.history_commits, 18);
    assert_eq!(wide.history_commits, 18);
    assert_eq!(batched.history_commits, 66);
    assert_ne!(narrow.lineage_sha256, batched.lineage_sha256);
}
#[tokio::test]
async fn dataset_seed_indices_precede_updates_and_deletes() {
    for name in [
        "nearest-ranks-updated-embedding",
        "nearest-skips-deleted-rows-and-fills-limit",
    ] {
        let p = plan(name);
        assert!(p.needs_indices);
        assert!(!match &p.dataset {
            DatasetRecipe::Gqt { source } => source.parse().unwrap().needs_indices,
            _ => unreachable!(),
        });
        run_sample(&p)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
    }
}
#[tokio::test]
async fn post_settled_assertion_failure_retains_rejected_evidence() {
    let mut p = plan("tiny-mutate");
    p.queries.text = p.queries.text.replace("\"val\":3", "\"val\":999");
    p.queries.sha256 = sha256_bytes(p.queries.text.as_bytes());
    p.planned_sha256 = p.planned_hash().unwrap();
    let e = run_sample(&p).await.unwrap_err();
    assert_eq!(e.code, "gqt_verification_failed");
    let sample = e.context.gqt_settled_sample.unwrap();
    assert_eq!(sample.outcome, "verification-failed");
    assert!(sample.verification.selected_assertion_passed);
    assert_eq!(sample.steps.iter().filter(|s| s.ordinal == 1).count(), 1);
}
#[tokio::test]
async fn empty_seed_and_unwritten_child_have_reproducible_dataset_identity() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("empty_dataset.gqt");
    std::fs::write(&source,"# issue: none\n# notes: Empty data with a lazy branch.\n--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n--- schema\nnode Item { key: String @key val: I64 }\n--- seed\n--- mutate\nbranch create \"child\" from main\n--- expect ok\n").unwrap();
    let dataset = dataset_file(
        &source,
        None,
        apfs_backend(),
        crate::case::ResetMode::LocalClonefile,
    )
    .unwrap();
    let mut identities = Vec::new();
    for index in 0..2 {
        let active = directory.path().join(format!("active{index}"));
        let scratch = directory.path().join(format!("scratch{index}"));
        std::fs::create_dir(&scratch).unwrap();
        let (logical, _) = crate::dataset_worker::build_dataset(
            &dataset,
            active.to_str().unwrap(),
            &scratch,
            None,
        )
        .await
        .unwrap();
        crate::dataset_identity::validate(&logical, None).unwrap();
        assert_eq!(logical.branches.len(), 2);
        assert!(logical.branches.iter().all(|b| b.node_tables[0].rows == 0));
        identities.push(logical.logical_content_sha256)
    }
    assert_eq!(identities[0], identities[1]);
}
#[test]
fn request_budget_and_projection_budget_are_admitted_before_io() {
    let mut p = plan("tiny-read");
    p.definition.workload.measured_step.text = "x".repeat(16 * 1024 + 1);
    assert!(validate_definition(&p.definition).is_err());
    let p = plan("tiny-read");
    let b = p
        .bind(
            &"a".repeat(64),
            crate::dataset_identity::DATASET_LOGICAL_ALGORITHM,
        )
        .unwrap();
    assert!(serde_json::to_vec(&b).unwrap().len() < 512 * 1024);
}

pub(crate) async fn authority_fixture() -> crate::gqt_record::GqtRunRecordV1 {
    let record = authority_record(plan("tiny-read")).await;
    crate::gqt_record::validate(&record).unwrap();
    record
}

/// One repetition of `plan` on a fresh dataset with fixed test machine and build evidence.
async fn authority_record(plan: PlannedGqt) -> crate::gqt_record::GqtRunRecordV1 {
    use crate::gqt_record::{GqtMeasurementsV1, GqtRunIdentityV1, GqtRunRecordV1};
    use crate::record::{
        AcquisitionStatusV1, AcquisitionV1, EvidenceStrengthV1, WallClockSummaryV1,
    };
    let directory = tempfile::tempdir().unwrap();
    let active = directory.path().join("active");
    let scratch = directory.path().join("scratch");
    std::fs::create_dir(&scratch).unwrap();
    let (summary, registered_source_identity) = crate::dataset_worker::build_dataset(
        &plan.dataset_build_plan().unwrap(),
        active.to_str().unwrap(),
        &scratch,
        None,
    )
    .await
    .unwrap();
    let physical =
        crate::reset::digest_physical_tree(&active, crate::reset::TraversalLimits::default())
            .unwrap();
    let template_metadata =
        crate::reset::digest_metadata_tree(&active, crate::reset::TraversalLimits::default())
            .unwrap();
    let bound = plan
        .bind(&summary.logical_content_sha256, &summary.algorithm)
        .unwrap();
    let mut sample = execute_gqt_rep_signaled(
        1,
        &active,
        &LocalRoute::Direct,
        &physical,
        &template_metadata,
        &bound,
        &mut Signals::default(),
    )
    .await
    .unwrap();
    sample.peak_rss_bytes = Some(1024);
    let invocation = crate::record::tests::invocation(b'A');
    let elapsed = sample.elapsed_us;
    GqtRunRecordV1 {
        format_version: 1,
        invocation,
        run: GqtRunIdentityV1 {
            point_identity_version: 1,
            point_id: bound.point_id,
            point_name: bound.point_name,
            case_id: plan.definition.id.clone(),
            case_digest: plan.case_digest.clone(),
            run_spec: bound.identity.clone(),
        },
        sut: crate::gqt_record::GqtSutIdentityV1::Embedded(Box::new(crate::record::tests::sut())),
        machine: Some(crate::record::tests::machine()),
        backend: Some(crate::record::tests::backend()),
        fixture: Some(crate::dataset_cache::DatasetManifestV1 {
            format_version: 1,
            key: "a".repeat(64),
            recipe_sha256: plan.recipe_sha256,
            engine_digest: crate::dataset_cache::GQT_ENGINE_DIGEST.into(),
            needs_indices: plan.needs_indices,
            reset: plan.definition.protocol.reset,
            handoff: crate::dataset_worker::FixtureBuildHandoff {
                summary,
                registered_source_identity,
                physical,
                template_metadata,
            },
        }),
        dataset_cache_hit: Some(true),
        base: None,
        acquisition: AcquisitionV1 {
            status: AcquisitionStatusV1::Complete,
            requested_repetitions: 1,
            observed_repetitions: 1,
            terminal: None,
        },
        measurements: GqtMeasurementsV1 {
            wall_clock: WallClockSummaryV1 {
                min_us: elapsed,
                p50_us: elapsed,
                max_us: elapsed,
                p95_us: None,
                p95_supported: false,
                evidence: EvidenceStrengthV1::Directional,
            },
            raw_samples: vec![sample],
            layer_presence: crate::gqt_record::layer_presence(&bound.identity),
            claim_policy: crate::record::ClaimPolicyV1 {
                floor_multiplier_millis: crate::record::DEFAULT_FLOOR_MULTIPLIER_MILLIS,
            },
        },
    }
}
fn rehash_record(record: &mut crate::gqt_record::GqtRunRecordV1) {
    record.run.point_id = crate::model::typed_sha256(&record.run.run_spec).unwrap();
    record.run.point_name = format!(
        "gqt-{}-{}",
        record.run.run_spec.cache_condition.display_label(),
        &record.run.point_id[..12]
    );
}
#[tokio::test]
async fn gqt_authority_refuses_invalid_machine_counters_dataset_and_treatment() {
    let record = authority_fixture().await;
    let mutations: &[fn(&mut crate::gqt_record::GqtRunRecordV1)] = &[
        |r| r.machine.as_mut().unwrap().logical_cores = 0,
        |r| r.measurements.raw_samples[0].peak_rss_bytes = None,
        |r| {
            r.measurements.layer_presence.physical.counts =
                crate::record::MeasurementPresenceV1::Observed
        },
        |r| r.measurements.claim_policy.floor_multiplier_millis -= 1,
        |r| r.measurements.wall_clock.min_us += 1,
        |r| {
            let calls = r.measurements.raw_samples[0]
                .control_store_calls
                .as_mut()
                .unwrap();
            calls.read_text = u64::MAX;
            calls.read_text_if_exists = 1;
        },
        |r| {
            r.measurements.raw_samples[0]
                .logical_store_calls
                .as_mut()
                .unwrap()
                .manifest
                .get = u64::MAX;
            r.measurements.raw_samples[0]
                .logical_store_calls
                .as_mut()
                .unwrap()
                .table
                .get = 1;
        },
        |r| {
            r.measurements.raw_samples[0]
                .control_store_calls
                .as_mut()
                .unwrap()
                .write_text = 1;
            r.measurements.raw_samples[0]
                .control_store_calls
                .as_mut()
                .unwrap()
                .mutation_calls = 0;
        },
        |r| r.fixture.as_mut().unwrap().handoff.summary.branches.clear(),
        |r| r.fixture.as_mut().unwrap().handoff.summary.algorithm = "unknown".into(),
        |r| r.fixture.as_mut().unwrap().handoff.template_metadata.files += 1,
        |r| r.run.run_spec.protocol.deadline_seconds = Some(0),
        |r| {
            r.run.run_spec.measured_step.text =
                r.run
                    .run_spec
                    .measured_step
                    .text
                    .replacen("--- query", "--- queryjunk", 1)
        },
        |r| r.run.run_spec.measured_step.text = "--- load invalid\ninvalid: recipe".into(),
        |r| r.run.run_spec.cache_condition.iterations = 1,
        |r| {
            r.measurements.raw_samples[0].steps[0].kind =
                crate::gqt_runner::GqtOperationKind::Mutate
        },
        |r| r.measurements.raw_samples[0].outcome = "verification-failed".into(),
    ];
    for mutate in mutations {
        let mut changed = record.clone();
        mutate(&mut changed);
        rehash_record(&mut changed);
        assert!(crate::gqt_record::validate(&changed).is_err());
    }
    let mut censored = record.clone();
    censored.acquisition.requested_repetitions = 2;
    censored.acquisition.status = crate::record::AcquisitionStatusV1::Censored;
    censored.acquisition.terminal = Some(crate::record::AcquisitionTerminalV1 {
        failed_repetition: 1,
        stage: crate::record::AcquisitionTerminalStageV1::Runner,
        code: "gqt_verification_failed".into(),
    });
    crate::gqt_record::validate(&censored).unwrap();
    assert!(!censored.claim_eligible());
    censored
        .acquisition
        .terminal
        .as_mut()
        .unwrap()
        .failed_repetition = 2;
    assert!(crate::gqt_record::validate(&censored).is_err());
}
#[tokio::test]
async fn archive_rebuilds_and_queries_distinct_gqt_points() {
    let directory = tempfile::tempdir().unwrap();
    let archive = directory.path().join("archive");
    let projection = directory.path().join("projection");
    crate::archive::preflight_archive_publication(&archive).unwrap();
    let mut other = authority_record(plan("e2e-query-scan")).await;
    other.invocation = crate::record::tests::invocation(b'D');
    let gqt = authority_fixture().await;
    let canonical = crate::gqt_record::canonical_bytes(&gqt).unwrap();
    assert_eq!(
        crate::gqt_record::parse(&canonical).unwrap(),
        crate::gqt_record::AnyRunRecordV1::Gqt(Box::new(gqt.clone()))
    );
    crate::archive::publish_record(&archive, &other).unwrap();
    let receipt = crate::archive::publish_record(&archive, &gqt).unwrap();
    let built = crate::projection::rebuild_projection(&archive, &projection)
        .await
        .unwrap();
    assert_eq!(built.record_count, 2);
    assert_eq!(built.point_count, 2);
    let points = crate::projection::list_points_page(&projection, 10, None)
        .await
        .unwrap();
    assert_eq!(points.rows.len(), 2);
    let runs =
        crate::projection::list_runs_for_point_page(&projection, &gqt.run.point_id, 10, None)
            .await
            .unwrap();
    assert_eq!(runs.rows.len(), 1);
    assert_eq!(runs.rows[0]["record_sha256"], receipt.record_sha256);
    assert_eq!(runs.rows[0]["invocation_id"], gqt.invocation.invocation_id);
}
#[test]
fn raw_dataset_plan_needs_no_measured_operation_and_unions_query_indexes() {
    let measured = plan("nearest-ranks-updated-embedding");
    let dataset = catalog().join("fixtures/nearest_ranks_updated_embedding.gqt");
    let queries = catalog().join("workloads/nearest_ranks_updated_embedding.gqt");
    let raw = dataset_file(
        &dataset,
        None,
        measured.definition.environment.backend.clone(),
        measured.definition.protocol.reset,
    )
    .unwrap();
    assert!(!raw.needs_indices);
    let indexed = dataset_file(
        &dataset,
        Some(&queries),
        measured.definition.environment.backend.clone(),
        measured.definition.protocol.reset,
    )
    .unwrap();
    assert!(indexed.needs_indices);
    assert_eq!(indexed.recipe_sha256, measured.recipe_sha256);
    assert_eq!(indexed, measured.dataset_build_plan().unwrap());

    let scratch = tempfile::tempdir().unwrap();
    let held = scratch.path().join("held.gqt");
    let text = std::fs::read_to_string(&dataset).unwrap();
    std::fs::write(
        &held,
        text.replacen("# issue: none\n", "# issue: none\n# writer: held\n", 1),
    )
    .unwrap();
    let refused = dataset_file(
        &held,
        None,
        measured.definition.environment.backend.clone(),
        measured.definition.protocol.reset,
    )
    .unwrap_err();
    assert!(refused.contains("`# writer: held` cannot"), "{refused}");
}
#[test]
fn acquisition_receipts_fit_before_dataset_io() {
    use crate::gqt_runner::{
        GQT_RECORD_ENVELOPE_RESERVE, preflight_acquisition_budget, sample_byte_upper_bound,
    };
    let mut p = plan("tiny-read");
    preflight_acquisition_budget(&p, 10_000).unwrap();
    let first = p.queries.text.find("--- query").unwrap();
    let second = p.queries.text[first + 3..].find("--- query").unwrap() + first + 3;
    p.queries.text = format!(
        "{}--- loop $i 0 4095\n{}--- endloop\n",
        &p.queries.text[..second],
        &p.queries.text[second..]
    );
    p.queries.sha256 = sha256_bytes(p.queries.text.as_bytes());
    p.planned_sha256 = p.planned_hash().unwrap();
    p.revalidate().unwrap();
    preflight_acquisition_budget(&p, 1).unwrap();
    let err = preflight_acquisition_budget(&p, 10_000).unwrap_err();
    assert_eq!(err.code, "gqt_record_budget_exceeded");
    let sample = sample_byte_upper_bound(&p).unwrap();
    let last =
        ((crate::record::MAX_RECORD_BYTES - GQT_RECORD_ENVELOPE_RESERVE) / (sample + 1)) as u32;
    assert!(last > 1 && last < 10_000);
    preflight_acquisition_budget(&p, last).unwrap();
    assert!(preflight_acquisition_budget(&p, last + 1).is_err());
    let mut merge = plan("branch-merge-d50-warm");
    let with_phases = sample_byte_upper_bound(&merge).unwrap();
    merge.definition.protocol.attribution = crate::case::Attribution::Off;
    assert!(sample_byte_upper_bound(&merge).unwrap() < with_phases);
}

#[tokio::test]
async fn completed_gqt_prefix_has_one_owner_and_failed_repetition_is_retained() {
    let record = authority_fixture().await;
    let p = plan("tiny-read");
    let logical = &record.fixture.as_ref().unwrap().handoff.summary;
    let bound = p
        .bind(&logical.logical_content_sha256, &logical.algorithm)
        .unwrap();
    let sample = record.measurements.raw_samples[0].clone();
    let partial = crate::gqt_runner::RunExecution {
        runner_output_version: 1,
        case_id: record.run.case_id,
        case_path: catalog().join("cases/tiny-read.case-v1.yaml"),
        point_id: bound.point_id.clone(),
        point_name: bound.point_name.clone(),
        requested_repetitions: 2,
        bound,
        build: crate::runner::build_evidence(None).unwrap(),
        machine: record.machine.unwrap(),
        environment: Some(crate::environment::LocalEnvironmentEvidence {
            filesystem: "apfs".into(),
            storage_class: "nvme-ssd".into(),
            mount_point: "/test".into(),
            storage_protocol: "local".into(),
            available_bytes: 1024,
            probe: "test",
        }),
        fixture: record.fixture,
        dataset_cache_hit: Some(true),
        server_receipt: None,
        base: None,
        cluster: None,
        product: None,
        observed_backend: None,
        samples: vec![sample.clone()],
        wall_clock: crate::runner::WallClockSummary {
            observed_repetitions: 1,
            min_us: sample.elapsed_us,
            p50_us: sample.elapsed_us,
            max_us: sample.elapsed_us,
            p95_us: None,
            p95_supported: false,
        },
        durable_record: false,
    };
    let mut error = crate::runner::RunnerError::new("worker_failed", "test failure");
    error.context.gqt_partial_run = Some(Box::new(partial));
    error.context.gqt_settled_sample = Some(Box::new(sample));
    error.context.gqt_settled_elapsed_us = Some(7);
    error.context.child_process = Some(crate::runner::ChildProcessEvidence::default());
    error.context.quarantined_workspace = Some(PathBuf::from("/test/quarantined"));
    let before = serde_json::to_value(&error).unwrap();
    assert!(before.get("gqt_partial_run").is_some());
    error.context.clear_completed_prefix();
    let after = serde_json::to_value(&error).unwrap();
    for key in [
        "completed_runs",
        "completed_samples",
        "partial_run",
        "gqt_partial_run",
    ] {
        assert!(after.get(key).is_none(), "{key}");
    }
    for key in [
        "gqt_settled_sample",
        "gqt_settled_elapsed_us",
        "child_process",
        "quarantined_workspace",
    ] {
        assert_eq!(after[key], before[key], "{key}");
    }
}

#[test]
fn complete_frame_bound_accounts_for_paths_and_json_escaping_before_build() {
    let p = plan("tiny-read");
    crate::gqt_supervisor::preflight_plan(&p, Path::new("/cache")).unwrap();
    let huge = PathBuf::from(format!("/{}", "\"".repeat(600_000)));
    assert!(crate::gqt_supervisor::preflight_plan(&p, &huge).is_err());
}

#[test]
fn nested_and_relocated_catalogs_keep_content_identity_and_refuse_aliases() {
    let directory = tempfile::tempdir().unwrap();
    let first = directory.path().join("first");
    for child in ["cases/nested", "fixtures", "workloads", "suites/group"] {
        std::fs::create_dir_all(first.join(child)).unwrap();
    }
    std::fs::copy(
        catalog().join("fixtures/tiny_graph.gqt"),
        first.join("fixtures/tiny_graph.gqt"),
    )
    .unwrap();
    std::fs::copy(
        catalog().join("workloads/tiny_read.gqt"),
        first.join("workloads/tiny_read.gqt"),
    )
    .unwrap();
    let mut definition = plan("tiny-read").definition;
    definition.fixture = GqtFixture::Dataset {
        path: "../fixtures/tiny_graph.gqt".into(),
    };
    definition.workload.queries = "../workloads/tiny_read.gqt".into();
    let original = yaml_serde::to_string(&definition).unwrap();
    let nested = original
        .replace("../fixtures/", "../../fixtures/")
        .replace("../workloads/", "../../workloads/");
    std::fs::write(first.join("cases/nested/read.case-v1.yaml"), &nested).unwrap();
    let suite = "version: 1\nname: nested\nruns:\n  - case: ../../cases/nested/read.case-v1.yaml\n    repetitions: 1\n";
    std::fs::write(first.join("suites/group/suite-v1.yaml"), suite).unwrap();
    let initial = crate::load_suite(&first.join("suites/group"))
        .into_result()
        .unwrap();
    let moved = directory.path().join("moved");
    std::fs::rename(first, &moved).unwrap();
    let relocated = crate::load_suite(&moved.join("suites/group"))
        .into_result()
        .unwrap();
    assert_eq!(
        initial.runs[0].case.planned_sha256,
        relocated.runs[0].case.planned_sha256
    );
    std::fs::write(
        moved.join("cases/nested/alias.case-v1.yaml"),
        nested.replace("id: tiny-read", "id: alias-read"),
    )
    .unwrap();
    std::fs::write(
        moved.join("suites/group/suite-v1.yaml"),
        format!("{suite}  - case: ../../cases/nested/alias.case-v1.yaml\n    repetitions: 1\n"),
    )
    .unwrap();
    assert!(
        crate::load_suite(&moved.join("suites/group"))
            .into_result()
            .is_err()
    );
}
#[tokio::test]
async fn expected_parameter_error_does_not_claim_a_warming_engine_read() {
    let mut p = plan("tiny-read");
    let prefix = "--- query\nquery invalid($key: String) { match { $i: Item, $i.key = $key } return { $i.val } }\n--- params\n{\"key\":42}\n--- expect error: params rejected\n\n";
    let at = p.queries.text.find("--- query").unwrap();
    p.queries.text.insert_str(at, prefix);
    p.queries.sha256 = sha256_bytes(p.queries.text.as_bytes());
    p.definition.workload.measured_step.ordinal = 2;
    p.cache_condition = admit_queries(
        &p.queries.parse().unwrap(),
        &p.definition.workload.measured_step,
    )
    .unwrap();
    p.case_digest = crate::model::typed_sha256(&p.definition).unwrap();
    p.planned_sha256 = p.planned_hash().unwrap();
    let error = run_sample(&p).await.unwrap_err();
    assert_eq!(error.code, "gqt_prepare_failed");
    assert!(error.context.gqt_settled_sample.is_none());
}

#[path = "gqt_served_tests.rs"]
mod served;

#[path = "gqt_concurrent_tests.rs"]
mod concurrent;

#[tokio::test]
async fn gqt_record_build_rejects_receipts_outside_the_frozen_program() {
    use crate::gqt_record::GqtSutIdentityV1;
    use crate::gqt_runner::RunExecution;
    use crate::runner::{BuildEvidence, WallClockSummary};

    let record = authority_fixture().await;
    let GqtSutIdentityV1::Embedded(sut) = &record.sut else {
        panic!("expected embedded fixture");
    };
    let build = &sut.build;
    let plan = plan("tiny-read");
    let bound = plan
        .bind(
            &record.run.run_spec.dataset_logical_digest,
            &record.run.run_spec.dataset_identity_algorithm,
        )
        .unwrap();
    let wall = &record.measurements.wall_clock;
    let mut execution = RunExecution {
        runner_output_version: 1,
        case_id: record.run.case_id.clone(),
        case_path: std::path::PathBuf::from("fixture"),
        point_id: bound.point_id.clone(),
        point_name: bound.point_name.clone(),
        requested_repetitions: 1,
        bound,
        build: BuildEvidence {
            source_commit: sut.source_commit.clone(),
            source_tree_dirty: sut.source_tree_dirty,
            cargo_profile: build.profile.clone(),
            cargo_opt_level: build.cargo_opt_level.clone(),
            debug_assertions: build.debug_assertions,
            effective_lance_mem_pool_size: sut.engine.lance_mem_pool_size.clone(),
            target_triple: build.target_triple.clone(),
            rustc_version: build.rustc_version.clone(),
            declared_release_lto: build.declared_release_lto.clone(),
            declared_release_codegen_units: build.declared_release_codegen_units,
            declared_release_strip: build.declared_release_strip,
            cargo_encoded_rustflags_present: build.cargo_encoded_rustflags_present,
            release_profile_environment_overrides_supported: build
                .release_profile_environment_overrides_supported,
            effective_codegen_options_proved: build.effective_codegen_options_proved,
            engine_feature_flags: sut.engine.feature_flags.clone(),
            enabled_techniques: sut.engine.enabled_techniques.clone(),
            worker_executable_sha256: Some(build.worker_executable_sha256.clone()),
        },
        machine: record.machine.clone().unwrap(),
        environment: Some(crate::environment::LocalEnvironmentEvidence {
            filesystem: "apfs".into(),
            storage_class: "nvme-ssd".into(),
            mount_point: "/fixture".into(),
            storage_protocol: "fixture".into(),
            available_bytes: 1,
            probe: "fixture",
        }),
        fixture: record.fixture.clone(),
        dataset_cache_hit: record.dataset_cache_hit,
        server_receipt: None,
        base: None,
        cluster: None,
        product: None,
        observed_backend: None,
        samples: record.measurements.raw_samples.clone(),
        wall_clock: WallClockSummary {
            observed_repetitions: 1,
            min_us: wall.min_us,
            p50_us: wall.p50_us,
            max_us: wall.max_us,
            p95_us: wall.p95_us,
            p95_supported: wall.p95_supported,
        },
        durable_record: false,
    };
    crate::gqt_record::build(&execution, record.invocation.clone(), None).unwrap();
    execution.cluster = Some(crate::store::ClusterManifestV1 {
        format_version: 1,
        key: "1".repeat(64),
        base_key: "a".repeat(64),
        base_manifest_sha256: "b".repeat(64),
        declaration_sha256: "2".repeat(64),
        storage_format: crate::store::StorageFormatV1::current(),
        builder_commit: None,
        builder_product_sha256: "e".repeat(64),
        builder_server_sha256: "f".repeat(64),
        objects: Vec::new(),
        built_at_unix_ms: 1,
    });
    let error = crate::gqt_record::build(&execution, record.invocation.clone(), None).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("inconsistent execution evidence"),
        "an embedded execution naming a frozen cluster root is refused, not published without it: {error}"
    );
    execution.cluster = None;
    let suffix = execution.samples[0].steps.last_mut().unwrap();
    assert!(suffix.ordinal > execution.bound.identity.measured_step.ordinal);
    suffix.ordinal = 999;
    let error = crate::gqt_record::build(&execution, record.invocation, None).unwrap_err();
    assert!(
        error.to_string().contains("unknown receipt ordinal"),
        "{error}"
    );
}

/// The names a `--store` child inherits: the credential sources object_store
/// renews (container endpoint, web identity, the region) must stay in the
/// list, or a run longer than one session dies at the expiry with no error here.
#[test]
fn child_environment_passes_every_renewing_credential_source() {
    let names = crate::gqt_runner::CHILD_ENVIRONMENT;
    for name in [
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_ROLE_ARN",
        "AWS_ROLE_SESSION_NAME",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
    ] {
        assert!(names.contains(&name), "{name} is not passed to the child");
    }
    for name in [
        "GITHUB_TOKEN",
        "ACTIONS_RUNTIME_TOKEN",
        "OMNIGRAPH_BENCH_PRODUCT",
    ] {
        assert!(
            !names.contains(&name),
            "{name} reaches the measured process"
        );
    }
}

/// The endpoint names the harness's own store client reads must reach the
/// child too, or the product writes to another service than the one the
/// harness listed.
#[test]
fn child_environment_passes_every_endpoint_name_the_store_client_reads() {
    let names = crate::gqt_runner::CHILD_ENVIRONMENT;
    for name in ["AWS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"] {
        assert!(names.contains(&name), "{name} is not passed to the child");
    }
}

#[test]
fn checked_in_generated_d50_retains_exact_publication_recipe() {
    let source = include_str!("../../../benchmarks/fixtures/branch_merge_d50.gqt");
    let case = omnigraph_gqt_core::parse_case("branch_merge_d50", source).unwrap();
    let omnigraph_gqt_core::Seed::Generated(seed) = &case.fixture.as_ref().unwrap().seed else {
        panic!("generated seed required");
    };
    assert_eq!(seed.call_count(), 200);
    let steps = case.steps();
    assert_eq!(steps.len(), 50);
    assert_eq!(
        steps
            .iter()
            .filter(|step| step.kind == StepKind::Load)
            .count(),
        16
    );
    assert_eq!(
        steps
            .iter()
            .filter(|step| step.kind == StepKind::Mutate)
            .count(),
        8
    );
    assert_eq!(
        steps
            .iter()
            .filter(|step| step.kind == StepKind::BranchCreate)
            .count(),
        2
    );
    let seed_body = source
        .split_once("--- seed generate: v1 seed: 0\n")
        .unwrap()
        .1
        .split("\n--- ")
        .next()
        .unwrap();
    let recipe: serde_json::Value = yaml_serde::from_str(seed_body).unwrap();
    let tables = recipe["tables"].as_array().unwrap();
    assert_eq!(tables.len(), 8);
    for (row, width) in tables[4..].iter().zip([5, 4, 4, 4]) {
        assert_eq!(row["rows"], 100_000);
        assert_eq!(row["commits"], 25);
        assert_eq!(row["batch_rows"], 4096);
        assert_eq!(
            row["columns"]["cohort"],
            serde_json::json!({
                "kind": "ranges",
                "ranges": [
                    {"end": width, "value": "d50_src_upd"},
                    {"end": width * 2, "value": "d50_src_del"},
                    {"end": width * 3, "value": "d50_tgt_upd"},
                    {"end": width * 4, "value": "d50_tgt_del"},
                ],
                "fallback": "keep"
            })
        );
    }
}

#[tokio::test]
async fn percentile_summary_never_invents_an_unsupported_tail() {
    let (sample, _) = run_sample(&plan("tiny-read")).await.unwrap();
    let samples = (1..=20)
        .rev()
        .map(|ordinal| GqtRepObservation {
            elapsed_us: ordinal * 10,
            ..sample.clone()
        })
        .collect::<Vec<_>>();
    let short = crate::gqt_runner::summarize_wall_clock(&samples[15..]);
    assert_eq!((short.min_us, short.p50_us, short.max_us), (10, 30, 50));
    assert!(!short.p95_supported);
    assert_eq!(short.p95_us, None);
    let full = crate::gqt_runner::summarize_wall_clock(&samples);
    assert!(full.p95_supported);
    assert_eq!(full.p95_us, Some(190));
}
