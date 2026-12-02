use crate::catalog::{Catalog, ConfigV2, FixtureInput};
use crate::discovery::{self, SourceState};
use std::path::Path;

fn setup() -> (tempfile::TempDir, Catalog) {
    let directory = tempfile::tempdir().unwrap();
    for name in ["fixtures", "workloads"] {
        std::fs::create_dir(directory.path().join(name)).unwrap();
    }
    std::fs::write(
        directory.path().join("fixtures/tiny_graph.gqt"),
        include_str!("../../../benchmarks/fixtures/tiny_graph.gqt"),
    )
    .unwrap();
    std::fs::write(
        directory.path().join("workloads/tiny_read.gqt"),
        include_str!("../../../benchmarks/workloads/tiny_read.gqt"),
    )
    .unwrap();
    let source = include_str!("../../../benchmarks/custom.example.yaml");
    let path = directory.path().join("benchmarks.yaml");
    std::fs::write(&path, source).unwrap();
    let catalog = Catalog::load(&path).unwrap();
    (directory, catalog)
}
fn changed(catalog: &Catalog, config: &ConfigV2) -> Result<Catalog, Vec<crate::Diagnostic>> {
    Catalog::from_source(&catalog.path, &yaml_serde::to_string(config).unwrap())
}

#[test]
fn strict_config_rejects_unknown_versions_fields_and_duplicate_yaml_keys() {
    let (_directory, catalog) = setup();
    let source = std::fs::read_to_string(&catalog.path).unwrap();
    for changed in [
        source.replacen("version: 2", "version: 3", 1),
        format!("{source}\nunknown: true\n"),
        format!("{source}\nversion: 2\n"),
        format!("{source}\nsuites:\n  small: [custom-tiny-read]\n  small: [custom-tiny-read]\n"),
    ] {
        assert!(Catalog::from_source(&catalog.path, &changed).is_err());
    }
}

#[test]
fn selection_is_explicit_unique_and_does_not_load_unselected_sources() {
    let (_directory, catalog) = setup();
    let mut config = catalog.definition.clone();
    let mut absent = config.scenarios[0].clone();
    absent.id = "absent".into();
    absent.fixture = FixtureInput::Path("fixtures/not-here.gqt".into());
    config.scenarios.push(absent);
    config.run.clear();
    let explicit = changed(&catalog, &config).unwrap();
    assert!(explicit.resolve(None, None).is_err());
    assert_eq!(
        explicit
            .resolve(Some("custom-tiny-read"), None)
            .unwrap()
            .runs
            .len(),
        1
    );
    assert!(explicit.resolve(Some("absent"), None).is_err());
    assert!(explicit.resolve(Some("typo"), None).is_err());
    config
        .suites
        .insert("small".into(), vec!["custom-tiny-read".into()]);
    config.run = vec!["small".into(), "custom-tiny-read".into()];
    assert!(changed(&catalog, &config).is_err());
    config.run.clear();
    config
        .suites
        .insert("custom-tiny-read".into(), vec!["absent".into()]);
    assert!(changed(&catalog, &config).is_err());
    config.suites.remove("custom-tiny-read");
    config
        .suites
        .insert("unknown".into(), vec!["missing".into()]);
    assert!(changed(&catalog, &config).is_err());
    config.suites.clear();
    config.scenarios[1].id = "custom-tiny-read".into();
    assert!(changed(&catalog, &config).is_err());
}

#[test]
fn the_budget_is_the_workloads_timeout_and_the_catalog_names_none() {
    let (directory, catalog) = setup();
    let mut config = catalog.definition.clone();
    config.defaults.repetitions = Some(7);
    config.scenarios[0].repetitions = Some(2);
    let changed = changed(&catalog, &config).unwrap();
    let suite = changed.resolve(None, None).unwrap();
    let plan = suite.runs[0].case.gqt().unwrap();
    assert_eq!(
        plan.definition.protocol.deadline_seconds,
        Some(600),
        "tiny_read.gqt declares timeout_ms: 600000"
    );
    assert_eq!(suite.runs[0].repetitions, 2);
    let overridden = changed.resolve(None, Some(3)).unwrap();
    assert_eq!(overridden.runs[0].repetitions, 3);
    assert_eq!(
        overridden.runs[0].case.planned_identity(),
        plan.planned_sha256
    );

    let workload = directory.path().join("workloads/tiny_read.gqt");
    let source = std::fs::read_to_string(&workload).unwrap();
    std::fs::write(
        &workload,
        source.replace("timeout_ms: 600000", "timeout_ms: 1500"),
    )
    .unwrap();
    let suite = catalog.resolve(None, None).unwrap();
    let plan = suite.runs[0].case.gqt().unwrap();
    assert_eq!(
        plan.definition.protocol.deadline_seconds,
        Some(2),
        "a fraction of a second rounds the budget up"
    );

    let override_path = directory.path().join("workloads/tiny_read_quick.gqt");
    std::fs::write(
        &override_path,
        std::fs::read_to_string(&workload)
            .unwrap()
            .replace("timeout_ms: 1500", "timeout_ms: 250"),
    )
    .unwrap();
    let overridden =
        crate::gqt_case::override_sources(plan.clone(), None, Some(&override_path)).unwrap();
    assert_eq!(
        overridden.definition.protocol.deadline_seconds,
        Some(1),
        "a queries override carries the budget of the workload the run executes"
    );
    overridden.revalidate().unwrap();
    let mut mismatched = plan.clone();
    mismatched.definition.protocol.deadline_seconds = Some(60);
    assert!(
        mismatched
            .revalidate()
            .unwrap_err()
            .contains("budget is not its workload's"),
        "a frozen plan whose budget is not its workload's timeout_ms is refused"
    );
    let mut stale = plan.definition.clone();
    stale.protocol.deadline_seconds = Some(9999);
    let loaded = crate::gqt_case::load_with_root(&catalog.path, stale, &catalog.root).unwrap();
    assert_eq!(
        loaded.definition.protocol.deadline_seconds,
        Some(2),
        "a caller's deadline is replaced by the workload's budget, not validated"
    );

    let source = std::fs::read_to_string(&catalog.path).unwrap();
    for carrying in [
        source.replacen("defaults:\n", "defaults:\n  deadline_seconds: 60\n", 1),
        source.replacen(
            "- id: custom-tiny-read\n",
            "- id: custom-tiny-read\n  deadline_seconds: 60\n",
            1,
        ),
    ] {
        let refused = Catalog::from_source(&catalog.path, &carrying).unwrap_err();
        assert!(
            format!("{refused:?}").contains("deadline_seconds"),
            "a catalog carrying deadline_seconds is refused by name: {refused:?}"
        );
    }
}

#[test]
fn repetition_budget_precedes_source_loading() {
    let (_directory, catalog) = setup();
    for repetitions in [0, 10001] {
        assert!(catalog.resolve(None, Some(repetitions)).is_err());
    }
    let mut config = catalog.definition.clone();
    config.scenarios.clear();
    config.run.clear();
    for index in 0..11 {
        let mut scenario = catalog.definition.scenarios[0].clone();
        scenario.id = format!("scenario-{index}");
        scenario.fixture = FixtureInput::Path("fixtures/missing.gqt".into());
        scenario.repetitions = Some(10000);
        config.run.push(scenario.id.clone());
        config.scenarios.push(scenario);
    }
    let changed = changed(&catalog, &config).unwrap();
    assert_eq!(
        changed.resolve(None, None).unwrap_err()[0].code,
        "repetition_budget_exceeded"
    );
}

#[test]
fn moved_catalogs_keep_identity_and_aliases_cannot_duplicate_execution() {
    let (directory, catalog) = setup();
    let before = catalog.plan("custom-tiny-read").unwrap();
    let mut config = catalog.definition.clone();
    let mut alias = config.scenarios[0].clone();
    alias.id = "alias".into();
    config.scenarios.push(alias);
    config.run.push("alias".into());
    let alias = changed(&catalog, &config).unwrap();
    assert_eq!(
        alias.resolve(None, None).unwrap_err()[0].code,
        "duplicate_planned_identity"
    );
    assert!(alias.resolve(Some("alias"), None).is_ok());
    let moved_parent = tempfile::tempdir().unwrap();
    let moved = moved_parent.path().join("catalog");
    std::fs::rename(directory.path(), &moved).unwrap();
    let after = Catalog::load(&moved.join("benchmarks.yaml"))
        .unwrap()
        .plan("custom-tiny-read")
        .unwrap();
    assert_eq!(before.planned_sha256, after.planned_sha256);
    let logical = "a".repeat(64);
    let algorithm = crate::dataset_identity::DATASET_LOGICAL_ALGORITHM;
    assert_eq!(
        before.bind(&logical, algorithm).unwrap().point_id,
        after.bind(&logical, algorithm).unwrap().point_id
    );
}

#[test]
fn inventory_retains_missing_invalid_and_unselected_sources() {
    let (directory, catalog) = setup();
    std::fs::copy(
        directory.path().join("fixtures/tiny_graph.gqt"),
        directory.path().join("fixtures/unselected.gqt"),
    )
    .unwrap();
    std::fs::remove_file(directory.path().join("fixtures/tiny_graph.gqt")).unwrap();
    std::fs::write(directory.path().join("workloads/tiny_read.gqt"), "not GQT").unwrap();
    let fixtures = discovery::sources(&catalog, true).unwrap();
    assert_eq!(fixtures.entries.len(), 2);
    assert_eq!(fixtures.entries[0].source, SourceState::Missing);
    assert_eq!(fixtures.entries[1].source, SourceState::Available);
    assert!(fixtures.entries[1].scenarios.is_empty());
    let scenarios = discovery::scenarios(&catalog);
    assert_eq!(scenarios.entries[0].source, SourceState::Invalid);
    assert!(scenarios.entries[0].diagnostics.len() >= 2);
}

#[test]
#[cfg(unix)]
fn config_and_source_paths_cannot_escape_or_block_on_special_files() {
    use std::os::unix::fs::symlink;
    let (directory, catalog) = setup();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(
        outside.path().join("config.yaml"),
        std::fs::read(&catalog.path).unwrap(),
    )
    .unwrap();
    symlink(
        outside.path().join("config.yaml"),
        directory.path().join("alias.yaml"),
    )
    .unwrap();
    assert!(Catalog::load(&directory.path().join("alias.yaml")).is_err());
    let source = directory.path().join("fixtures/tiny_graph.gqt");
    std::fs::rename(&source, outside.path().join("fixture.gqt")).unwrap();
    symlink(outside.path().join("fixture.gqt"), &source).unwrap();
    assert!(catalog.plan("custom-tiny-read").is_err());
    let mut config = catalog.definition.clone();
    for path in [Path::new("../escape.gqt"), Path::new("/escape.gqt")] {
        config.scenarios[0].fixture = FixtureInput::Path(path.into());
        assert!(changed(&catalog, &config).is_err());
    }
    let fifo = directory.path().join("fifo.yaml");
    nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRUSR).unwrap();
    assert!(Catalog::load(&fifo).is_err());
}

#[test]
#[cfg(unix)]
fn references_and_gqt_fifos_are_refused_by_the_shared_bounded_reader() {
    let directory = tempfile::tempdir().unwrap();
    let fifo = directory.path().join("source");
    nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRUSR).unwrap();
    assert!(crate::model::read_yaml_file(&fifo, "reference").is_err());
    assert!(crate::gqt_case::read_source(&fifo).is_err());
}

#[test]
fn workload_descriptor_inspection_refuses_excessive_expansion_before_enumeration() {
    let template = include_str!("../../../benchmarks/workloads/tiny_read.gqt");
    let header = template.split("--- query branch: main").next().unwrap();
    let source = format!(
        "{header}{}",
        "--- restart\n".repeat(crate::gqt_case::MAX_EXPANDED_STEPS + 1)
    );
    let case = omnigraph_gqt_core::parse_case("many_steps", &source).unwrap();
    assert!(crate::gqt_case::workload_steps(&case).is_err());
}

#[test]
fn the_old_groups_key_is_refused_naming_suites() {
    let (_directory, catalog) = setup();
    let source = std::fs::read_to_string(&catalog.path).unwrap();
    let refused = Catalog::from_source(
        &catalog.path,
        &format!("{source}\ngroups:\n  small: [custom-tiny-read]\n"),
    )
    .unwrap_err();
    assert!(
        refused
            .iter()
            .any(|d| d.message.contains("groups") && d.message.contains("suites")),
        "{refused:?}"
    );
    let accepted = Catalog::from_source(
        &catalog.path,
        &format!("{source}\nsuites:\n  small: [custom-tiny-read]\n"),
    )
    .unwrap();
    assert_eq!(
        accepted.selection(Some("small")).unwrap(),
        ["custom-tiny-read"]
    );
}

#[test]
fn the_budget_rounds_up_at_every_boundary_of_a_second() {
    let (directory, catalog) = setup();
    let workload = directory.path().join("workloads/tiny_read.gqt");
    let source = std::fs::read_to_string(&workload).unwrap();
    for (timeout_ms, seconds) in [
        (1, 1),
        (999, 1),
        (1000, 1),
        (1001, 2),
        (1500, 2),
        (59_999, 60),
        (60_000, 60),
        (599_001, 600),
        (600_000, 600),
    ] {
        std::fs::write(
            &workload,
            source.replace("timeout_ms: 600000", &format!("timeout_ms: {timeout_ms}")),
        )
        .unwrap();
        let suite = catalog.resolve(None, None).unwrap();
        let plan = suite.runs[0].case.gqt().unwrap();
        assert_eq!(
            plan.definition.protocol.deadline_seconds,
            Some(seconds),
            "timeout_ms: {timeout_ms} plans as {seconds} s"
        );
    }
}

#[test]
fn a_timeout_outside_the_parsers_range_never_reaches_a_plan() {
    let (directory, catalog) = setup();
    let workload = directory.path().join("workloads/tiny_read.gqt");
    let source = std::fs::read_to_string(&workload).unwrap();
    for refused in ["600001", "3600000", "0", "-1"] {
        std::fs::write(
            &workload,
            source.replace("timeout_ms: 600000", &format!("timeout_ms: {refused}")),
        )
        .unwrap();
        let outcome = catalog.resolve(None, None);
        assert!(
            format!("{:?}", outcome.as_ref().unwrap_err()).contains("timeout"),
            "timeout_ms: {refused} is refused before a plan exists, naming the timeout: {outcome:?}"
        );
    }
    std::fs::write(&workload, &source).unwrap();
    let plan = catalog.plan("custom-tiny-read").unwrap();
    let seconds = plan.definition.protocol.deadline_seconds.unwrap();
    assert!(
        (1..=3600).contains(&seconds),
        "the cap plans inside 1..=3600: {seconds}"
    );
}

#[test]
fn deadline_seconds_in_a_protocol_block_is_refused_too() {
    let (_directory, catalog) = setup();
    let source = std::fs::read_to_string(&catalog.path).unwrap();
    let in_scenario_protocol = source.replacen(
        "- id: custom-tiny-read\n",
        "- id: custom-tiny-read\n  protocol:\n    deadline_seconds: 60\n",
        1,
    );
    let refused = Catalog::from_source(&catalog.path, &in_scenario_protocol).unwrap_err();
    assert!(
        format!("{refused:?}").contains("deadline_seconds"),
        "a scenario protocol block carrying deadline_seconds is refused by name: {refused:?}"
    );
    let in_defaults_protocol = source.replacen(
        "defaults:\n",
        "defaults:\n  protocol:\n    deadline_seconds: 60\n",
        1,
    );
    assert!(Catalog::from_source(&catalog.path, &in_defaults_protocol).is_err());
    let control = source.replacen(
        "- id: custom-tiny-read\n",
        "- id: custom-tiny-read\n  protocol:\n    attribution: off\n",
        1,
    );
    let accepted = Catalog::from_source(&catalog.path, &control).unwrap();
    let suite = accepted.resolve(None, None).unwrap();
    assert_eq!(
        suite.runs[0]
            .case
            .gqt()
            .unwrap()
            .definition
            .protocol
            .deadline_seconds,
        Some(600)
    );
}

#[test]
fn the_point_moves_with_the_workloads_budget_and_comes_back() {
    let (directory, catalog) = setup();
    let logical = "a".repeat(64);
    let algorithm = crate::dataset_identity::DATASET_LOGICAL_ALGORITHM;
    let point = |catalog: &Catalog| {
        catalog
            .plan("custom-tiny-read")
            .unwrap()
            .bind(&logical, algorithm)
            .unwrap()
            .point_id
    };
    let before = point(&catalog);
    let workload = directory.path().join("workloads/tiny_read.gqt");
    let source = std::fs::read_to_string(&workload).unwrap();
    std::fs::write(
        &workload,
        source.replace("timeout_ms: 600000", "timeout_ms: 1500"),
    )
    .unwrap();
    let moved = point(&catalog);
    assert_ne!(before, moved, "a different budget is a different point");
    std::fs::write(&workload, &source).unwrap();
    assert_eq!(
        before,
        point(&catalog),
        "the same workload budget keeps its point id"
    );
}

#[test]
fn the_public_catalog_loads_with_no_deadline_and_every_plan_is_in_range() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../benchmarks/benchmarks.yaml");
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(!text.contains("deadline_seconds"));
    let catalog = Catalog::load(&path).unwrap();
    let mut planned = 0;
    for scenario in &catalog.definition.scenarios {
        if let Ok(plan) = catalog.plan(&scenario.id) {
            planned += 1;
            let seconds = plan.definition.protocol.deadline_seconds.unwrap();
            assert!((1..=3600).contains(&seconds), "{}: {seconds}", scenario.id);
        }
    }
    assert!(planned > 0);
}
