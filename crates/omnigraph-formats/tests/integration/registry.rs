//! Check the registry itself, separately from the scan of its consumers.
use std::collections::BTreeSet;
use std::fmt::Write;
use std::fs;
use std::path::Path;

use omnigraph_formats::{
    Evidence, Format, Location, Locator, Purpose, all, catalog, cluster, engine,
};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

fn manifest(path: &str) -> toml::Table {
    fs::read_to_string(Path::new(ROOT).join(path))
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn registry_is_a_leaf_and_owners_are_consumers() {
    let registry = manifest("crates/omnigraph-formats/Cargo.toml");
    assert!(!registry.contains_key("dependencies"));
    assert!(!registry.contains_key("build-dependencies"));
    assert!(!registry.contains_key("target"));
    let workspace = manifest("Cargo.toml");
    let mut consumers = BTreeSet::new();
    for member in workspace["workspace"]["members"].as_array().unwrap() {
        let package = manifest(&format!("{}/Cargo.toml", member.as_str().unwrap()));
        if package
            .get("dependencies")
            .is_some_and(|deps| deps.get("omnigraph-formats").is_some())
        {
            consumers.insert(package["package"]["name"].as_str().unwrap().to_owned());
        }
    }
    for row in all() {
        assert!(
            consumers.contains(row.owner),
            "{} has no consuming owner {}",
            row.id,
            row.owner
        );
    }
}

#[test]
fn every_version_has_a_unique_owner_uses_and_evidence_or_a_gap() {
    let mut ids = BTreeSet::new();
    for row in all() {
        assert!(ids.insert(row.id), "duplicate id {}", row.id);
        assert!(!row.versions.is_empty(), "empty {}", row.id);
        assert!(
            row.versions
                .windows(2)
                .all(|pair| pair[0].number < pair[1].number),
            "{} needs distinct versions in ascending order",
            row.id
        );
        for version in row.versions {
            let label = format!("{} v{}", row.id, version.number);
            assert!(
                !version.read_by.is_empty() || !version.written_by.is_empty(),
                "{label} has no use"
            );
            for uses in [version.read_by, version.written_by] {
                let mut seen = BTreeSet::new();
                for purpose in uses {
                    assert!(
                        !purpose.0.trim().is_empty() && seen.insert(purpose),
                        "{label} invalid purpose {purpose:?}"
                    );
                }
            }
            let mut accounted = false;
            for evidence in version.evidence {
                match evidence {
                    Evidence::Gap(reason) => {
                        assert!(!reason.trim().is_empty(), "{label} unexplained gap");
                        accounted = true;
                    }
                    Evidence::Synthetic(case) => {
                        assert!(!case.is_empty(), "{label} unnamed synthetic case")
                    }
                }
            }
            assert!(
                accounted,
                "{label} needs writer evidence or an explicit gap"
            );
        }
    }
}

#[test]
fn purposes_keep_sparse_reads_and_writes_separate() {
    fn check(format: &Format, operation: &'static str, reads: &[u32], writes: &[u32]) {
        let purpose = Purpose(operation);
        assert_eq!(
            format.reads(purpose).collect::<Vec<_>>(),
            reads,
            "{} {operation}",
            format.id
        );
        assert_eq!(
            format.writes(purpose).collect::<Vec<_>>(),
            writes,
            "{} {operation}",
            format.id
        );
    }

    let ledger = &cluster::ledger::FORMAT;
    for purpose in [
        "Rust status_config_dir",
        "plan comparison",
        "plan read authorization",
        "observe metadata",
        "CLI status",
        "deployment inspection",
        "deployment preflight",
        "live observation",
    ] {
        check(ledger, purpose, &[5], &[]);
    }
    check(ledger, "convert", &[], &[]);
    check(ledger, "serve", &[5], &[]);
    check(ledger, "bootstrap", &[], &[5]);
    check(ledger, "admission stamp", &[5], &[5]);
    check(&cluster::init_claim::FORMAT, "standalone init", &[], &[1]);
    check(&cluster::init_claim::FORMAT, "prepared creation", &[], &[3]);
    check(&cluster::init_claim::FORMAT, "match claim", &[3], &[]);
    check(&engine::schema_ir::FORMAT, "validate", &[5], &[]);
    let catalog = &catalog::manifest::FORMAT;
    check(catalog, "open", &[20], &[]);
    check(catalog, "publish", &[20], &[20]);
    check(catalog, "create", &[], &[20]);
    assert_eq!(
        catalog::MERGE_INPUT_PREFIX,
        format!("__omnigraph_merge_input_v{}_", catalog::merge_input_tag::V1)
    );
    check(catalog, "convert", &[], &[]);
}

fn location(location: Location) -> String {
    match location {
        Location::Graph(path) => format!("Graph `{path}`"),
        Location::Cluster(path) => format!("Cluster `{path}`"),
        Location::Operator(path) => format!("Operator `{path}`"),
        Location::Artifact(name) => format!("Artifact `{name}`"),
        Location::Nested(field) => format!("Nested `{field}`"),
    }
}

fn locator(locator: Locator) -> String {
    match locator {
        Locator::Json(field) => format!("JSON `{field}`"),
        Locator::Metadata(key) => format!("Metadata `{key}`"),
        Locator::Prefix(prefix) => format!("Prefix `{prefix}`"),
        Locator::Magic(bytes) => format!("`{}`", str::from_utf8(bytes).unwrap()),
        Locator::MagicU32(bytes) => format!("`{}` then u32", str::from_utf8(bytes).unwrap()),
        Locator::Custom(text) => text.to_owned(),
    }
}

fn versions(numbers: impl Iterator<Item = u32>) -> String {
    let items: Vec<_> = numbers.map(|n| n.to_string()).collect();
    if items.is_empty() {
        "—".into()
    } else {
        items.join(", ")
    }
}

#[test]
fn developer_inventory_is_current() {
    let mut rows: Vec<_> = all().collect();
    rows.sort_by_key(|row| row.id);
    let mut text = String::from(
        "# Internal formats\n\n\
         Generated from [the registry](src/lib.rs). Run `OMNIGRAPH_UPDATE_FORMATS=1 cargo test --locked -p omnigraph-formats --test integration developer_inventory_is_current` to refresh.\n\n\
         A version permits a particular use. The owner also checks the content, authority and recovery state. \
         See the [upgrade matrix](../../docs/dev/versioning.md#storage-upgrade-support-matrix) for supported transitions.\n\n\
         ## Encodings\n\n\
         The last column lists versions with a known evidence gap. A synthetic fixture can exercise a route without establishing compatibility with the original writer.\n\n\
         | Format | Owner | Location | Locator | Lifetime | Evidence gaps |\n\
         |---|---|---|---|---|---|\n",
    );
    for row in &rows {
        let gaps = versions(
            row.versions
                .iter()
                .filter(|v| v.evidence.iter().any(|e| matches!(e, Evidence::Gap(_))))
                .map(|v| v.number),
        );
        writeln!(
            text,
            "| `{}` | `{}` | {} | {} | {:?} | {} |",
            row.id,
            row.owner,
            location(row.location),
            locator(row.locator),
            row.lifetime,
            gaps
        )
        .unwrap();
    }
    text.push_str(
        "\n## Operations\n\nA dash means the operation does no such I/O.\n\n\
        | Format | Purpose | Reads | Writes |\n|---|---|---|---|\n",
    );
    for row in rows {
        let purposes: BTreeSet<_> = row
            .versions
            .iter()
            .flat_map(|v| v.read_by.iter().chain(v.written_by))
            .copied()
            .collect();
        for purpose in purposes {
            writeln!(
                text,
                "| `{}` | {} | {} | {} |",
                row.id,
                purpose.0,
                versions(row.reads(purpose)),
                versions(row.writes(purpose))
            )
            .unwrap();
        }
    }

    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("README.md");
    if std::env::var("OMNIGRAPH_UPDATE_FORMATS").as_deref() == Ok("1") {
        fs::write(&path, &text).unwrap();
    }
    assert_eq!(
        fs::read_to_string(path).unwrap(),
        text,
        "regenerate with OMNIGRAPH_UPDATE_FORMATS=1"
    );
}

#[test]
fn a_read_never_grants_write_access_and_refusals_preserve_sparse_sets() {
    use omnigraph_formats::{Access, Reason};
    let ledger = &cluster::ledger::FORMAT;
    let serving = Purpose("serve");
    let read = ledger.admit(serving, 5).unwrap();
    assert_eq!(read.purpose(), serving);
    assert!(std::ptr::eq(read.format(), ledger));
    let denied = ledger.select(serving, read.number()).unwrap_err();
    assert_eq!(denied.access, Access::Write);
    assert_eq!(denied.reason, Reason::WrongPurpose);
    assert_eq!(denied.supported().count(), 0);
    let output = ledger.select(Purpose("bootstrap"), 5).unwrap();
    assert!(std::ptr::eq(output.format(), ledger));
    assert_eq!(output.number(), 5);
    for version in 0..=6 {
        if version == 5 {
            continue;
        }
        let refused = ledger.admit(serving, version).unwrap_err();
        assert_eq!(
            refused.reason,
            if version < 5 {
                Reason::Older
            } else {
                Reason::Newer
            }
        );
        assert_eq!(refused.access, Access::Read);
        assert_eq!(refused.supported().collect::<Vec<_>>(), [5]);
    }
    let claim = &cluster::init_claim::FORMAT;
    let refused = claim.admit(Purpose("match claim"), 2).unwrap_err();
    assert_eq!(refused.reason, Reason::Gap);
    assert_eq!(refused.supported().collect::<Vec<_>>(), [3]);
    for row in all() {
        for version in row.versions {
            for &purpose in version.read_by.iter().chain(version.written_by) {
                assert_eq!(
                    row.admit(purpose, version.number).is_ok(),
                    version.read_by.contains(&purpose),
                    "{} {purpose:?}",
                    row.id
                );
                assert_eq!(
                    row.select(purpose, version.number).is_ok(),
                    version.written_by.contains(&purpose),
                    "{} {purpose:?}",
                    row.id
                );
                assert_eq!(
                    row.admit(purpose, u32::MAX).unwrap_err().reason,
                    Reason::Newer
                );
            }
        }
    }
}
