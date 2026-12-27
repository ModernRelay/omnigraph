//! All files left by the local branch journey. Classify individual objects,
//! including those nested inside a Lance dataset. A directory is never an
//! exclusion. The init claim and merge pins must be gone at these boundaries.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use omnigraph_formats::{Format, Location, catalog};

pub(super) fn check(root: &Path, stage: &str) {
    let mut pending = vec![root.to_owned()];
    let mut seen = BTreeSet::new();
    let mut unknown = BTreeSet::new();
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                pending.push(path);
                continue;
            }
            let relative = path.strip_prefix(root).unwrap();
            let parts: Vec<_> = relative.iter().map(|part| part.to_str().unwrap()).collect();
            if let Some(owner) = owner(&parts) {
                seen.insert(owner);
            } else {
                unknown.insert(relative.to_owned());
            }
        }
    }
    assert!(
        unknown.is_empty(),
        "unclassified graph objects after {stage}: {unknown:?}"
    );
    assert!(
        seen.contains(catalog::manifest::FORMAT.id),
        "{stage}: no manifest"
    );
    assert!(
        seen.contains(catalog::schema_archive::FORMAT.id),
        "{stage}: no schema archive"
    );
    if stage != "init" {
        assert!(
            seen.contains(catalog::fts_compat::FORMAT.id),
            "{stage}: no FTS certificate"
        );
    }
    if matches!(stage, "branch create" | "mutate" | "branch merge") {
        assert!(seen.contains("Lance branch ref"), "{stage}: no branch ref");
    }
}

fn graph_path(format: &Format) -> &'static str {
    let Location::Graph(path) = format.location else {
        panic!("{} must have a graph location", format.id);
    };
    path
}

fn hex(text: &str, width: usize) -> bool {
    text.len() == width && text.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn uuid(text: &str) -> bool {
    uuid::Uuid::parse_str(text).is_ok_and(|uuid| uuid.to_string() == text)
}

fn ulid(text: &str) -> bool {
    text.len() == 26
        && text
            .bytes()
            .all(|byte| b"0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(&byte))
}

fn branch(text: &str) -> bool {
    text.strip_prefix("feature.").is_some_and(ulid)
}

fn owner(parts: &[&str]) -> Option<&'static str> {
    match parts {
        ["__history", "schemas", file] => {
            let hash = file.strip_suffix(".schema")?;
            let format = &catalog::schema_archive::FORMAT;
            (hex(hash, 64) && graph_path(format).replace("<sha256>", hash) == parts.join("/"))
                .then_some(format.id)
        }
        // The history extent is a Lance file with no independent version.
        ["__history", "blocks", block, file] if ulid(block) => {
            let range = file.strip_suffix(".lance")?;
            let (start, end) = range.split_once('-')?;
            (start.parse::<u16>().ok()? <= end.parse::<u16>().ok()?)
                .then_some("Lance history extent")
        }
        [root, rest @ ..]
            if graph_path(&catalog::manifest::FORMAT).strip_suffix('/') == Some(*root) =>
        {
            match rest {
                ["_refs", "branches", file] if branch(file.strip_suffix(".json")?) => {
                    Some("Lance branch ref")
                }
                ["tree", name, tree @ ..] if branch(name) => lance(tree),
                // The stamp lives in the schema metadata of the catalog dataset.
                ["_versions", file] if manifest(file) => Some(catalog::manifest::FORMAT.id),
                _ => lance(rest),
            }
        }
        ["nodes" | "edges", identity, rest @ ..] => {
            let (table, incarnation) = identity.split_once('-')?;
            if !hex(table, 16) || !hex(incarnation, 16) {
                return None;
            }
            match rest {
                ["_indices", index, "metadata.lance"] if uuid(index) => {
                    Some("Lance inverted index metadata")
                }
                ["_indices", index, _] if uuid(index) => {
                    let format = &catalog::fts_compat::FORMAT;
                    (graph_path(format).replace("<uuid>", index) == rest.join("/"))
                        .then_some(format.id)
                }
                _ => lance(rest),
            }
        }
        _ => None,
    }
}

fn manifest(file: &str) -> bool {
    file.strip_suffix(".manifest").is_some_and(|name| {
        name.strip_prefix('d')
            .unwrap_or(name)
            .parse::<u64>()
            .is_ok()
    })
}

// Native Lance paths from lance-table/io/commit and dataset/fragment/write.
// Restrict even the data directory to the writer's binary + hex filename.
fn lance(parts: &[&str]) -> Option<&'static str> {
    match parts {
        ["_versions", "latest_version_hint.json"] => Some("Lance version hint"),
        ["_versions", file] if manifest(file) => Some("Lance manifest"),
        ["_transactions", file] => {
            let (version, id) = file.strip_suffix(".txn")?.split_once('-')?;
            (version.parse::<u64>().is_ok() && uuid(id)).then_some("Lance transaction")
        }
        ["data", file] => {
            let (bits, suffix) = file.strip_suffix(".lance")?.split_at_checked(24)?;
            (bits.bytes().all(|b| matches!(b, b'0' | b'1')) && hex(suffix, 26))
                .then_some("Lance data fragment")
        }
        _ => None,
    }
}

#[test]
fn unknown_objects_inside_lance_are_not_exempt() {
    let table = "0000000000000001-0000000000000009";
    let index = "94be87e1-c36b-4617-ab89-e01bdbdc2dfe";
    for path in [
        &["nodes", table, "_indices", index, "omnigraph_new.json"][..],
        &["edges", table, "data", "omnigraph_new.lance"],
        &["__manifest", "_versions", "omnigraph_new.json"],
        &["__manifest", "_refs", "tags", "omnigraph_new.json"],
        &["__init_claim.json"],
    ] {
        assert_eq!(owner(path), None, "{path:?}");
    }
}
