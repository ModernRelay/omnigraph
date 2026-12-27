//! Frozen bytes from named writers. The test owning the codec reads them.
//! Here we require exact file membership and independently check every digest.
use omnigraph_formats::{Evidence, all};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, fs, path::Path};
use walkdir::WalkDir;

fn files(dir: &Path) -> BTreeSet<String> {
    WalkDir::new(dir)
        .min_depth(1)
        .into_iter()
        .filter_map(|entry| {
            let entry = entry.unwrap();
            assert!(
                !entry.file_type().is_symlink(),
                "{}",
                entry.path().display()
            );
            entry.file_type().is_file().then(|| {
                entry
                    .path()
                    .strip_prefix(dir)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .replace('\\', "/")
            })
        })
        .collect()
}

#[test]
fn every_capture_is_registered_and_every_registered_byte_is_intact() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("specimens");
    let mut expected = BTreeSet::from(["writers.toml".to_owned()]);
    let writers = fs::read_to_string(root.join("writers.toml"))
        .unwrap()
        .parse::<toml::Table>()
        .unwrap();
    let mut used = BTreeSet::new();
    let is_commit = |s: &str| s.len() == 40 && s.bytes().all(|c| c.is_ascii_hexdigit());
    for row in all() {
        for version in row.versions {
            if !version.evidence.contains(&Evidence::Specimen) {
                continue;
            }
            let relative = format!("{}/v{}", row.id, version.number);
            let dir = root.join(&relative);
            let manifest = fs::read_to_string(dir.join("metadata.toml"))
                .unwrap_or_else(|error| panic!("{relative} missing metadata: {error}"))
                .parse::<toml::Table>()
                .unwrap();
            for field in ["writer", "input", "expected", "varying"] {
                assert!(
                    manifest[field]
                        .as_str()
                        .is_some_and(|s| !s.trim().is_empty()),
                    "{relative} needs {field}"
                );
            }
            let writer = manifest["writer"].as_str().unwrap();
            let release = writer.strip_prefix('v').is_some_and(|tag| {
                tag.split('.').count() == 3 && tag.split('.').all(|n| n.parse::<u32>().is_ok())
            });
            if let Some(pr) = writer.strip_prefix("pr-") {
                assert!(pr.parse::<u64>().is_ok_and(|number| number > 0));
                assert!(
                    writers
                        .get(writer)
                        .and_then(toml::Value::as_str)
                        .is_some_and(is_commit),
                    "{relative} needs a writer commit for {writer} in writers.toml"
                );
                used.insert(writer.to_owned());
            } else {
                assert!(
                    release || is_commit(writer),
                    "{relative} needs a writer commit or tag"
                );
            }
            let digests = manifest["files"].as_table().unwrap();
            assert!(!digests.is_empty(), "{relative} has no sample");
            let actual = files(&dir);
            assert_eq!(
                actual,
                digests
                    .keys()
                    .cloned()
                    .chain(["metadata.toml".to_string()])
                    .collect(),
                "{relative} files changed"
            );
            for (file, hash) in digests {
                let bytes = fs::read(dir.join(file)).unwrap();
                assert_eq!(
                    format!("{:x}", Sha256::digest(&bytes)),
                    hash.as_str().unwrap(),
                    "{relative}/{file} changed"
                );
            }
            expected.extend(actual.into_iter().map(|name| format!("{relative}/{name}")));
        }
    }
    assert_eq!(
        used,
        writers.keys().cloned().collect(),
        "unused specimen writer"
    );
    assert_eq!(files(&root), expected, "unregistered specimen");
}
