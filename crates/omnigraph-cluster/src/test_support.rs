//! Access to physical graph files in applied local test fixtures.
use std::path::{Path, PathBuf};
use std::{collections::BTreeMap, fs};

/// Resolve the current root from the name the fixture ledger records,
/// including while serving is stopped.
pub fn applied_graph_path(cluster: &Path, graph: &str) -> PathBuf {
    let bytes = std::fs::read(cluster.join("__cluster/state.json")).expect("fixture ledger");
    let state: serde_json::Value = serde_json::from_slice(&bytes).expect("valid fixture ledger");
    let name = state["applied_revision"]["graph_roots"][graph]
        .as_str()
        .unwrap_or_else(|| panic!("missing applied root for {graph}"));
    omnigraph_storage::LocalRoot::from_path(cluster)
        .and_then(|root| root.join(&format!("graphs/{name}")))
        .expect("fixture cluster root")
        .as_path()
        .to_path_buf()
}

/// Relative names and full contents of every file in a local fixture.
pub fn file_bytes(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn collect(base: &Path, path: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                collect(base, &path, files);
            } else {
                files.insert(
                    path.strip_prefix(base).unwrap().to_owned(),
                    fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut files = BTreeMap::new();
    collect(root, root, &mut files);
    files
}
