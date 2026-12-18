//! Shared by writer tests via #[path]. The registry has no runtime dependencies.
use std::{fs, io::Write, path::Path};

use sha2::{Digest, Sha256};

pub struct Description<'a> {
    pub input: &'a str,
    pub expected: &'a str,
    pub varying: &'a str,
}

/// Return the original sample, even when generation is enabled. Compare these
/// bytes with the current output in the owner test, accounting only for named
/// sources of variation. A partial capture needs inspection before retrying.
pub fn specimen(
    id: &str,
    version: u32,
    filename: &str,
    body: &[u8],
    description: Description<'_>,
) -> Vec<u8> {
    let base = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../omnigraph-formats/specimens")
        .join(id);
    let dir = base.join(format!("v{version}"));
    let path = dir.join(filename);
    let metadata = dir.join("metadata.toml");
    if !dir.try_exists().unwrap()
        && std::env::var("OMNIGRAPH_UPDATE_SPECIMENS").as_deref() == Ok("1")
    {
        // The capture identifies the writer once. Later runs must read the
        // saved bytes without claiming the current code originally wrote them.
        let writer = std::env::var("OMNIGRAPH_SPECIMEN_WRITER")
            .expect("set OMNIGRAPH_SPECIMEN_WRITER to the writer commit, release or PR key");
        assert!(!writer.trim().is_empty(), "missing specimen writer");
        fs::create_dir_all(&base).unwrap();
        fs::create_dir(&dir).unwrap();
        let Description {
            input,
            expected,
            varying,
        } = description;
        let hash = Sha256::digest(body);
        let details = format!(
            "writer = {writer:?}\ninput = {input:?}\nexpected = {expected:?}\nvarying = {varying:?}\n\n[files]\n{filename:?} = \"{hash:x}\"\n"
        );
        fs::File::create_new(&path)
            .unwrap()
            .write_all(body)
            .unwrap();
        fs::File::create_new(&metadata)
            .unwrap()
            .write_all(details.as_bytes())
            .unwrap();
    }
    let original = fs::read(&path).unwrap_or_else(|error| {
        panic!(
            "{}: {error}. Capture missing specimens with OMNIGRAPH_UPDATE_SPECIMENS=1 and OMNIGRAPH_SPECIMEN_WRITER set to the source commit, release or PR key",
            path.display()
        )
    });
    let hash = Sha256::digest(&original);
    let checksum = format!("{filename:?} = \"{hash:x}\"");
    let details = fs::read_to_string(&metadata).unwrap();
    assert!(
        details.lines().any(|line| line == checksum),
        "hash mismatch for {}",
        path.display()
    );
    original
}
