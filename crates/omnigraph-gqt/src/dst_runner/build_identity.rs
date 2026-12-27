//! Which build of the runner an execution used: the SHA-256 of its executable file.
//!
//! The file is hundreds of megabytes in a debug build, and a case starts up to ten
//! workers inside one wall-time budget, so each worker must not read it again.

use std::io::Read;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use sha2::{Digest, Sha256};

/// How the supervisor names the file it hashed to its workers. Not part of the worker
/// input, whose bytes a saved report must reproduce on another machine.
pub(super) const WORKER_EXECUTABLE: &str = "OMNIGRAPH_GQT_WORKER_EXECUTABLE";

/// The file a path names now. Any write to the file, and any other file put in its place,
/// gives another value. `None` where the platform offers no such identity.
fn file_identity(file: &std::fs::File) -> Option<String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let of = file.metadata().ok()?;
        Some(format!(
            "{}:{}:{}:{}.{}:{}.{}",
            of.dev(),
            of.ino(),
            of.len(),
            of.mtime(),
            of.mtime_nsec(),
            of.ctime(),
            of.ctime_nsec()
        ))
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        None
    }
}

struct Build {
    digest: String,
    /// The file the digest was read from.
    file: Option<String>,
}

/// The build this process hashed last.
static LAST: Mutex<Option<Build>> = Mutex::new(None);

fn last() -> MutexGuard<'static, Option<Build>> {
    LAST.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn open(path: &Path) -> Result<std::fs::File, String> {
    std::fs::File::open(path).map_err(|e| format!("environment_changed: open executable: {e}"))
}

fn read_build(mut file: std::fs::File) -> Result<Build, String> {
    let before = file_identity(&file);
    let mut hash = Sha256::new();
    let mut buffer = vec![0; 1024 * 1024];
    loop {
        let n = file
            .read(&mut buffer)
            .map_err(|e| format!("environment_changed: hash executable: {e}"))?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(Build {
        digest: format!("{:x}", hash.finalize()),
        // A file written during the read has no identity its digest belongs to.
        file: before.filter(|before| file_identity(&file).as_ref() == Some(before)),
    })
}

/// The digest of the executable at `path`. One process hashes one file once, however
/// many cases it runs.
pub(super) fn digest_of(path: &Path) -> Result<String, String> {
    let file = open(path)?;
    let mut last = last();
    if let Some(build) = last.as_ref()
        && build.file.is_some()
        && build.file == file_identity(&file)
    {
        return Ok(build.digest.clone());
    }
    let build = read_build(file)?;
    let digest = build.digest.clone();
    *last = Some(build);
    Ok(digest)
}

/// The file this process read `digest` from, for [`WORKER_EXECUTABLE`].
pub(super) fn hashed_file(digest: &str) -> Option<String> {
    let last = last();
    let build = last.as_ref().filter(|build| build.digest == digest)?;
    build.file.clone()
}

/// Whether the file at `path` is the build with `digest`. `hashed` is the file the
/// supervisor read that digest from ([`hashed_file`]): the same file is the same build,
/// and any other file is hashed.
pub(super) fn is_build(path: &Path, digest: &str, hashed: Option<&str>) -> Result<bool, String> {
    let file = open(path)?;
    if hashed.is_some() && file_identity(&file).as_deref() == hashed {
        return Ok(true);
    }
    Ok(read_build(file)?.digest == digest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_worker_hashes_the_executable_only_when_the_file_is_not_the_one_already_hashed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runner");
        std::fs::write(&path, "first build").unwrap();
        let digest = digest_of(&path).unwrap();
        assert_eq!(digest, super::super::digest(b"first build"));
        let hashed = hashed_file(&digest);
        assert_eq!(hashed.is_some(), cfg!(unix));
        assert_eq!(hashed_file("another digest"), None);
        let hashed = hashed.as_deref();

        // The digest is not compared for the same file, which shows it is not read again.
        assert_eq!(is_build(&path, "unread", hashed).unwrap(), cfg!(unix));
        // With no identity, or another one, the digest decides.
        for unknown in [None, Some("another file")] {
            assert!(is_build(&path, &digest, unknown).unwrap());
            assert!(!is_build(&path, "another digest", unknown).unwrap());
        }

        // The same length, written in place and then put in place.
        std::fs::write(&path, "other build").unwrap();
        assert!(!is_build(&path, &digest, hashed).unwrap());
        assert_ne!(digest_of(&path).unwrap(), digest);
        let next = dir.path().join("next");
        std::fs::write(&next, "third build").unwrap();
        std::fs::rename(&next, &path).unwrap();
        assert!(!is_build(&path, &digest, hashed).unwrap());

        // An equal copy is the same build, whatever file holds it.
        std::fs::write(&path, "first build").unwrap();
        assert!(is_build(&path, &digest, hashed).unwrap());
    }
}
