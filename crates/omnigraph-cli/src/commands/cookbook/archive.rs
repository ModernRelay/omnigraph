//! The cookbooks repository at the one commit this CLI pins, fetched as that
//! commit's tarball over HTTPS and unpacked into a directory of its own.

use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use super::Failure;

/// The repository the cookbooks come from: the one source of every cookbook.
pub(crate) const REPOSITORY: &str = "ModernRelay/omnigraph-cookbooks";

/// The commit of [`REPOSITORY`] this CLI reads. Bump it in a pull request,
/// as any pinned dependency: the `Test Workspace` job runs every cookbook at
/// the pinned commit through `init --cookbook`, so a bump that breaks one
/// fails there.
pub(crate) const COMMIT: &str = "c80ebb93f794931be19319e80af68b0b8cebcd7b";

/// Bounds on what one fetch reads. The pinned repository is under 1 MiB
/// compressed and 4 MiB unpacked.
const MAX_ARCHIVE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_UNPACKED_BYTES: u64 = 64 * 1024 * 1024;
const MAX_ENTRIES: usize = 10_000;
const CONNECT_DEADLINE: Duration = Duration::from_secs(10);
const DEADLINE: Duration = Duration::from_secs(120);

/// The pinned commit's tarball. GitHub serves it from this host without a
/// redirect, which the CLI's HTTP client never follows.
pub(crate) fn archive_url() -> String {
    format!("https://codeload.github.com/{REPOSITORY}/tar.gz/{COMMIT}")
}

/// The archive at `url`, read whole, within [`MAX_ARCHIVE_BYTES`] and
/// [`DEADLINE`], through the CLI's HTTP client and its transport rules.
pub(crate) async fn fetch(url: &str) -> Result<Vec<u8>, Failure> {
    let unavailable = |why: String| {
        Failure::retry(
            "cookbook_unavailable",
            format!("could not fetch the cookbooks from {url}: {why}"),
        )
    };
    let client = crate::operator_routing::http_builder(url)
        .and_then(|builder| {
            Ok(builder
                .connect_timeout(CONNECT_DEADLINE)
                .timeout(DEADLINE)
                .build()?)
        })
        .map_err(|error| unavailable(format!("{error:#}")))?;
    let mut response = client
        .get(url)
        .send()
        .await
        .map_err(|error| unavailable(error.to_string()))?;
    if !response.status().is_success() {
        return Err(unavailable(format!("HTTP {}", response.status())));
    }
    let mut archive = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| unavailable(error.to_string()))?
    {
        if (archive.len() + chunk.len()) as u64 > MAX_ARCHIVE_BYTES {
            return Err(unavailable(format!(
                "the archive exceeds {MAX_ARCHIVE_BYTES} bytes"
            )));
        }
        archive.extend_from_slice(&chunk);
    }
    Ok(archive)
}

/// Unpack a gzipped tarball's regular files into `into`, without the one
/// top-level directory every entry shares (`<repository>-<commit>/`).
/// Directories are created as files need them; links and other entry kinds
/// are skipped. An entry outside that directory, or one whose path leaves
/// it, refuses the archive.
pub(crate) fn unpack(archive: &[u8], into: &Path) -> Result<(), Failure> {
    let invalid = |why: String| {
        Failure::refused(
            "cookbook_invalid",
            format!("the cookbooks archive cannot be read: {why}"),
        )
    };
    let mut tarball = tar::Archive::new(flate2::read::GzDecoder::new(archive));
    let mut top: Option<PathBuf> = None;
    let mut unpacked = 0u64;
    let entries = tarball
        .entries()
        .map_err(|error| invalid(error.to_string()))?;
    for (index, entry) in entries.enumerate() {
        if index == MAX_ENTRIES {
            return Err(invalid(format!("it holds more than {MAX_ENTRIES} entries")));
        }
        let mut entry = entry.map_err(|error| invalid(error.to_string()))?;
        if !matches!(
            entry.header().entry_type(),
            tar::EntryType::Regular | tar::EntryType::Directory
        ) {
            continue;
        }
        let path = entry
            .path()
            .map_err(|error| invalid(error.to_string()))?
            .into_owned();
        let mut components = path.components();
        let Some(Component::Normal(first)) = components.next() else {
            return Err(invalid(format!(
                "entry '{}' is not relative",
                path.display()
            )));
        };
        match &top {
            Some(top) if top.as_os_str() != first => {
                return Err(invalid(format!(
                    "entry '{}' is outside '{}'",
                    path.display(),
                    top.display()
                )));
            }
            Some(_) => {}
            None => top = Some(PathBuf::from(first)),
        }
        let relative: PathBuf = components.as_path().to_path_buf();
        if relative
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
        {
            return Err(invalid(format!(
                "entry '{}' leaves the archive",
                path.display()
            )));
        }
        if entry.header().entry_type() == tar::EntryType::Directory
            || relative.as_os_str().is_empty()
        {
            continue;
        }
        unpacked = unpacked.saturating_add(entry.size());
        if unpacked > MAX_UNPACKED_BYTES {
            return Err(invalid(format!(
                "it unpacks to more than {MAX_UNPACKED_BYTES} bytes"
            )));
        }
        let destination = into.join(&relative);
        let mut write = || -> std::io::Result<()> {
            if let Some(parent) = destination.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut bytes = Vec::new();
            (&mut entry)
                .take(MAX_UNPACKED_BYTES)
                .read_to_end(&mut bytes)?;
            std::fs::write(&destination, bytes)
        };
        write().map_err(|error| {
            Failure::refused(
                "init_write_failed",
                format!(
                    "could not unpack '{}' into {}: {error}",
                    relative.display(),
                    into.display()
                ),
            )
        })?;
    }
    if top.is_none() {
        return Err(invalid("it holds no files".to_owned()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tarball(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut builder = tar::Builder::new(flate2::write::GzEncoder::new(
            Vec::new(),
            flate2::Compression::fast(),
        ));
        for (path, bytes) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_entry_type(tar::EntryType::Regular);
            builder.append_data(&mut header, path, *bytes).unwrap();
        }
        builder.into_inner().unwrap().finish().unwrap()
    }

    #[test]
    fn unpack_strips_the_shared_top_directory() {
        let archive = tarball(&[
            ("repo-abc/one/cluster.yaml", b"version: 1\n"),
            ("repo-abc/one/queries/q.gq", b"query q() {}\n"),
            ("repo-abc/README.md", b"readme\n"),
        ]);
        let into = tempfile::tempdir().unwrap();
        unpack(&archive, into.path()).unwrap();
        assert_eq!(
            std::fs::read(into.path().join("one/cluster.yaml")).unwrap(),
            b"version: 1\n"
        );
        assert!(into.path().join("one/queries/q.gq").is_file());
        assert!(into.path().join("README.md").is_file());
    }

    #[test]
    fn unpack_refuses_an_entry_beside_the_top_directory() {
        let archive = tarball(&[("repo-abc/one/a", b"a"), ("other/b", b"b")]);
        let into = tempfile::tempdir().unwrap();
        let failure = unpack(&archive, into.path()).unwrap_err();
        assert_eq!(failure.code, "cookbook_invalid");
        assert!(failure.message.contains("outside"), "{}", failure.message);
    }

    #[test]
    fn unpack_refuses_what_is_not_a_tarball() {
        let into = tempfile::tempdir().unwrap();
        let failure = unpack(b"not gzip", into.path()).unwrap_err();
        assert_eq!(failure.code, "cookbook_invalid");
    }

    /// The fetch reads one response through the CLI's own client: success
    /// returns its bytes, and any other status refuses as unavailable.
    #[tokio::test]
    async fn fetch_reads_the_body_and_refuses_a_failed_status() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for (status, body) in [("200 OK", "archive"), ("404 Not Found", "missing")] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0u8; 1024];
                let _ = socket.read(&mut request).await.unwrap();
                let reply = format!(
                    "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        let url = format!("http://{address}/archive.tar.gz");
        assert_eq!(fetch(&url).await.unwrap(), b"archive");
        let failure = fetch(&url).await.unwrap_err();
        assert_eq!(failure.code, "cookbook_unavailable");
        assert!(failure.message.contains("404"), "{}", failure.message);
        server.await.unwrap();
    }
}
