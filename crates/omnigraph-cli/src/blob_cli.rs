//! CLI-only shaping for graph-level Blob reads and writes.
//!
//! The engine and server own descriptor interpretation, snapshot fencing, and
//! bounded payload reads. This module keeps the command line's selector,
//! range, and error vocabulary identical across the embedded and served arms.

use std::fs::File;
use std::io::{self, Read, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};

use color_eyre::Report;
use color_eyre::eyre::{Result, eyre};
use omnigraph::db::{ReadTarget, SnapshotId};
use omnigraph::error::{ManifestErrorKind, OmniError};
use omnigraph::{BlobCell, BlobPrecondition, EntityKind as EngineEntityKind, ExternalBlobRef};
use omnigraph_api_types::{BlobReadQuery, BlobWriteQuery, EntityKind};
use reqwest::StatusCode;
use reqwest::header::{CONTENT_LENGTH, ETAG, HeaderMap, HeaderName};

const SNAPSHOT_ID_HEADER: HeaderName = HeaderName::from_static("omnigraph-snapshot-id");

/// A `--out` destination that is not touched until payload transfer starts.
///
/// `blob get` may leave a successfully delivered prefix after a mid-stream
/// failure, but a selector, range, or descriptor failure that transfers no
/// bytes must not truncate an existing destination. A successful empty Blob
/// reaches `flush` and therefore still creates/truncates the requested file.
pub(crate) struct DeferredOutputFile {
    path: PathBuf,
    file: Option<File>,
}

impl DeferredOutputFile {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self { path, file: None }
    }

    fn file(&mut self) -> io::Result<&mut File> {
        if self.file.is_none() {
            self.file = Some(File::create(&self.path)?);
        }
        Ok(self.file.as_mut().expect("file was just initialized"))
    }
}

impl Write for DeferredOutputFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.file()?.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file()?.flush()
    }
}

/// One optional CLI byte range, validated before graph or HTTP resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlobRangeRequest {
    start: u64,
    length: Option<u64>,
}

impl BlobRangeRequest {
    pub(crate) fn new(offset: Option<u64>, length: Option<u64>) -> Result<Option<Self>> {
        if offset.is_none() && length.is_none() {
            return Ok(None);
        }
        if length == Some(0) {
            return Err(eyre!("Blob range --length must be greater than zero"));
        }
        let start = offset.unwrap_or(0);
        if let Some(length) = length {
            start.checked_add(length).ok_or_else(|| {
                eyre!("Blob range overflows u64: offset {start}, length {length}")
            })?;
        }
        Ok(Some(Self { start, length }))
    }

    /// Convert to the one HTTP Range shape emitted by the CLI.
    pub(crate) fn header_value(self) -> String {
        match self.length {
            Some(length) => format!("bytes={}-{}", self.start, self.start + length - 1),
            None => format!("bytes={}-", self.start),
        }
    }

    /// Resolve against a managed representation length for embedded reads.
    pub(crate) fn resolve(self, total: u64) -> Result<Range<u64>> {
        if self.start >= total {
            return Err(eyre!("Blob range is not satisfiable"));
        }
        let end = match self.length {
            Some(length) => total.min(self.start + length),
            None => total,
        };
        Ok(self.start..end)
    }

    pub(crate) fn start(self) -> u64 {
        self.start
    }

    pub(crate) fn requested_length(self) -> Option<u64> {
        self.length
    }
}

pub(crate) fn blob_query(
    entity: EntityKind,
    type_name: String,
    id: String,
    property: String,
    branch: Option<String>,
    snapshot: Option<String>,
) -> BlobReadQuery {
    BlobReadQuery {
        entity,
        r#type: type_name,
        id,
        property,
        branch,
        snapshot,
    }
}

pub(crate) fn blob_read_target(query: &BlobReadQuery) -> ReadTarget {
    match query.snapshot.as_deref() {
        Some(snapshot) => ReadTarget::snapshot(SnapshotId::new(snapshot)),
        None => ReadTarget::branch(query.branch.as_deref().unwrap_or("main")),
    }
}

pub(crate) fn blob_cell(query: &BlobReadQuery) -> BlobCell {
    BlobCell {
        entity: match query.entity {
            EntityKind::Node => EngineEntityKind::Node,
            EntityKind::Edge => EngineEntityKind::Edge,
        },
        type_name: query.r#type.clone(),
        id: query.id.clone(),
        property: query.property.clone(),
    }
}

pub(crate) fn blob_url(base_url: &str, query: &BlobReadQuery) -> Result<String> {
    let entity = match query.entity {
        EntityKind::Node => "node",
        EntityKind::Edge => "edge",
    };
    let mut params = vec![
        ("entity", entity),
        ("type", query.r#type.as_str()),
        ("id", query.id.as_str()),
        ("property", query.property.as_str()),
    ];
    if let Some(branch) = query.branch.as_deref() {
        params.push(("branch", branch));
    }
    if let Some(snapshot) = query.snapshot.as_deref() {
        params.push(("snapshot", snapshot));
    }
    crate::helpers::remote_url(base_url, &["blob"], &params)
}

pub(crate) fn blob_write_query(
    entity: EntityKind,
    type_name: String,
    id: String,
    property: String,
    branch: Option<String>,
) -> BlobWriteQuery {
    BlobWriteQuery {
        entity,
        r#type: type_name,
        id,
        property,
        branch,
    }
}

pub(crate) fn blob_write_cell(query: &BlobWriteQuery) -> BlobCell {
    BlobCell {
        entity: match query.entity {
            EntityKind::Node => EngineEntityKind::Node,
            EntityKind::Edge => EngineEntityKind::Edge,
        },
        type_name: query.r#type.clone(),
        id: query.id.clone(),
        property: query.property.clone(),
    }
}

pub(crate) fn blob_write_url(base_url: &str, query: &BlobWriteQuery) -> Result<String> {
    let entity = match query.entity {
        EntityKind::Node => "node",
        EntityKind::Edge => "edge",
    };
    let mut params = vec![
        ("entity", entity),
        ("type", query.r#type.as_str()),
        ("id", query.id.as_str()),
        ("property", query.property.as_str()),
    ];
    if let Some(branch) = query.branch.as_deref() {
        params.push(("branch", branch));
    }
    crate::helpers::remote_url(base_url, &["blob"], &params)
}

/// Parse `--if-match` with the parser the server applies to the `If-Match`
/// header, so a malformed value is refused before any graph is addressed.
pub(crate) fn parse_if_match(raw: Option<&str>) -> Result<Option<BlobPrecondition>> {
    omnigraph_api_types::parse_blob_if_match(raw.map(str::as_bytes)).map_err(|error| eyre!(error))
}

/// The bytes one transfer chunk carries, and the most `blob put` holds in
/// memory at once while it spools or sends its input.
const PUT_CHUNK_BYTES: usize = 64 * 1024;

/// The description the CLI gives a put input that changed length between
/// capture and transfer.
const PUT_INPUT_CHANGED: &str = "the input changed size while it was read";

/// Where `blob put`'s bytes come from, for its error messages.
#[derive(Debug, Clone)]
enum PutSource {
    File(PathBuf),
    Stdin,
}

impl PutSource {
    fn read_error(&self, error: impl std::fmt::Display) -> Report {
        match self {
            Self::File(path) => eyre!("cannot read --file {}: {error}", path.display()),
            Self::Stdin => eyre!("cannot read stdin: {error}"),
        }
    }

    fn spool_error(&self, error: impl std::fmt::Display) -> Report {
        match self {
            Self::File(path) => eyre!(
                "cannot copy --file {} to a temporary file: {error}",
                path.display()
            ),
            Self::Stdin => eyre!("cannot copy stdin to a temporary file: {error}"),
        }
    }
}

/// `blob put`'s input, captured before any graph is addressed, with its exact
/// length known and within the put limit. A regular `--file` that reports a
/// length is used in place; stdin and any other file are copied once to an
/// anonymous temporary file, so the input is never held in memory and an
/// oversized or failing input is refused before the graph is addressed.
#[derive(Debug)]
pub(crate) struct PutInput {
    content: PutContent,
    source: PutSource,
}

#[derive(Debug)]
enum PutContent {
    /// Proven empty at capture. Nothing is read after it: a body with a zero
    /// Content-Length may complete without its transport ever polling it.
    Empty,
    /// A file expected to hold exactly `length` bytes.
    File {
        file: File,
        length: std::num::NonZeroU64,
    },
}

impl PutInput {
    fn captured(file: File, length: u64, source: PutSource) -> Self {
        let content = match std::num::NonZeroU64::new(length) {
            Some(length) => PutContent::File { file, length },
            None => PutContent::Empty,
        };
        Self { content, source }
    }
}

/// Capture `blob put`'s bytes from `--file` or stdin, never both, before any
/// graph is addressed. Input over the put limit is refused with the resource
/// the engine and the server report, without reading past one more byte;
/// an interactive stdin is refused rather than waited on.
pub(crate) fn open_put_input(
    file: Option<&Path>,
    stdin: &mut dyn Read,
    stdin_is_terminal: bool,
) -> Result<PutInput> {
    match file {
        Some(path) => {
            let source = PutSource::File(path.to_owned());
            let file = File::open(path).map_err(|error| source.read_error(error))?;
            let metadata = file.metadata().map_err(|error| source.read_error(error))?;
            let length = metadata.len();
            if !metadata.is_file() || length == 0 {
                // A pipe, a device or a directory has no length to declare,
                // and a regular file reporting zero bytes may still hold some
                // (procfs does). Read either to its end now, before dispatch.
                return spool_put_input(file, source);
            }
            if length > omnigraph::BLOB_WRITE_MAX_BYTES {
                return Err(put_input_too_large(length));
            }
            Ok(PutInput::captured(file, length, source))
        }
        None => {
            if stdin_is_terminal {
                return Err(eyre!(
                    "blob put reads its bytes from stdin; pipe them in or pass --file PATH"
                ));
            }
            spool_put_input(stdin, PutSource::Stdin)
        }
    }
}

fn put_input_too_large(actual: u64) -> Report {
    OmniError::resource_limit(
        omnigraph::BLOB_WRITE_PAYLOAD_RESOURCE,
        omnigraph::BLOB_WRITE_MAX_BYTES,
        actual,
    )
    .into()
}

/// Copy at most the put limit plus one byte of `input` to an anonymous
/// temporary file, one chunk at a time.
fn spool_put_input(mut input: impl Read, source: PutSource) -> Result<PutInput> {
    let limit = omnigraph::BLOB_WRITE_MAX_BYTES;
    let mut spool = tempfile::tempfile().map_err(|error| source.spool_error(error))?;
    let mut buffer = vec![0; PUT_CHUNK_BYTES];
    let mut length = 0_u64;
    while length <= limit {
        let want = usize::try_from(limit + 1 - length)
            .unwrap_or(usize::MAX)
            .min(buffer.len());
        let read = match input.read(&mut buffer[..want]) {
            Ok(0) => break,
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(source.read_error(error)),
        };
        length += read as u64;
        if length > limit {
            return Err(put_input_too_large(length));
        }
        spool
            .write_all(&buffer[..read])
            .map_err(|error| source.spool_error(error))?;
    }
    spool
        .flush()
        .and_then(|()| io::Seek::rewind(&mut spool))
        .map_err(|error| source.spool_error(error))?;
    Ok(PutInput::captured(spool, length, source))
}

impl PutInput {
    pub(crate) fn len(&self) -> u64 {
        match &self.content {
            PutContent::Empty => 0,
            PutContent::File { length, .. } => length.get(),
        }
    }

    /// The whole input for the embedded engine, which takes one buffer. It
    /// must still hold exactly the length captured.
    pub(crate) fn into_bytes(self) -> Result<bytes::Bytes> {
        let PutContent::File { file, length } = self.content else {
            return Ok(bytes::Bytes::new());
        };
        let length = length.get();
        let capacity = usize::try_from(length)
            .map_err(|_| self.source.read_error("the input does not fit in memory"))?;
        let mut buffer = Vec::with_capacity(capacity);
        file.take(length + 1)
            .read_to_end(&mut buffer)
            .map_err(|error| self.source.read_error(error))?;
        if buffer.len() as u64 != length {
            return Err(self.source.read_error(PUT_INPUT_CHANGED));
        }
        Ok(bytes::Bytes::from(buffer))
    }

    /// The input as a request body of exactly [`Self::len`] bytes, read one
    /// chunk at a time. A read failure, or an input that ends early or holds
    /// more than its length, fails the body before its last byte is yielded,
    /// so the receiver never holds a complete body; [`PutBodyFailure::take`]
    /// then names the cause. An empty input is a fixed empty body that reads
    /// nothing, so no failure can be recorded after it completes.
    pub(crate) fn into_body(self) -> (reqwest::Body, PutBodyFailure) {
        if matches!(self.content, PutContent::Empty) {
            let failure = PutBodyFailure {
                cause: std::sync::Arc::new(std::sync::Mutex::new(None)),
                source: self.source,
            };
            return (reqwest::Body::from(bytes::Bytes::new()), failure);
        }
        let (stream, failure) = self.into_stream();
        (reqwest::Body::wrap_stream(stream), failure)
    }

    fn into_stream(
        self,
    ) -> (
        impl futures::Stream<Item = io::Result<bytes::Bytes>> + Send + 'static,
        PutBodyFailure,
    ) {
        let failure = PutBodyFailure {
            cause: std::sync::Arc::new(std::sync::Mutex::new(None)),
            source: self.source,
        };
        let (file, remaining) = match self.content {
            PutContent::Empty => (None, 0),
            PutContent::File { file, length } => {
                (Some(tokio::fs::File::from_std(file)), length.get())
            }
        };
        let state = (file, remaining, failure.cause.clone());
        let stream =
            futures::stream::try_unfold(state, |(mut file, mut remaining, cause)| async move {
                // The final chunk was yielded only after its end was proven.
                let Some(reader) = file.as_mut().filter(|_| remaining > 0) else {
                    return Ok(None);
                };
                match next_put_chunk(reader, &mut remaining).await {
                    Ok(chunk) => Ok(Some((chunk, (file, remaining, cause)))),
                    Err(error) => {
                        let reported = io::Error::new(error.kind(), error.to_string());
                        *cause.lock().expect("put body failure poisoned") = Some(error);
                        Err(reported)
                    }
                }
            });
        (stream, failure)
    }
}

/// The next chunk of at most `remaining` bytes. The last chunk is yielded
/// only once the input is proven to end there.
async fn next_put_chunk(
    file: &mut tokio::fs::File,
    remaining: &mut u64,
) -> io::Result<bytes::Bytes> {
    use tokio::io::AsyncReadExt;
    let want = usize::try_from(*remaining)
        .unwrap_or(usize::MAX)
        .min(PUT_CHUNK_BYTES);
    let mut buffer = vec![0; want];
    let mut filled = 0;
    while filled < want {
        match file.read(&mut buffer[filled..]).await {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    PUT_INPUT_CHANGED,
                ));
            }
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    *remaining -= want as u64;
    if *remaining == 0 {
        let mut probe = [0_u8; 1];
        loop {
            match file.read(&mut probe).await {
                Ok(0) => break,
                Ok(_) => return Err(io::Error::other(PUT_INPUT_CHANGED)),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }
    Ok(bytes::Bytes::from(buffer))
}

/// Why a put body stopped early, once its stream failed.
#[derive(Debug)]
pub(crate) struct PutBodyFailure {
    cause: std::sync::Arc<std::sync::Mutex<Option<io::Error>>>,
    source: PutSource,
}

impl PutBodyFailure {
    /// The input failure that cut the body short, if one did.
    pub(crate) fn take(&self) -> Option<Report> {
        self.cause
            .lock()
            .expect("put body failure poisoned")
            .take()
            .map(|error| self.source.read_error(error))
    }
}

pub(crate) fn whole_external_uri(reference: &ExternalBlobRef) -> Result<&str> {
    reference
        .whole_object_uri()
        .map_err(|_| eyre!("Blob delivery failed"))
}

pub(crate) fn map_embedded_blob_error(error: OmniError) -> Report {
    match error {
        OmniError::Manifest(manifest) => match manifest.kind {
            ManifestErrorKind::NotFound => eyre!("Blob cell not found"),
            ManifestErrorKind::BadRequest => eyre!("invalid Blob selector"),
            ManifestErrorKind::Conflict => eyre!("Blob read target changed; retry the command"),
            ManifestErrorKind::Internal => eyre!("Blob delivery failed"),
        },
        OmniError::BlobRangeNotSatisfiable { .. } => {
            eyre!("Blob range is not satisfiable")
        }
        OmniError::ResourceLimitExceeded { .. } => eyre!("Blob read range exceeds the limit"),
        OmniError::BlobIntegrity { .. }
        | OmniError::Storage(_)
        | OmniError::DataFusion(_)
        | OmniError::Io(_) => eyre!("Blob delivery failed"),
        OmniError::Policy(_) => eyre!("Blob read is forbidden"),
        _ => eyre!("Blob read failed"),
    }
}

pub(crate) fn remote_blob_error(
    status: StatusCode,
    missing: Option<&crate::helpers::MissingCredential>,
) -> Report {
    let message = match status {
        StatusCode::BAD_REQUEST => "invalid Blob selector".to_string(),
        StatusCode::UNAUTHORIZED => "Blob read requires authentication".to_string(),
        StatusCode::FORBIDDEN => "Blob read is forbidden".to_string(),
        StatusCode::NOT_FOUND => "Blob cell not found".to_string(),
        StatusCode::CONFLICT => "Blob read target changed; retry the command".to_string(),
        StatusCode::RANGE_NOT_SATISFIABLE => "Blob range is not satisfiable".to_string(),
        StatusCode::INTERNAL_SERVER_ERROR => "Blob delivery failed".to_string(),
        other => format!("Blob server request failed with status {other}"),
    };
    eyre!(
        "{}",
        crate::helpers::with_missing_credential(message, missing)
    )
}

#[derive(Debug)]
pub(crate) struct ManagedResponseHeaders {
    pub(crate) length: u64,
    pub(crate) etag: String,
    pub(crate) snapshot_id: String,
}

pub(crate) fn managed_response_headers(headers: &HeaderMap) -> Result<ManagedResponseHeaders> {
    let length = required_header(headers, &CONTENT_LENGTH, "Content-Length")?
        .parse::<u64>()
        .map_err(|_| eyre!("Blob server returned an invalid Content-Length"))?;
    let etag = required_header(headers, &ETAG, "ETag")?.to_string();
    if etag.starts_with("W/") || etag.len() < 2 || !etag.starts_with('"') || !etag.ends_with('"') {
        return Err(eyre!("Blob server returned an invalid strong ETag"));
    }
    let snapshot_id = required_header(headers, &SNAPSHOT_ID_HEADER, "Omnigraph-Snapshot-Id")?;
    if snapshot_id.is_empty() {
        return Err(eyre!("Blob server returned an empty resolved snapshot id"));
    }
    Ok(ManagedResponseHeaders {
        length,
        etag,
        snapshot_id: snapshot_id.to_string(),
    })
}

pub(crate) fn external_response_headers(headers: &HeaderMap) -> Result<(String, String)> {
    let uri = required_header(headers, &reqwest::header::LOCATION, "Location")?;
    let snapshot_id = required_header(headers, &SNAPSHOT_ID_HEADER, "Omnigraph-Snapshot-Id")?;
    if uri.is_empty() || snapshot_id.is_empty() {
        return Err(eyre!("Blob server returned incomplete external metadata"));
    }
    Ok((uri.to_string(), snapshot_id.to_string()))
}

fn required_header<'a>(headers: &'a HeaderMap, name: &HeaderName, label: &str) -> Result<&'a str> {
    headers
        .get(name)
        .ok_or_else(|| eyre!("Blob server response omitted {label}"))?
        .to_str()
        .map_err(|_| eyre!("Blob server returned a non-text {label}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct InterruptedInput<'a> {
        remaining: &'a [u8],
        interrupted: bool,
    }

    impl Read for InterruptedInput<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if !self.interrupted {
                self.interrupted = true;
                return Err(io::ErrorKind::Interrupted.into());
            }
            self.remaining.read(buffer)
        }
    }

    struct UnreadInput;

    impl Read for UnreadInput {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            panic!("stdin must not be read");
        }
    }

    fn captured(input: PutInput) -> Vec<u8> {
        input.into_bytes().unwrap().to_vec()
    }

    #[test]
    fn put_input_preserves_empty_and_binary_stdin_after_interruption() {
        for input in [b"".as_slice(), b"\0\xff\nblob\r\n".as_slice()] {
            let mut stdin = InterruptedInput {
                remaining: input,
                interrupted: false,
            };
            let spooled = open_put_input(None, &mut stdin, false).unwrap();
            assert_eq!(spooled.len(), input.len() as u64);
            assert_eq!(captured(spooled), input);
            assert!(stdin.interrupted);
            assert!(stdin.remaining.is_empty());
        }
    }

    #[test]
    fn put_input_spools_short_reads_whole() {
        struct ShortReads<'a>(&'a [u8]);
        impl Read for ShortReads<'_> {
            fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
                let count = self.0.len().min(buffer.len()).min(3);
                buffer[..count].copy_from_slice(&self.0[..count]);
                self.0 = &self.0[count..];
                Ok(count)
            }
        }
        let input: Vec<u8> = (0..=255).cycle().take(PUT_CHUNK_BYTES + 7).collect();
        let spooled = open_put_input(None, &mut ShortReads(&input), false).unwrap();
        assert_eq!(spooled.len(), input.len() as u64);
        assert_eq!(captured(spooled), input);
    }

    #[test]
    fn put_input_refuses_terminal_before_reading_and_file_ignores_stdin() {
        assert_eq!(
            open_put_input(None, &mut UnreadInput, true)
                .unwrap_err()
                .to_string(),
            "blob put reads its bytes from stdin; pipe them in or pass --file PATH"
        );

        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(b"file\0bytes").unwrap();
        assert_eq!(
            captured(open_put_input(Some(file.path()), &mut UnreadInput, true).unwrap()),
            b"file\0bytes".as_slice()
        );
    }

    #[test]
    fn put_input_stops_at_the_existing_limit_plus_one_byte() {
        struct CountingInput {
            remaining: u64,
            read: u64,
        }

        impl Read for CountingInput {
            fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
                let count = self.remaining.min(buffer.len() as u64) as usize;
                buffer[..count].fill(b'b');
                self.remaining -= count as u64;
                self.read += count as u64;
                Ok(count)
            }
        }

        let limit = omnigraph::BLOB_WRITE_MAX_BYTES;
        for length in [limit, limit + 2] {
            let mut stdin = CountingInput {
                remaining: length,
                read: 0,
            };
            let result = open_put_input(None, &mut stdin, false);
            if length == limit {
                let spooled = result.unwrap();
                assert_eq!(spooled.len(), limit);
                assert_eq!(stdin.read, limit);
                assert_eq!(spooled.into_bytes().unwrap().len() as u64, limit);
            } else {
                assert_limit_refusal(result.unwrap_err(), limit + 1);
                assert_eq!(stdin.read, limit + 1);
                assert_eq!(stdin.remaining, 1, "the oversized suffix stays unread");
            }
        }
    }

    fn assert_limit_refusal(error: Report, expected: u64) {
        let limit = omnigraph::BLOB_WRITE_MAX_BYTES;
        assert!(
            matches!(
                error.downcast_ref::<OmniError>(),
                Some(OmniError::ResourceLimitExceeded {
                    resource,
                    limit: reported_limit,
                    actual,
                }) if resource == omnigraph::BLOB_WRITE_PAYLOAD_RESOURCE
                    && *reported_limit == limit
                    && *actual == expected
            ),
            "{error:?}"
        );
    }

    #[test]
    fn put_input_refuses_an_oversized_regular_file_from_its_length() {
        let limit = omnigraph::BLOB_WRITE_MAX_BYTES;
        for length in [limit, limit + 1] {
            let file = tempfile::NamedTempFile::new().unwrap();
            file.as_file().set_len(length).unwrap();
            let result = open_put_input(Some(file.path()), &mut UnreadInput, false);
            if length == limit {
                assert_eq!(result.unwrap().len(), limit);
            } else {
                assert_limit_refusal(result.unwrap_err(), limit + 1);
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn put_input_spools_non_regular_files_and_refuses_unreadable_ones() {
        let device = open_put_input(Some(Path::new("/dev/null")), &mut UnreadInput, false);
        assert_eq!(captured(device.unwrap()), b"");
        let directory = tempfile::tempdir().unwrap();
        let error = open_put_input(Some(directory.path()), &mut UnreadInput, false)
            .unwrap_err()
            .to_string();
        assert!(
            error.starts_with(&format!(
                "cannot read --file {}: ",
                directory.path().display()
            )),
            "{error}"
        );
    }

    #[test]
    fn put_input_read_failure_does_not_accept_a_delivered_prefix() {
        struct FailedInput;

        impl Read for FailedInput {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("input closed"))
            }
        }

        let mut stdin = b"prefix".as_slice().chain(FailedInput);
        assert_eq!(
            open_put_input(None, &mut stdin, false)
                .unwrap_err()
                .to_string(),
            "cannot read stdin: input closed"
        );
    }

    /// Drain a put body; return its chunks and the error that ended it.
    async fn drain(input: PutInput) -> (Vec<bytes::Bytes>, Option<io::Error>, Option<String>) {
        drain_with(input, || {}).await
    }

    /// [`drain`], running `after_first` once the first chunk is yielded.
    async fn drain_with(
        input: PutInput,
        after_first: impl FnOnce(),
    ) -> (Vec<bytes::Bytes>, Option<io::Error>, Option<String>) {
        use futures::StreamExt;
        let (stream, failure) = input.into_stream();
        let mut stream = std::pin::pin!(stream);
        let mut chunks = Vec::new();
        let mut error = None;
        let mut after_first = Some(after_first);
        while let Some(item) = stream.next().await {
            match item {
                Ok(chunk) => {
                    chunks.push(chunk);
                    if let Some(after_first) = after_first.take() {
                        after_first();
                    }
                }
                Err(failed) => {
                    error = Some(failed);
                    assert!(stream.next().await.is_none(), "a failed body ends");
                    break;
                }
            }
        }
        (chunks, error, failure.take().map(|cause| cause.to_string()))
    }

    #[tokio::test]
    async fn put_body_streams_exact_bytes_in_bounded_chunks() {
        for length in [0, 1, PUT_CHUNK_BYTES, 3 * PUT_CHUNK_BYTES + 5] {
            let bytes: Vec<u8> = (0..length).map(|index| (index % 251) as u8).collect();
            let mut file = tempfile::NamedTempFile::new().unwrap();
            file.write_all(&bytes).unwrap();
            let input = open_put_input(Some(file.path()), &mut UnreadInput, false).unwrap();
            let (chunks, error, cause) = drain(input).await;
            assert!(error.is_none() && cause.is_none(), "{length}: {error:?}");
            assert!(chunks.iter().all(|chunk| chunk.len() <= PUT_CHUNK_BYTES));
            assert_eq!(chunks.concat(), bytes, "{length}");
        }
    }

    #[tokio::test]
    async fn put_body_fails_before_its_last_byte_when_the_file_changes() {
        let length = 2 * PUT_CHUNK_BYTES + 3;
        for (label, change) in [("shrunk", length as u64 - 1), ("grown", length as u64 + 1)] {
            for mid_stream in [false, true] {
                let mut file = tempfile::NamedTempFile::new().unwrap();
                file.write_all(&vec![9; length]).unwrap();
                let input = open_put_input(Some(file.path()), &mut UnreadInput, false).unwrap();
                assert_eq!(input.len(), length as u64);
                let resize = || file.as_file().set_len(change).unwrap();
                let (chunks, error, cause) = if mid_stream {
                    drain_with(input, resize).await
                } else {
                    resize();
                    drain(input).await
                };
                let delivered: usize = chunks.iter().map(bytes::Bytes::len).sum();
                assert!(
                    delivered < length,
                    "{label}: a changed input never yields a complete body"
                );
                assert!(error.is_some(), "{label}");
                assert_eq!(
                    cause.as_deref(),
                    Some(
                        format!(
                            "cannot read --file {}: {PUT_INPUT_CHANGED}",
                            file.path().display()
                        )
                        .as_str()
                    ),
                    "{label}"
                );
            }
        }
    }

    /// A file that reports zero bytes is read to its end at capture, before
    /// any dispatch. Proven empty, it becomes a fixed empty body that reads
    /// nothing later, so its growth after capture can neither reach the body
    /// nor record a failure after the transport completed the request.
    #[test]
    fn put_input_preflights_a_zero_length_file_before_dispatch() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let input = open_put_input(Some(file.path()), &mut UnreadInput, false).unwrap();
        assert!(matches!(input.content, PutContent::Empty));
        std::fs::write(file.path(), b"grown").unwrap();
        let (body, failure) = input.into_body();
        assert_eq!(body.as_bytes(), Some(&[][..]), "a fixed body, not a stream");
        assert!(failure.take().is_none());
        let reopened = open_put_input(Some(file.path()), &mut UnreadInput, false).unwrap();
        assert_eq!(reopened.into_bytes().unwrap(), b"grown".as_slice());

        // A regular file whose metadata reports zero bytes but which holds
        // some (procfs) is captured whole rather than sent empty.
        #[cfg(target_os = "linux")]
        {
            let path = Path::new("/proc/self/status");
            assert_eq!(std::fs::metadata(path).unwrap().len(), 0);
            let input = open_put_input(Some(path), &mut UnreadInput, false).unwrap();
            assert!(input.len() > 0);
            assert!(input.into_bytes().unwrap().starts_with(b"Name:"));
        }
    }

    #[test]
    fn put_input_into_bytes_refuses_a_changed_file() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(b"four").unwrap();
        let input = open_put_input(Some(file.path()), &mut UnreadInput, false).unwrap();
        file.write_all(b"+").unwrap();
        assert!(
            input
                .into_bytes()
                .unwrap_err()
                .to_string()
                .ends_with(PUT_INPUT_CHANGED)
        );
    }

    #[test]
    fn range_flags_reject_zero_and_overflow_before_resolution() {
        assert!(BlobRangeRequest::new(None, Some(0)).is_err());
        assert!(BlobRangeRequest::new(Some(u64::MAX), Some(1)).is_err());
    }

    #[test]
    fn range_flags_resolve_open_and_clamped_shapes() {
        let open = BlobRangeRequest::new(Some(2), None).unwrap().unwrap();
        assert_eq!(open.header_value(), "bytes=2-");
        assert_eq!(open.resolve(6).unwrap(), 2..6);

        let clamped = BlobRangeRequest::new(Some(2), Some(99)).unwrap().unwrap();
        assert_eq!(clamped.header_value(), "bytes=2-100");
        assert_eq!(clamped.resolve(6).unwrap(), 2..6);
    }

    #[test]
    fn external_delivery_reports_only_whole_object_descriptors() {
        let whole = ExternalBlobRef {
            uri: "s3://example/blob.bin".to_string(),
            offset: 0,
            length: None,
        };
        assert_eq!(whole_external_uri(&whole).unwrap(), whole.uri);

        for ranged in [
            ExternalBlobRef {
                uri: whole.uri.clone(),
                offset: 1,
                length: None,
            },
            ExternalBlobRef {
                uri: whole.uri.clone(),
                offset: 0,
                length: Some(8),
            },
        ] {
            assert_eq!(
                whole_external_uri(&ranged).unwrap_err().to_string(),
                "Blob delivery failed",
                "a ranged descriptor must fail rather than widen to its whole object"
            );
        }
    }

    #[test]
    fn remote_conflict_matches_embedded_target_change_diagnostic() {
        assert_eq!(
            remote_blob_error(StatusCode::CONFLICT, None).to_string(),
            "Blob read target changed; retry the command"
        );
    }

    #[test]
    fn remote_unauthorized_names_the_missing_credential() {
        use crate::helpers::MissingCredential;
        for (missing, hint, expected) in [
            (
                MissingCredential::AnonymousTarget("prod".into()),
                "target `prod` uses anonymous authentication: configure a token or exec provider; for a token provider with source: store, run `omnigraph credentials set --target prod --stdin`",
                serde_json::json!({"target":"prod","auth":"anonymous"}),
            ),
            (
                MissingCredential::Unbound {
                    server_root: "https://graph.example".into(),
                    config: None,
                },
                "no credential is bound to https://graph.example: declare a server target and explicit auth provider under `targets:` in ~/.omnigraph/config.yaml; select it with --target",
                serde_json::json!({"unbound":"https://graph.example"}),
            ),
        ] {
            assert_eq!(
                remote_blob_error(StatusCode::UNAUTHORIZED, Some(&missing)).to_string(),
                format!("Blob read requires authentication\n{hint}")
            );
            let mut serialized = serde_json::to_value(&missing).unwrap();
            assert_eq!(
                serialized.as_object_mut().unwrap().remove("hint"),
                Some(serde_json::json!(hint))
            );
            assert_eq!(serialized, expected);
        }
    }
}
