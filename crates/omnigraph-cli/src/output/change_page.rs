//! A change is indivisible. On a solo overflow page hold encoded
//! suffixes in a bounded anonymous file while validating the ordinary DTO
//! and its trailer. No cursor or output reaches the caller on an incomplete
//! response. Drop the file when the command advances to its next page.
use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::Range;

use color_eyre::eyre::{Result, bail, eyre};
use omnigraph::error::OmniError;
use omnigraph_api_types::{ChangeFeedOutput, CommitChangesOutput, DiffOutput};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use crate::graph_http::{GraphHttpClient, RequestDeadline};
use crate::helpers::{apply_bearer_token, remote_response_json_bounded};

const CHUNK: usize = 64 * 1024;
const PREFIX: &[u8] = b"\"base64:";

fn invalid() -> color_eyre::Report {
    eyre!("invalid managed data response")
}
fn exceeded() -> color_eyre::Report {
    eyre!("managed data response exceeds 8 MiB")
}

pub(crate) struct Received<T> {
    pub(super) page: T,
    pub(super) payloads: Option<Payloads>,
}

impl<T> From<T> for Received<T> {
    fn from(page: T) -> Self {
        Self {
            page,
            payloads: None,
        }
    }
}

pub(crate) trait ChangePage: DeserializeOwned {
    const FEED: bool;
    fn next(&self) -> Option<&str>;

    fn valid_continuation(&self) -> bool {
        self.next().is_none_or(|t| !t.is_empty())
    }
}

impl ChangePage for CommitChangesOutput {
    const FEED: bool = false;
    fn next(&self) -> Option<&str> {
        self.next_page_token.as_deref()
    }
}
impl ChangePage for DiffOutput {
    const FEED: bool = false;
    fn next(&self) -> Option<&str> {
        self.next_page_token.as_deref()
    }
}

impl ChangePage for ChangeFeedOutput {
    const FEED: bool = true;

    fn valid_continuation(&self) -> bool {
        match (self.next(), self.cursor.as_deref(), self.caught_up) {
            (Some(token), None, None) => !token.is_empty(),
            (None, Some(cursor), Some(_)) => !cursor.is_empty(),
            _ => false,
        }
    }
    fn next(&self) -> Option<&str> {
        self.next_page_token.as_deref()
    }
}

impl<T: ChangePage> Received<T> {
    // A feed may continue a split block or checkpoint a whole one.
    // Validate that choice before the output stream sees either field.
    fn checked(page: T, payloads: Option<Payloads>) -> Result<Self> {
        if !page.valid_continuation() {
            return Err(invalid());
        }
        Ok(Self { page, payloads })
    }

    pub(crate) fn next_page_token(&self) -> Option<String> {
        self.page.next().map(str::to_owned)
    }
}
impl Received<ChangeFeedOutput> {
    pub(crate) fn checkpoint(&self) -> (Option<&str>, Option<bool>) {
        (self.page.cursor.as_deref(), self.page.caught_up)
    }
}

fn page_request(
    http: &GraphHttpClient,
    url: String,
    token: Option<&str>,
) -> Result<reqwest::RequestBuilder> {
    // Even a page of one update must transfer both complete images.
    let request = http.request_within(reqwest::Method::GET, url, RequestDeadline::Data)?;
    Ok(apply_bearer_token(request, token))
}

pub(crate) async fn receive<T: ChangePage>(
    http: &GraphHttpClient,
    url: String,
    token: Option<&str>,
    limit: Option<usize>,
    max_spool_bytes: u64,
) -> Result<Received<T>> {
    let mut response = http.send(page_request(http, url, token)?).await?;
    if !response.status().is_success() {
        return remote_response_json_bounded::<T>(response, token, limit)
            .await
            .and_then(|page| Received::checked(page, None));
    }
    if let (Some(max), Some(size)) = (limit, response.content_length()) {
        // The header gives the whole page length. It cannot identify the
        // split between metadata and encoded fields.
        let combined = (max as u64).saturating_add(max_spool_bytes);
        if size > combined {
            return Err(OmniError::resource_limit(
                "change page bytes (metadata plus --max-spool-bytes)",
                combined,
                size,
            )
            .into());
        }
    }
    let mut input = Input::new(limit, max_spool_bytes);
    while let Some(bytes) = response.chunk().await? {
        input.push(&bytes).await?;
    }
    input.finish().await
}

// Keep the common case in memory. Once a single change exceeds the
// transport budget, withhold output through EOF and validate its slots.
// Local and direct reads have no separate managed metadata limit.
struct Input {
    limit: Option<usize>,
    max_spool_bytes: u64,
    prefix: Vec<u8>,
    spill: Option<Reader>,
}
impl Input {
    fn new(limit: Option<usize>, max_spool_bytes: u64) -> Self {
        Self {
            limit,
            max_spool_bytes,
            prefix: Vec::new(),
            spill: None,
        }
    }
    async fn push(&mut self, bytes: &[u8]) -> Result<()> {
        if let Some(reader) = self.spill.as_mut() {
            return reader.push(bytes).await;
        }
        let threshold = self.limit.unwrap_or(crate::client::MANAGED_JSON_BYTES);
        if bytes.len() <= threshold - self.prefix.len() {
            self.prefix.extend_from_slice(bytes);
            return Ok(());
        }
        let mut reader = Reader::new(self.limit, self.max_spool_bytes);
        reader.push(&self.prefix).await?;
        self.prefix = Vec::new();
        reader.push(bytes).await?;
        self.spill = Some(reader);
        Ok(())
    }

    async fn finish<T: ChangePage>(self) -> Result<Received<T>> {
        if let Some(reader) = self.spill {
            return reader.finish().await;
        }
        let page = serde_json::from_slice::<T>(&self.prefix).map_err(|_| invalid())?;
        Received::checked(page, None)
    }
}

/// Drive the SDK writer and the same decoder as HTTP in the caller's
/// task. The one-slot channel permits one frame of read-ahead. An error
/// on either side immediately drops the other future, including its pins.
pub(crate) async fn receive_embedded<T: ChangePage, Fut>(
    max_spool_bytes: u64,
    write: impl FnOnce(tokio::sync::mpsc::Sender<Vec<u8>>) -> Fut,
) -> Result<Received<T>>
where
    Fut: Future<Output = omnigraph::error::Result<()>>,
{
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let writer = async { write(tx).await.map_err(color_eyre::Report::from) };
    let reader = async {
        let mut input = Input::new(None, max_spool_bytes);
        while let Some(chunk) = rx.recv().await {
            input.push(&chunk).await?;
        }
        input.finish().await
    };
    let (_, page) = tokio::try_join!(writer, reader)?;
    Ok(page)
}

pub(crate) async fn send_chunk(
    tx: tokio::sync::mpsc::Sender<Vec<u8>>,
    chunk: Vec<u8>,
) -> omnigraph::error::Result<()> {
    tx.send(chunk)
        .await
        .map_err(|_| std::io::Error::other("change consumer stopped").into())
}

// This only locates candidate strings. Serde validates both the document
// and the exact positions of the displaced fields before any output.
struct Reader {
    max: Option<usize>,
    max_spool_bytes: u64,
    frame: Vec<u8>,
    start: Option<usize>,
    escaped: bool,
    scratch: Option<tokio::io::BufWriter<tokio::fs::File>>,
    written: u64,
    ranges: HashMap<usize, Range<u64>>,
    pending: Option<(usize, u64)>,
    buffer: Vec<u8>,
    decoded: Vec<u8>,
}

impl Reader {
    fn new(max: Option<usize>, max_spool_bytes: u64) -> Self {
        Self {
            max,
            max_spool_bytes,
            frame: Vec::new(),
            start: None,
            escaped: false,
            scratch: None,
            written: 0,
            ranges: HashMap::new(),
            pending: None,
            buffer: Vec::with_capacity(CHUNK),
            decoded: vec![0; CHUNK / 4 * 3],
        }
    }

    async fn push(&mut self, mut chunk: &[u8]) -> Result<()> {
        while !chunk.is_empty() {
            if let Some((at, offset)) = self.pending {
                let n = chunk.len().min(CHUNK - self.buffer.len());
                // Inspect one byte beyond a full quartet for end padding.
                // An escape is ordinary JSON and stays in the metadata.
                let special = chunk[..chunk.len().min(n + 1)]
                    .iter()
                    .position(|&c| matches!(c, b'"' | b'\\'));
                let take = special.unwrap_or(n);
                self.buffer.extend_from_slice(&chunk[..take]);
                chunk = &chunk[take..];
                if chunk.is_empty() {
                    break;
                }
                let last = chunk[0] == b'"';
                if chunk[0] == b'\\' || !self.canonical(last) {
                    if self.written != offset {
                        self.restore(offset..self.written).await?;
                        self.scratch
                            .as_mut()
                            .ok_or_else(invalid)?
                            .seek(SeekFrom::Start(offset))
                            .await?;
                        self.written = offset;
                    }
                    self.frame.append(&mut self.buffer);
                    self.start = Some(at);
                    self.pending = None;
                    continue;
                }
                self.transfer().await?;
                if last {
                    if self.written != offset {
                        self.ranges.insert(at, offset..self.written);
                    }
                    self.frame.push(b'"');
                    self.pending = None;
                    chunk = &chunk[1..];
                }
                continue;
            }

            let byte = chunk[0];
            chunk = &chunk[1..];
            self.frame.push(byte);
            if self.escaped {
                self.escaped = false;
            } else if byte == b'"' {
                self.start = if self.start.is_some() {
                    None
                } else {
                    Some(self.frame.len() - 1)
                };
            } else if self.start.is_some() && byte == b'\\' {
                self.escaped = true;
            }
            // Input switches to this reader by total page size. A
            // change may exceed the limit through any number of small
            // fields. CHUNK controls I/O and never eligibility.
            if let Some(at) = self.start
                && self.frame[at..] == *PREFIX
            {
                self.pending = Some((at, self.written));
                self.start = None;
                self.escaped = false;
            }
            if self.max.is_some_and(|n| self.frame.len() > n) {
                return Err(exceeded());
            }
        }
        Ok(())
    }

    // A string is not typed by its prefix. Only a canonical suffix in
    // a direct image property qualifies for the extra page allowance.
    fn canonical(&mut self, last: bool) -> bool {
        use base64::Engine as _;
        (last || !self.buffer.ends_with(b"="))
            && base64::engine::general_purpose::STANDARD
                .decode_slice(&self.buffer, &mut self.decoded)
                .is_ok()
    }

    async fn restore(&mut self, range: Range<u64>) -> Result<()> {
        let n = usize::try_from(range.end - range.start).map_err(|_| exceeded())?;
        let start = self.frame.len();
        let end = start.checked_add(n).ok_or_else(exceeded)?;
        if self.max.is_some_and(|limit| end > limit) {
            return Err(exceeded());
        }
        // Seeking flushes any buffered writes before the read.
        let scratch = self.scratch.as_mut().ok_or_else(invalid)?;
        scratch.seek(SeekFrom::Start(range.start)).await?;
        self.frame.resize(end, 0);
        scratch.read_exact(&mut self.frame[start..]).await?;
        Ok(())
    }

    async fn transfer(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let size = self
            .written
            .checked_add(self.buffer.len() as u64)
            .ok_or_else(|| eyre!("change page scratch size exceeds u64"))?;
        if size > self.max_spool_bytes {
            return Err(OmniError::resource_limit(
                "change page scratch budget (--max-spool-bytes)",
                self.max_spool_bytes,
                size,
            )
            .into());
        }
        // An ordinary page can cross the parsing threshold without
        // needing a temporary file. Open one only for admitted bytes.
        let scratch = match &mut self.scratch {
            Some(writer) => writer,
            slot @ None => slot.insert(tokio::io::BufWriter::with_capacity(
                CHUNK,
                tokio::fs::File::from_std(tempfile::tempfile()?),
            )),
        };
        scratch.write_all(&self.buffer).await?;
        self.written = size;
        self.buffer.clear();
        Ok(())
    }

    async fn finish<T: ChangePage>(mut self) -> Result<Received<T>> {
        if self.pending.is_some() {
            return Err(invalid());
        }
        let mut fields = Fields::default();
        if !self.ranges.is_empty() {
            let frame = std::str::from_utf8(&self.frame).map_err(|_| invalid())?;
            let shape = if T::FEED { Shape::Feed } else { Shape::Block };
            for (field, offset) in fields_in(frame, shape)? {
                if let Some(range) = self.ranges.remove(&offset.start) {
                    fields.insert(field, range);
                }
            }
            // IDs, endpoints and nested strings can have exactly the
            // same spelling. Restore them before deserializing the DTO.
            if !self.ranges.is_empty() {
                let mut extra = std::mem::take(&mut self.ranges)
                    .into_iter()
                    .collect::<Vec<_>>();
                extra.sort_unstable_by_key(|(at, _)| *at);
                let frame = std::mem::take(&mut self.frame);
                let mut start = 0;
                for (at, range) in extra {
                    let end = at + PREFIX.len();
                    self.frame.extend_from_slice(&frame[start..end]);
                    self.restore(range).await?;
                    start = end;
                }
                self.frame.extend_from_slice(&frame[start..]);
            }
        }
        if self
            .max
            .is_some_and(|n| self.frame.len() > n || fields.is_empty())
        {
            return Err(exceeded());
        }
        let page = serde_json::from_slice::<T>(&self.frame).map_err(|_| invalid())?;
        if fields.is_empty() {
            return Received::checked(page, None);
        }

        let mut scratch = self.scratch.ok_or_else(invalid)?;
        scratch.flush().await?;
        let file = scratch.into_inner().into_std().await;
        Received::checked(page, Some(Payloads { file, fields }))
    }
}

#[derive(Deserialize)]
struct Feed<'a> {
    #[serde(borrow)]
    blocks: Vec<Block<'a>>,
}
#[derive(Deserialize)]
struct Block<'a> {
    #[serde(borrow)]
    changes: Vec<Change<'a>>,
}
#[derive(Deserialize)]
struct Change<'a> {
    #[serde(borrow)]
    before: Option<Image<'a>>,
    #[serde(borrow)]
    after: Option<Image<'a>>,
}
#[derive(Deserialize)]
struct Image<'a> {
    #[serde(borrow)]
    properties: HashMap<String, &'a RawValue>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Side {
    Before,
    After,
}
#[derive(PartialEq, Eq, Hash)]
struct Field(Side, String);
type Fields = HashMap<Field, Range<u64>>;

pub(super) enum Shape {
    Feed,
    Block,
    Entity,
}

fn fields_in(json: &str, shape: Shape) -> Result<Vec<(Field, Range<usize>)>> {
    let change = match shape {
        Shape::Entity => serde_json::from_str::<Change<'_>>(json).map_err(|_| invalid())?,
        shape => {
            let blocks = match shape {
                Shape::Feed => {
                    serde_json::from_str::<Feed<'_>>(json)
                        .map_err(|_| invalid())?
                        .blocks
                }
                _ => vec![serde_json::from_str::<Block<'_>>(json).map_err(|_| invalid())?],
            };
            let mut changes = blocks.into_iter().flat_map(|b| b.changes);
            let change = changes.next().ok_or_else(invalid)?;
            if changes.next().is_some() {
                return Err(invalid());
            }
            change
        }
    };
    let mut slots = Vec::new();
    for (side, image) in [(Side::Before, change.before), (Side::After, change.after)] {
        if let Some(image) = image {
            for (key, value) in image.properties {
                if value.get() == r#""base64:""# {
                    let at = omnigraph::db::json_field_range(json, value).ok_or_else(invalid)?;
                    slots.push((Field(side, key), at));
                }
            }
        }
    }
    Ok(slots)
}

pub(super) struct Payloads {
    file: std::fs::File,
    fields: Fields,
}

impl Payloads {
    fn copy(&self, range: &Range<u64>, out: &mut dyn Write) -> Result<()> {
        let mut reader = &self.file;
        reader.seek(SeekFrom::Start(range.start))?;
        let n = range.end - range.start;
        if std::io::copy(&mut reader.take(n), out)? != n {
            bail!("short change page scratch file");
        }
        Ok(())
    }
    pub(super) fn write_json(
        &self,
        value: &impl serde::Serialize,
        shape: Shape,
        out: &mut dyn Write,
    ) -> Result<()> {
        // Serialize through the normal typed output, locating each field
        // afresh. Pretty printing and property sorting move byte offsets.
        let json = serde_json::to_string_pretty(value)?;
        let mut slots = fields_in(&json, shape)?
            .into_iter()
            .filter_map(|(field, at)| self.fields.get(&field).map(|range| (at.end - 1, range)))
            .collect::<Vec<_>>();
        if slots.len() != self.fields.len() {
            return Err(invalid());
        }
        slots.sort_unstable_by_key(|(at, _)| *at);
        let mut start = 0;
        for (at, range) in slots {
            out.write_all(&json.as_bytes()[start..at])?;
            self.copy(range, out)?;
            start = at;
        }
        out.write_all(&json.as_bytes()[start..])?;
        Ok(())
    }

    fn get(&self, side: Side, key: &str) -> Option<&Range<u64>> {
        self.fields.get(&Field(side, key.to_owned()))
    }

    pub(super) fn write_suffix(&self, side: Side, key: &str, out: &mut dyn Write) -> Result<()> {
        if let Some(range) = self.get(side, key) {
            self.copy(range, out)?;
        }
        Ok(())
    }

    pub(super) fn equal(&self, key: &str) -> Result<bool> {
        let (left, right) = match (self.get(Side::Before, key), self.get(Side::After, key)) {
            (None, None) => return Ok(true),
            (Some(a), Some(b)) if a.end - a.start == b.end - b.start => (a, b),
            _ => return Ok(false),
        };
        let mut reader = &self.file;
        let mut pair = [vec![0; CHUNK], vec![0; CHUNK]];
        let size = left.end - left.start;
        for offset in (0..size).step_by(CHUNK) {
            let n = (size - offset).min(CHUNK as u64) as usize;
            for (range, buf) in [left, right].into_iter().zip(&mut pair) {
                reader.seek(SeekFrom::Start(range.start + offset))?;
                reader.read_exact(&mut buf[..n])?;
            }
            if pair[0][..n] != pair[1][..n] {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::{write_change_page_json, write_commit_changes_human};
    use omnigraph_api_types as api;
    use serde_json::json;

    #[test]
    fn change_page_uses_the_data_deadline_only_on_managed_targets() {
        let root = "https://data.example";
        for (http, expected) in [
            (
                GraphHttpClient::managed(root).unwrap(),
                Some(RequestDeadline::Data.managed()),
            ),
            (GraphHttpClient::new(root).unwrap(), None),
        ] {
            let request = page_request(&http, format!("{root}/graphs/knowledge/changes"), None)
                .unwrap()
                .build()
                .unwrap();
            assert_eq!(request.timeout().copied(), expected);
        }
    }

    async fn read(bytes: &[u8], step: usize) -> Result<Received<CommitChangesOutput>> {
        let mut reader = Reader::new(Some(4096), crate::client::DEFAULT_SPOOL_BYTES);
        for chunk in bytes.chunks(step) {
            reader.push(chunk).await?;
        }
        reader.finish().await
    }

    fn example(before: &str, after: &str) -> serde_json::Value {
        json!({
            "cause":{"authored_at":1,"authored_branch":"main","graph_commit_id":"id"},
            "changes":[{"kind":"edge","type":{"name":"Link","id":"kind"},
                "op":"update","id":"x","before":{
                    "endpoints":{"from":"from","to":"to"},
                    "properties":{"a":"base64:","first":"base64:","body":before,"x":null,"str":"\"base64:\n"}
                },"after":{
                    "endpoints":{"from":"from","to":"to"},
                    "properties":{"a":"base64:","first":"base64:","body":after,"x":null,"str":"\"base64:\n"}
                }
            }],"next_page_token":"t"
        })
    }

    #[tokio::test]
    async fn change_page_opens_scratch_only_for_admitted_bytes() {
        // The example includes empty base64 values. The escaped string
        // leaves candidate mode before any bytes need to be restored.
        let text = "x".repeat(crate::client::MANAGED_JSON_BYTES);
        let expected = example(&text, "base64:abc\n");
        let wire = serde_json::to_vec(&expected).unwrap();
        let mut input = Input::new(None, 0);
        let (prefix, tail) = wire.split_at(crate::client::MANAGED_JSON_BYTES);
        input.push(prefix).await.unwrap();
        assert!(input.spill.is_none());
        input.push(tail).await.unwrap();
        assert!(input.spill.as_ref().unwrap().scratch.is_none());
        let page = input.finish::<CommitChangesOutput>().await.unwrap();
        assert!(page.payloads.is_none());
        let mut output = Vec::new();
        write_change_page_json(&page, &mut output).unwrap();
        assert!(serde_json::from_slice::<serde_json::Value>(&output).unwrap() == expected);

        let mut managed = Input::new(Some(crate::client::MANAGED_JSON_BYTES), 0);
        let error = managed.push(&wire).await.unwrap_err();
        assert_eq!(error.to_string(), exceeded().to_string());

        let mut reader = Reader::new(None, 0);
        let error = reader.push(br#""base64:YQ==""#).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<OmniError>(),
            Some(OmniError::ResourceLimitExceeded {
                limit: 0,
                actual: 4,
                ..
            })
        ));
        assert!(reader.scratch.is_none());
    }

    #[tokio::test]
    async fn change_page_counts_all_encoded_bytes_before_reporting_progress() {
        // Two small images can require disk together, even if either
        // one would fit the ordinary response allowance on its own.
        for n in [CHUNK + 4, 3 * 1024, CHUNK - 4, CHUNK] {
            let value = format!("base64:{}", "A".repeat(n));
            let expected = example(&value, &value);
            let wire = serde_json::to_vec(&expected).unwrap();
            let page: CommitChangesOutput = serde_json::from_slice(&wire).unwrap();
            let mut ordinary = Vec::new();
            write_change_page_json(&page.into(), &mut ordinary).unwrap();
            for max in [2 * n, 2 * n + 1, 2 * n - 1, n, 0] {
                let mut input = Input::new(Some(4096), max as u64);
                let received: Result<Received<CommitChangesOutput>> = async {
                    for part in wire.chunks(CHUNK - 7) {
                        input.push(part).await?;
                    }
                    input.finish().await
                }
                .await;
                if max < 2 * n {
                    let error = received.err().unwrap();
                    assert!(error.to_string().contains("--max-spool-bytes"));
                    let Some(OmniError::ResourceLimitExceeded { limit, actual, .. }) =
                        error.downcast_ref()
                    else {
                        panic!("{error:?}")
                    };
                    assert_eq!(*limit, max as u64);
                    assert!(*actual > *limit && *actual <= (2 * n) as u64);
                } else {
                    let mut actual = Vec::new();
                    write_change_page_json(&received.unwrap(), &mut actual).unwrap();
                    assert!(
                        serde_json::from_slice::<serde_json::Value>(&actual).unwrap() == expected
                    );
                    assert!(actual == ordinary, "encoded size {n}, allowance {max}");
                }
            }
        }
    }

    #[tokio::test]
    async fn change_page_reassembles_exact_values_across_arbitrary_splits() {
        let before = format!("base64:{}AA==", "A".repeat(CHUNK - 4));
        let equal = before.clone();
        let different = format!("base64:{}AQ==", "A".repeat(CHUNK - 4));
        let longer = format!("base64:{}AAE=", "A".repeat(2 * CHUNK));
        for (after, step) in [
            (&equal, 1),
            (&different, CHUNK - 1),
            (&longer, 7),
            (&equal, CHUNK + 1),
            (&different, 8 * CHUNK),
        ] {
            let value = example(&before, after);
            let frame = serde_json::to_vec(&value).unwrap();
            let expected: api::CommitChangesOutput = serde_json::from_slice(&frame).unwrap();
            let page = read(&frame, step).await.unwrap();
            assert_eq!(page.next_page_token().as_deref(), Some("t"));
            let mut actual = Vec::new();
            write_change_page_json(&page, &mut actual).unwrap();
            let mut original = Vec::new();
            crate::output::write_json(&expected, &mut original).unwrap();
            assert!(actual == original);
            actual.clear();
            write_commit_changes_human(&page, &mut actual).unwrap();
            let mut original = Vec::new();
            write_commit_changes_human(&expected.into(), &mut original).unwrap();
            assert!(actual == original);
        }
    }

    #[tokio::test]
    async fn change_page_accepts_only_a_complete_solo_property_and_validates_its_trailer() {
        let full = format!("base64:{}", "A".repeat(CHUNK * 2));
        let original = example(&full, "base64:");
        let wire = serde_json::to_vec(&original).unwrap();
        for n in [0, CHUNK + 32, wire.len() - 1] {
            assert!(read(&wire[..n], 113).await.is_err());
        }
        let mut extra = wire.clone();
        extra.extend_from_slice(b"[]");
        assert!(read(&extra, 4096).await.is_err());
        for path in [
            "/cause/graph_commit_id",
            "/changes/0/id",
            "/changes/0/before/endpoints/to",
            "/next_page_token",
        ] {
            let mut moved = example("base64:", "base64:");
            *moved.pointer_mut(path).unwrap() = json!(full);
            assert!(
                read(&serde_json::to_vec(&moved).unwrap(), 4096)
                    .await
                    .is_err(),
                "{path}"
            );
        }
        for bad in [
            format!("{full}="),
            format!("{full}!"),
            format!("{full}A"),
            format!("{full}AB=="),
            format!("{full}YQ==YQ=="),
        ] {
            assert!(
                read(
                    &serde_json::to_vec(&example(&bad, "base64:")).unwrap(),
                    8191
                )
                .await
                .is_err()
            );
        }
        let mut multi = original.clone();
        multi["changes"]
            .as_array_mut()
            .unwrap()
            .push(original["changes"][0].clone());
        assert!(
            read(&serde_json::to_vec(&multi).unwrap(), 4096)
                .await
                .is_err()
        );
        let mut normal = original;
        normal["changes"][0]["id"] = json!("a".repeat(4097));
        assert!(
            read(&serde_json::to_vec(&normal).unwrap(), 4096)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn change_page_preserves_ordinary_strings_beside_a_large_image() {
        let chunk = "A".repeat(CHUNK);
        let body = format!("base64:{}", chunk.repeat(4));
        let key = format!("base64:{chunk}");
        for text in [
            format!("base64:{}\n\"{}", chunk.repeat(2), "B".repeat(31)),
            format!("base64:{chunk}YQ==YQ=="),
            format!("base64:é\\\"{chunk}"),
            format!("base64:{chunk}AB=="),
            format!("base64:{chunk}A"),
        ] {
            let mut value = example(&body, &text);
            value["changes"][0]["id"] = json!(key);
            value["changes"][0]["after"]["properties"]["desc"] = json!(["base64:", key]);
            let wire = serde_json::to_vec(&value).unwrap();
            let expected: api::CommitChangesOutput = serde_json::from_slice(&wire).unwrap();
            let metadata = wire.len() - chunk.len() * 4;
            for max in [None, Some(metadata), Some(metadata - 1)] {
                let mut input = Reader::new(max, crate::client::DEFAULT_SPOOL_BYTES);
                let result = async {
                    for frame in wire.chunks(CHUNK - 3) {
                        input.push(frame).await?;
                    }
                    input.finish::<CommitChangesOutput>().await
                }
                .await;
                if max == Some(metadata - 1) {
                    assert!(result.is_err());
                    continue;
                }
                let page = result.unwrap();
                let mut output = Vec::new();
                write_change_page_json(&page, &mut output).unwrap();
                assert!(serde_json::from_slice::<serde_json::Value>(&output).unwrap() == value);
                output.clear();
                write_commit_changes_human(&page, &mut output).unwrap();
                let mut original = Vec::new();
                write_commit_changes_human(&expected.clone().into(), &mut original).unwrap();
                assert!(output == original);
            }
        }
    }

    #[tokio::test]
    async fn change_page_returns_a_cursor_only_for_a_complete_feed_boundary() {
        let value = format!("base64:{}", "A".repeat(CHUNK));
        let mut block = example(&value, &value);
        let empty = json!({"changes":[],"cause":{"authored_at":0,"authored_branch":"main","graph_commit_id":"empty"}});
        block.as_object_mut().unwrap().remove("next_page_token");
        let mut cases = 0;
        for (mut page, valid) in [
            (json!({"next_page_token":"next"}), true),
            (json!({"cursor":"c","caught_up":false}), true),
            (json!({"cursor":"c","caught_up":true}), true),
            (json!({}), false),
            (json!({"cursor":"c"}), false),
            (json!({"caught_up":true}), false),
            (json!({"cursor":"","caught_up":true}), false),
            (json!({"next_page_token":""}), false),
            (
                json!({"next_page_token":"next","cursor":"c","caught_up":false}),
                false,
            ),
            (json!({"next_page_token":"next","caught_up":true}), false),
            (json!({"next_page_token":"next","cursor":"c"}), false),
        ] {
            let trailer = page.to_string();
            page["blocks"] = json!([empty, block]);
            let wire = serde_json::to_vec(&page).unwrap();
            let mut reader = Reader::new(Some(4096), crate::client::DEFAULT_SPOOL_BYTES);
            for part in wire.chunks(CHUNK - 1) {
                reader.push(part).await.unwrap();
            }
            let result = reader.finish::<ChangeFeedOutput>().await;
            assert_eq!(result.is_ok(), valid, "{trailer}");
            if let Ok(received) = result {
                let mut stream = crate::output::ChangeFeedJsonStream::new(Vec::new());
                stream.write_page(&received).unwrap();
                let (cursor, caught_up) = received.checkpoint();
                let bytes = stream.finish(cursor, caught_up).unwrap();
                page.as_object_mut().unwrap().remove("next_page_token");
                assert!(serde_json::from_slice::<serde_json::Value>(&bytes).unwrap() == page);
                cases += 1;
            }
        }
        assert_eq!(cases, 3);
    }
}
