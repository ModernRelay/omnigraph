//! Emit the existing compact JSON representations without collecting a
//! large property. Only complete objects cross the public API boundary.
//! All offsets below refer to our serializer's own typed output.
use std::collections::HashMap;
use std::future::Future;
use std::ops::Range;

use omnigraph::changes::{
    ChangeBlockSink, ChangeCause, ChangeView, ImageView, PreparedBlock, PreparedChangeFeed,
    PreparedChanges, PreparedCommitChanges, PreparedDiff,
};
use omnigraph::db::JsonChunks;
use omnigraph::error::{OmniError, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;

use super::{
    ChangeBlockOutput, ChangeFeedOutput, CommitChangesOutput, DiffOutput, change_cause_output,
    change_fields, feed_fields, image_fields,
};

fn encoding(error: serde_json::Error) -> OmniError {
    OmniError::manifest_internal(format!("change JSON encoding failed: {error}"))
}

fn shape() -> OmniError {
    OmniError::manifest_internal("inconsistent change JSON layout")
}

fn slot(json: &str, value: &RawValue, expected: &str) -> Result<Range<usize>> {
    if value.get() != expected {
        return Err(shape());
    }
    omnigraph::db::json_field_range(json, value).ok_or_else(shape)
}

/// Split an empty array in a typed DTO at the insertion point, between
/// the two brackets. User strings and nested arrays never participate.
fn array(frame: &impl Serialize, key: &str) -> Result<(String, String)> {
    let mut json = serde_json::to_string(frame).map_err(encoding)?;
    let fields: HashMap<&str, &RawValue> = serde_json::from_str(&json).map_err(encoding)?;
    let at = slot(&json, fields.get(key).ok_or_else(shape)?, "[]")?.start + 1;
    let suffix = json.split_off(at);
    Ok((json, suffix))
}

#[derive(Deserialize)]
struct Image<'a> {
    #[serde(borrow)]
    properties: &'a RawValue,
}

#[derive(Deserialize)]
struct Sides<'a> {
    #[serde(borrow)]
    before: Option<Image<'a>>,
    #[serde(borrow)]
    after: Option<Image<'a>>,
}

#[derive(Clone, Copy)]
enum Projection {
    Changes,
    BranchRows,
}
impl Projection {
    fn key(self) -> &'static str {
        match self {
            Self::Changes => "changes",
            Self::BranchRows => "rows",
        }
    }
}

async fn change<Emit, Fut>(
    projection: Projection,
    out: &mut JsonChunks<'_, Emit>,
    entry: ChangeView<'_>,
) -> Result<()>
where
    Emit: FnMut(Vec<u8>) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    let image = |item: &ImageView<'_>| image_fields(Value::Null, item.endpoints);
    let header = change_fields(
        entry.kind,
        entry.entity_type,
        entry.id,
        entry.op,
        entry.before.as_ref().map(image),
        entry.after.as_ref().map(image),
    );
    let json = match projection {
        Projection::Changes => serde_json::to_string(&header),
        Projection::BranchRows => {
            super::branch_diff_row(header).and_then(|row| serde_json::to_string(&row))
        }
    }
    .map_err(encoding)?;
    let sides: Sides<'_> = serde_json::from_str(&json).map_err(encoding)?;
    // A projected row is a JSON map. Its field order need not be the
    // declaration order of the ordinary change DTO.
    let position =
        |image: Option<Image<'_>>| image.map(|i| slot(&json, i.properties, "null")).transpose();
    let mut images = [
        (entry.before, position(sides.before)?),
        (entry.after, position(sides.after)?),
    ];
    images.sort_unstable_by_key(|(_, at)| at.as_ref().map(|r| r.start));
    let mut start = 0;
    for (item, fields) in images {
        match (item, fields) {
            (None, None) => continue,
            (Some(item), Some(at)) => {
                out.bytes(json.as_bytes().get(start..at.start).ok_or_else(shape)?)
                    .await?;
                item.write_properties(out).await?;
                start = at.end;
            }
            _ => return Err(shape()),
        }
    }
    out.bytes(&json.as_bytes()[start..]).await
}

struct Rows<'a, 'b, F>(&'a mut JsonChunks<'b, F>, Projection);

impl<H: Sync, Emit, Fut> ChangeBlockSink<H> for Rows<'_, '_, Emit>
where
    Emit: FnMut(Vec<u8>) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    async fn write_block(&mut self, block: &PreparedBlock<H>) -> Result<()> {
        for (index, entry) in block.changes().enumerate() {
            if index != 0 {
                self.0.bytes(b",").await?;
            }
            change(self.1, self.0, entry).await?;
        }
        Ok(())
    }
}

struct Blocks<'a, F> {
    out: JsonChunks<'a, F>,
    first: bool,
}

impl<Emit, Fut> ChangeBlockSink<ChangeCause> for Blocks<'_, Emit>
where
    Emit: FnMut(Vec<u8>) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    async fn write_block(&mut self, block: &PreparedBlock<ChangeCause>) -> Result<()> {
        if !self.first {
            self.out.bytes(b",").await?;
        }
        self.first = false;
        let (prefix, suffix) = array(
            &ChangeBlockOutput {
                cause: change_cause_output(block.header()),
                changes: vec![],
            },
            "changes",
        )?;
        self.out.bytes(prefix.as_bytes()).await?;
        Rows(&mut self.out, Projection::Changes)
            .write_block(block)
            .await?;
        self.out.bytes(suffix.as_bytes()).await
    }
}

// The enclosing DTO owns every field and its order. Rebuild just that
// small envelope when we have earned the continuation.
async fn finite<H: Sync, T: Serialize, Emit, Fut>(
    page: PreparedChanges<H>,
    projection: Projection,
    frame: impl Fn(Option<String>) -> Result<T>,
    mut emit: Emit,
) -> Result<()>
where
    Emit: FnMut(Vec<u8>) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    let mut out = JsonChunks::new(&mut emit);
    let (prefix, _) = array(&frame(None)?, projection.key())?;
    out.bytes(prefix.as_bytes()).await?;
    let next = page.write_to(&mut Rows(&mut out, projection)).await?;
    let (_, suffix) = array(&frame(next)?, projection.key())?;
    out.bytes(suffix.as_bytes()).await?;
    out.flush().await
}

/// Write one complete [CommitChangesOutput]. On error discard the partial page.
pub async fn write_commit_changes<Emit, Fut>(page: PreparedCommitChanges, emit: Emit) -> Result<()>
where
    Emit: FnMut(Vec<u8>) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    let cause = change_cause_output(page.header());
    finite(
        page,
        Projection::Changes,
        move |next_page_token| {
            Ok(CommitChangesOutput {
                cause: cause.clone(),
                changes: vec![],
                next_page_token,
            })
        },
        emit,
    )
    .await
}

/// Write one complete [DiffOutput] for the originally resolved endpoints.
pub async fn write_diff<Emit, Fut>(page: PreparedDiff, emit: Emit) -> Result<()>
where
    Emit: FnMut(Vec<u8>) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    let range = page.header().clone();
    finite(
        page,
        Projection::Changes,
        move |next_page_token| {
            Ok(DiffOutput {
                from_commit_id: range.from_commit_id.clone(),
                to_commit_id: range.to_commit_id.clone(),
                base_commit_id: range.base_commit_id.clone(),
                changes: vec![],
                next_page_token,
            })
        },
        emit,
    )
    .await
}

/// Write the same [super::ReadOutput] as [super::branch_diff_read_output].
/// Row count precedes the images. The continuation follows the last one.
pub async fn write_branch_diff<Emit, Fut>(page: PreparedDiff, emit: Emit) -> Result<()>
where
    Emit: FnMut(Vec<u8>) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    let range = page.header().clone();
    let count = page.change_count();
    finite(
        page,
        Projection::BranchRows,
        move |next| {
            let mut header = super::branch_diff_rows(
                vec![],
                &range.from_commit_id,
                &range.to_commit_id,
                range.base_commit_id.as_deref(),
                next,
            )
            .map_err(encoding)?;
            header.row_count = count;
            Ok(header)
        },
        emit,
    )
    .await
}

/// Write one [ChangeFeedOutput]. The continuation follows every selected
/// block, including empty blocks. Commit the cursor only after EOF.
pub async fn write_change_feed<Emit, Fut>(page: PreparedChangeFeed, mut emit: Emit) -> Result<()>
where
    Emit: FnMut(Vec<u8>) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    let mut writer = Blocks {
        out: JsonChunks::new(&mut emit),
        first: true,
    };
    let (prefix, _) = array(
        &ChangeFeedOutput {
            blocks: vec![],
            next_page_token: None,
            cursor: None,
            caught_up: None,
        },
        "blocks",
    )?;
    writer.out.bytes(prefix.as_bytes()).await?;
    let continuation = page.write_to(&mut writer).await?;
    let (_, suffix) = array(&feed_fields(vec![], &continuation), "blocks")?;
    writer.out.bytes(suffix.as_bytes()).await?;
    writer.out.flush().await
}
