//! A tree read: the flat reads of a [`ShreddedRead`], run in order under one
//! snapshot, one clock reading and one query budget, and stitched by the place
//! of each row's parent.
//!
//! A level is planned once its parents' rows are there, so the planner prices
//! it by how many it hangs on. It runs once over their distinct ids; a node
//! that stands under two parents is read once and its rows are then repeated
//! under each. What a level answers stays charged to the query's pool until
//! the tree is whole.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, UInt32Array, UInt64Array};
use arrow_schema::{Field, Schema};
use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::ir::ParamMap;
use omnigraph_compiler::query::ast::{AggFunc, Expr, Literal};
use omnigraph_compiler::query::tree::{
    CHILD_ORDINAL, FlatLevel, PARENT_OCCURRENCE, PARENTS_PARAM, ParentKey,
};
use omnigraph_compiler::result::Ranking;
use omnigraph_compiler::settings::SessionSettings;

use super::context::QueryContext;
use super::operators::memory::WorkMemory;
use super::plan_source::{QuerySource, accept_query, query_clock};
use super::{
    EmbeddingResolver, EngineContext, GraphIndexHandle, bind, execute_admitted,
    validate_traversal_admission,
};
use crate::db::Snapshot;
use crate::error::{OmniError, Result};
use crate::runtime_cache::CompiledQuery;

/// The answer of a tree read: the root's rows, then each list's, a list after
/// the level it hangs on.
#[derive(Debug, Clone)]
pub struct TreeResult {
    pub levels: Vec<TreeRows>,
}

/// The rows of one level, every list of it in one batch.
///
/// A row is an occurrence, and its place in `rows` is its id: the same node
/// under two parents is two rows, each with lists of its own. The rows of a
/// list lead with [`PARENT_OCCURRENCE`] and [`CHILD_ORDINAL`], by which they
/// are ordered; the rest are the columns the level returns.
#[derive(Debug, Clone)]
pub struct TreeRows {
    pub name: String,
    /// The place in [`TreeResult::levels`] of the level it hangs on.
    pub parent: Option<usize>,
    pub rows: RecordBatch,
    /// What the root says of the search that orders it, as
    /// [`QueryResult::ranking`](omnigraph_compiler::QueryResult::ranking) does;
    /// no search orders a list.
    pub ranking: Option<Ranking>,
}

/// One flat read, compiled, and the graph index its traversals use.
pub(crate) struct CompiledLevel {
    pub(crate) flat: FlatLevel,
    pub(crate) query: CompiledQuery,
    pub(crate) graph_index: GraphIndexHandle,
}

/// A level's rows with the ids its lists hang on, and their charge.
struct Held {
    rows: RecordBatch,
    /// How much further right a column stands here than in the flat read: a
    /// list's parent id has given way to two columns.
    shift: usize,
    _charge: WorkMemory,
}

pub(crate) async fn execute_tree(
    levels: Vec<CompiledLevel>,
    params: &ParamMap,
    snapshot: &Snapshot,
    catalog: &Arc<Catalog>,
    embedding: &EmbeddingResolver<'_>,
    settings: &SessionSettings,
) -> Result<TreeResult> {
    let selects_edges = levels
        .iter()
        .any(|level| level.query.ir.has_edge_selections());
    let traversal_limit = selects_edges
        .then(|| std::num::NonZeroU64::new(settings.traversal_work_limit()))
        .flatten();
    let memory_limit = crate::instrumentation::query_memory_limit()
        .unwrap_or_else(|| settings.query_memory_bytes());
    let ctx = QueryContext::with_traversal_limit(memory_limit, traversal_limit)?;
    let now = query_clock()?;
    let run = async {
        let mut held: Vec<Held> = Vec::with_capacity(levels.len());
        let mut shapes = Vec::with_capacity(levels.len());
        for level in levels {
            let CompiledLevel {
                flat,
                query,
                graph_index,
            } = level;
            let memory = WorkMemory::new(ctx.task_ctx(), "tree rows")
                .map_err(|error| ctx.classify(error))?;
            let parents = flat
                .parent
                .map(|key| {
                    let ids = parent_ids(&held, key)?;
                    // The distinct ids, and the copy of them the read takes.
                    memory
                        .entries::<(String, &str)>(ids.len())
                        .and_then(|()| memory.string(ids.values().len()))
                        .map_err(|error| memory.error(error))?;
                    Ok::<_, OmniError>((ids, distinct(ids)))
                })
                .transpose()?;
            let bound_params = match &parents {
                None => params.clone(),
                Some((_, ids)) => {
                    let mut bound = params.clone();
                    let ids = ids
                        .iter()
                        .map(|id| Literal::String((*id).to_string()))
                        .collect();
                    if bound
                        .insert(PARENTS_PARAM.to_string(), Literal::List(ids))
                        .is_some()
                    {
                        return Err(OmniError::manifest(format!(
                            "param '{PARENTS_PARAM}' is reserved for the reads of a tree"
                        )));
                    }
                    bound
                }
            };
            let source = QuerySource::gather_at(
                &query,
                catalog,
                Some(snapshot),
                &bound_params,
                settings,
                &now,
            )
            .await?;
            let accepted = accept_query(&source).await?;
            let bound = bind(accepted, &source, embedding).await?;
            validate_traversal_admission(&bound.bound().plan)?;
            let context = EngineContext {
                snapshot: Some(snapshot),
                catalog,
                graph_index: Arc::new(graph_index),
                load: None,
                planned: source.planned(),
            };
            let result = Box::pin(execute_admitted(bound, &context, &ctx))
                .await?
                .result;
            let ranking = result.ranking().cloned();
            let answer = result.concat_batches().map_err(OmniError::Compiler)?;
            // The run let go of its charge; the answer is held until its rows
            // stand in the tree.
            let answering = memory
                .child("tree level answer")
                .and_then(|charge| charge.hold(&answer).map(|()| charge))
                .map_err(|error| memory.error(error))?;
            let (rows, shift) = match parents {
                None => (answer, 0),
                Some((ids, _)) => (stitch(&flat, ids, &answer, &memory)?, 1),
            };
            memory.hold(&rows).map_err(|error| memory.error(error))?;
            drop(answering);
            held.push(Held {
                rows,
                shift,
                _charge: memory,
            });
            shapes.push((flat.name, flat.parent, flat.returned, ranking));
        }
        held.into_iter()
            .zip(shapes)
            .map(|(level, (name, parent, returned, ranking))| {
                let lead = if parent.is_some() { 2 } else { 0 };
                let shown: Vec<usize> = (0..lead + returned).collect();
                Ok(TreeRows {
                    name,
                    parent: parent.map(|key| key.level),
                    rows: level
                        .rows
                        .project(&shown)
                        .map_err(OmniError::arrow_internal)?,
                    ranking,
                })
            })
            .collect::<Result<Vec<_>>>()
    };
    let levels = ctx.run_owned(run).await?;
    Ok(TreeResult { levels })
}

/// The ids a list hangs on, one per row of the level above.
fn parent_ids(held: &[Held], key: ParentKey) -> Result<&StringArray> {
    let missing = || OmniError::manifest_internal("a tree level hangs on rows it does not have");
    let above = held.get(key.level).ok_or_else(missing)?;
    above
        .rows
        .columns()
        .get(key.column + above.shift)
        .and_then(|ids| ids.as_any().downcast_ref::<StringArray>())
        .filter(|ids| ids.null_count() == 0)
        .ok_or_else(missing)
}

fn distinct(ids: &StringArray) -> Vec<&str> {
    let mut seen = std::collections::HashSet::with_capacity(ids.len());
    ids.iter().flatten().filter(|id| seen.insert(*id)).collect()
}

/// The rows of `answer`, which its first column groups by parent id, repeated
/// under each of `parents` in order, with the place of the parent and of the
/// row within it in front.
fn stitch(
    flat: &FlatLevel,
    parents: &StringArray,
    answer: &RecordBatch,
    memory: &WorkMemory,
) -> Result<RecordBatch> {
    let classify = |error| memory.error(error);
    let keys = answer
        .columns()
        .first()
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| OmniError::manifest_internal("a list's read returned no parent id"))?;
    let mut lists: HashMap<&str, Range<usize>> = HashMap::new();
    for row in 0..keys.len() {
        let key = keys.value(row);
        match lists.get_mut(key) {
            Some(list) if list.end == row => list.end = row + 1,
            Some(_) => {
                return Err(OmniError::manifest_internal(
                    "a list's read did not return each parent's rows together",
                ));
            }
            None => {
                lists.insert(key, row..row + 1);
            }
        }
    }
    // A reduction over no match is a row of its own, kept after the answer.
    let over_nothing = answer.num_rows();
    let of = |parent: usize| match lists.get(parents.value(parent)) {
        Some(list) => list.clone(),
        None if flat.reduces => over_nothing..over_nothing + 1,
        None => 0..0,
    };
    // Repeating is where an answer can outgrow what was read, so its size is
    // known and charged before a row is copied.
    let total: usize = (0..parents.len()).map(|parent| of(parent).len()).sum();
    if u32::try_from(answer.num_rows().max(total)).is_err() {
        return Err(OmniError::resource_limit(
            "rows of one tree level",
            u64::from(u32::MAX),
            answer.num_rows().max(total) as u64,
        ));
    }
    memory.entries::<(u64, u64, u32)>(total).map_err(classify)?;
    let mut occurrences = Vec::with_capacity(total);
    let mut ordinals = Vec::with_capacity(total);
    let mut picked = Vec::with_capacity(total);
    for parent in 0..parents.len() {
        for (ordinal, row) in of(parent).enumerate() {
            occurrences.push(parent as u64);
            ordinals.push(ordinal as u64);
            picked.push(row as u32);
        }
    }
    let extended = memory.child("tree empty reduction").map_err(classify)?;
    let answer = if flat.reduces {
        extended
            .grow(answer.get_array_memory_size())
            .map_err(classify)?;
        with_empty_reduction(flat, answer)?
    } else {
        answer.clone()
    };
    let kept = answer
        .project(&(1..answer.num_columns()).collect::<Vec<_>>())
        .map_err(OmniError::arrow_internal)?;
    let schema = kept.schema();
    let mut fields = vec![
        Field::new(PARENT_OCCURRENCE, arrow_schema::DataType::UInt64, false),
        Field::new(CHILD_ORDINAL, arrow_schema::DataType::UInt64, false),
    ];
    fields.extend(schema.fields().iter().map(|field| field.as_ref().clone()));
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from(occurrences)),
        Arc::new(UInt64Array::from(ordinals)),
    ];
    if kept.num_columns() > 0 {
        let taken = memory
            .take(&kept, &UInt32Array::from(picked))
            .map_err(classify)?;
        columns.extend(taken.columns().iter().cloned());
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(OmniError::arrow_internal)
}

/// `answer` with one more row, what its aggregates are over no rows: a count
/// is 0 and any other is null.
fn with_empty_reduction(flat: &FlatLevel, answer: &RecordBatch) -> Result<RecordBatch> {
    let schema = answer.schema();
    let mut fields = Vec::with_capacity(answer.num_columns());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(answer.num_columns());
    for (index, (field, column)) in schema.fields().iter().zip(answer.columns()).enumerate() {
        let item = flat.decl.return_clause.get(index).map(|item| &item.expr);
        let counts = matches!(
            item,
            Some(Expr::Aggregate {
                func: AggFunc::Count,
                ..
            })
        );
        let empty: ArrayRef = if counts {
            arrow_cast::cast(&UInt64Array::from(vec![0]), field.data_type())
                .map_err(OmniError::arrow_internal)?
        } else {
            arrow_array::new_null_array(field.data_type(), 1)
        };
        fields.push(
            field
                .as_ref()
                .clone()
                .with_nullable(field.is_nullable() || !counts),
        );
        columns.push(
            arrow_select::concat::concat(&[column.as_ref(), empty.as_ref()])
                .map_err(OmniError::arrow_internal)?,
        );
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(OmniError::arrow_internal)
}
