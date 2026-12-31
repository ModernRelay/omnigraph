//! `link`, `unlink` and `relink`: statements that name one edge by its
//! endpoints and `@key`. Each finds the edge in the view of its own write
//! attempt, the pinned table under the rows the mutation has staged, so an
//! attempt that lost its head looks again and two writers on a branch cannot
//! both create one link.

use omnigraph_compiler::catalog::{EdgeType, NodeType};
use omnigraph_compiler::ir::{NodeByIR, NodeRefIR};
use omnigraph_compiler::query::ast::{EdgeEnd, InsertMode};
use omnigraph_compiler::types::{ExprType, PropType, ScalarType};

use super::mutation::{
    DeletedRowsRead, StatementEffect, claim_strict_key, concat_match_batches_to_schema,
    literal_to_typed_array, node_key_id, open_table_for_mutation, recorded_row_addrs,
    resolve_assignments, scan_deleted_ids,
};
use super::staging::{MutationStaging, PendingMode};
use super::upsert::pending_row;
use super::*;
use crate::engine::{evaluate_constant, id_in_list_expr};
use crate::storage_layer::{PendingProjection, PendingScanBudget};
use datafusion::prelude::{Expr, lit};
use datafusion::scalar::ScalarValue;
use lance_select::mask::RowAddrTreeMap;

/// The edge type a statement writes and the constants it names an edge by.
pub(super) struct EdgeStatement<'a> {
    txn: &'a WriteTxn,
    params: &'a ParamMap,
    edge_type: &'a EdgeType,
    table_key: String,
    key: Vec<(String, ScalarValue)>,
}

impl<'a> EdgeStatement<'a> {
    pub(super) fn new(
        txn: &'a WriteTxn,
        type_name: &str,
        key: &[IRAssignment],
        params: &'a ParamMap,
    ) -> Result<Self> {
        let edge_type = txn.catalog.edge_types.get(type_name).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "checked mutation edge type '{type_name}' is missing from catalog"
            ))
        })?;
        let schema = &edge_type.arrow_schema;
        let key = resolve_assignments(type_name, schema, key, params)?
            .into_iter()
            .map(|(property, value)| {
                let field = schema
                    .field_with_name(&property)
                    .map_err(OmniError::arrow_internal)?;
                let array = literal_to_typed_array(&value, field.data_type(), 1)?;
                let scalar = ScalarValue::try_from_array(&array, 0)
                    .map_err(|error| OmniError::DataFusion(error.to_string()))?;
                Ok((property, scalar))
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            txn,
            params,
            edge_type,
            table_key: format!("edge:{type_name}"),
            key,
        })
    }

    fn node_type(&self, type_name: &str) -> Result<&'a NodeType> {
        self.txn.catalog.node_types.get(type_name).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "edge '{}' names node type '{type_name}', which the catalog lacks",
                self.edge_type.name
            ))
        })
    }

    /// The id of the node `node` names, whether or not the node exists.
    pub(super) fn node_id(&self, node: &NodeRefIR) -> Result<String> {
        match &node.by {
            NodeByIR::Id(id) => match evaluate_constant(id, self.params)? {
                Literal::String(id) => Ok(id),
                _ => Err(OmniError::manifest(format!(
                    "the id of a {} must be a string",
                    node.type_name
                ))),
            },
            NodeByIR::Key(key) => {
                let node_type = self.node_type(&node.type_name)?;
                let schema = &node_type.arrow_schema;
                let resolved = resolve_assignments(&node.type_name, schema, key, self.params)?;
                node_key_id(node_type, &resolved, "edge endpoint")
            }
        }
    }

    /// The edges of this statement's key between the given endpoints; an end
    /// left out may be any node.
    pub(super) fn between(
        self,
        src: Option<&NodeRefIR>,
        dst: Option<&NodeRefIR>,
    ) -> Result<EdgeSelection<'a>> {
        Ok(EdgeSelection {
            src: src.map(|node| self.node_id(node)).transpose()?,
            dst: dst.map(|node| self.node_id(node)).transpose()?,
            edge: self,
        })
    }
}

/// The edge a statement names. At least one end is given.
pub(super) struct EdgeSelection<'a> {
    edge: EdgeStatement<'a>,
    src: Option<String>,
    dst: Option<String>,
}

/// One matched edge: its id and endpoints.
struct FoundEdge {
    id: String,
    src: String,
    dst: String,
}

impl EdgeSelection<'_> {
    fn filter(&self) -> Result<Expr> {
        let system = self.edge.txn.catalog.system_columns;
        let end = |name: &str, id: &Option<String>| id.clone().map(|id| column(name).eq(lit(id)));
        end(system.src, &self.src)
            .into_iter()
            .chain(end(system.dst, &self.dst))
            .chain(
                self.edge
                    .key
                    .iter()
                    .map(|(property, value)| column(property).eq(lit(value.clone()))),
            )
            .reduce(Expr::and)
            .ok_or_else(|| OmniError::manifest_internal("an edge statement names no endpoint"))
    }

    fn ambiguous(&self, verb: &str, matched: usize) -> OmniError {
        OmniError::ambiguous_edge(verb, &self.edge.table_key, matched as u64)
    }

    /// The one edge that matches in the mutation's current view, or `None`.
    async fn find(
        &self,
        db: &Omnigraph,
        verb: &str,
        ds: &SnapshotHandle,
        staging: &MutationStaging,
    ) -> Result<Option<FoundEdge>> {
        let system = self.edge.txn.catalog.system_columns;
        let table_key = &self.edge.table_key;
        let pending = staging.pending_batches(table_key);
        let batches = db
            .storage()
            .scan_with_pending(
                ds,
                pending,
                staging.pending_schema(table_key),
                Some(&[system.id, system.src, system.dst]),
                Some(self.filter()?),
                Some(system.id),
                PendingScanBudget::new(
                    table_key,
                    staging.pending_resource_usage(table_key)?,
                    staging.write_budget(),
                ),
            )
            .await?;
        let mut found = None;
        let mut matched = 0;
        for batch in &batches {
            let text = |name: &str| {
                batch
                    .column_by_name(name)
                    .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                    .filter(|column| column.null_count() == 0)
                    .ok_or_else(|| {
                        OmniError::manifest_internal(format!("an edge scan returned no '{name}'"))
                    })
            };
            let (ids, src, dst) = (text(system.id)?, text(system.src)?, text(system.dst)?);
            for row in 0..batch.num_rows() {
                let id = ids.value(row);
                // A committed row this mutation removed. A row it staged under
                // the same id shadows the committed one, so it is the one here.
                if staging.removes(table_key, id) && pending_row(pending, system.id, id)?.is_none()
                {
                    continue;
                }
                matched += 1;
                found = Some(FoundEdge {
                    id: id.to_string(),
                    src: src.value(row).to_string(),
                    dst: dst.value(row).to_string(),
                });
            }
        }
        if matched > 1 {
            return Err(self.ambiguous(verb, matched));
        }
        Ok(found)
    }

    /// Refuse an endpoint that is no node, so a mistyped key is not read as an
    /// edge that is already gone. Only a selection with no match asks: an edge
    /// that is there has both its nodes.
    async fn require_nodes(&self, db: &Omnigraph, staging: &MutationStaging) -> Result<()> {
        for (end, id) in [(EdgeEnd::From, &self.src), (EdgeEnd::To, &self.dst)] {
            if let Some(id) = id {
                self.require_node(db, staging, end, id).await?;
            }
        }
        Ok(())
    }

    /// Refuse a node id that names no node of the type `end` of the edge joins.
    async fn require_node(
        &self,
        db: &Omnigraph,
        staging: &MutationStaging,
        end: EdgeEnd,
        id: &str,
    ) -> Result<()> {
        let txn = self.edge.txn;
        let system = txn.catalog.system_columns;
        let (label, type_name) = match end {
            EdgeEnd::From => (system.src, &self.edge.edge_type.from_type),
            EdgeEnd::To => (system.dst, &self.edge.edge_type.to_type),
        };
        let node_table = format!("node:{type_name}");
        if pending_row(staging.pending_batches(&node_table), system.id, id)?.is_some() {
            return Ok(());
        }
        let entry = txn.base.dataset(&node_table).ok_or_else(|| {
            OmniError::manifest(crate::error::missing_graph_type_at_snapshot(&node_table))
        })?;
        let path = format!("{}/{}", db.uri(), entry.dataset_path);
        let nodes = db.open_pinned_for_write(&path, entry).await?;
        if db
            .storage()
            .first_existing_id(&nodes, &[id.to_string()], system)
            .await?
            .is_none()
        {
            return Err(crate::validate::missing_endpoint(
                &self.edge.table_key,
                label,
                id,
                type_name,
            ));
        }
        Ok(())
    }
}

/// A column by its exact name, which `col` would fold and split at dots.
fn column(name: &str) -> Expr {
    Expr::Column(datafusion::common::Column::new_unqualified(name))
}

fn edges(selected: u64, changed: usize) -> StatementEffect {
    StatementEffect {
        selected,
        result: MutationResult {
            affected_nodes: 0,
            affected_edges: changed,
        },
    }
}

impl Omnigraph {
    pub(super) async fn execute_link(
        &self,
        selection: &EdgeSelection<'_>,
        key: &[IRAssignment],
        on_create: &[IRAssignment],
        staging: &mut MutationStaging,
    ) -> Result<StatementEffect> {
        let EdgeStatement {
            txn,
            params,
            edge_type,
            table_key,
            ..
        } = &selection.edge;
        let ds = open_table_for_mutation(self, staging, table_key, txn).await?;
        if selection.find(self, "link", &ds, staging).await?.is_some() {
            return Ok(edges(1, 0));
        }
        let id_type = ExprType::from_prop(&PropType::scalar(ScalarType::String, false));
        let mut assignments = Vec::with_capacity(key.len() + on_create.len() + 2);
        for (endpoint, id) in [("from", &selection.src), ("to", &selection.dst)] {
            let id = id
                .clone()
                .ok_or_else(|| OmniError::manifest_internal("a link names both endpoints"))?;
            assignments.push(IRAssignment {
                property: endpoint.to_string(),
                value: IRExpr::Literal(Literal::String(id), id_type.clone()),
            });
        }
        assignments.extend(key.iter().chain(on_create).cloned());
        let target = MutationTarget::Edge {
            type_name: edge_type.name.clone(),
        };
        let result = Box::pin(self.execute_insert(
            InsertMode::Insert,
            &target,
            &assignments,
            params,
            staging,
            txn,
            false,
        ))
        .await?;
        Ok(StatementEffect {
            selected: 1,
            result,
        })
    }

    pub(super) async fn execute_unlink(
        &self,
        selection: &EdgeSelection<'_>,
        staging: &mut MutationStaging,
    ) -> Result<StatementEffect> {
        let EdgeStatement { txn, table_key, .. } = &selection.edge;
        let ds = open_table_for_mutation(self, staging, table_key, txn).await?;
        let filter = selection.filter()?;
        let mut ids = Vec::new();
        let mut addrs = RowAddrTreeMap::new();
        let selected = scan_deleted_ids(
            self,
            &ds,
            txn.catalog.system_columns.id,
            DeletedRowsRead::filtered(filter.clone()),
            recorded_row_addrs(&staging.deleted_row_addrs, table_key, ds.version())?,
            &mut staging.deleted_id_budget,
            &mut ids,
            &mut addrs,
        )
        .await?;
        match selected {
            0 => selection.require_nodes(self, staging).await?,
            1 => {}
            matched => return Err(selection.ambiguous("unlink", matched as usize)),
        }
        // An earlier statement of this mutation can hold the match already.
        let changed = ids.len();
        if changed > 0 {
            staging.record_deleted_ids(table_key, ids);
            staging.record_delete(table_key, filter);
            staging.record_deleted_row_addrs(table_key, ds.version(), addrs)?;
            self.invalidate_graph_index_for([table_key.as_str()]).await;
        }
        Ok(edges(selected, changed))
    }

    pub(super) async fn execute_relink(
        &self,
        selection: &EdgeSelection<'_>,
        end: EdgeEnd,
        now: String,
        staging: &mut MutationStaging,
    ) -> Result<StatementEffect> {
        let EdgeStatement {
            txn,
            edge_type,
            table_key,
            ..
        } = &selection.edge;
        let system = txn.catalog.system_columns;
        let ds = open_table_for_mutation(self, staging, table_key, txn).await?;
        let Some(edge) = selection.find(self, "relink", &ds, staging).await? else {
            // The edge that is not there may be refused for its nodes: the
            // moved end must name one too, as it does for the edge that is.
            selection.require_nodes(self, staging).await?;
            selection.require_node(self, staging, end, &now).await?;
            return Ok(edges(0, 0));
        };
        let (moved, was) = match end {
            EdgeEnd::From => (system.src, &edge.src),
            EdgeEnd::To => (system.dst, &edge.dst),
        };
        if *was == now {
            return Ok(edges(1, 0));
        }

        let schema = &edge_type.arrow_schema;
        let staged = pending_row(staging.pending_batches(table_key), system.id, &edge.id)?;
        let row = match &staged {
            Some(row) => row.clone(),
            None => {
                let stored = self
                    .committed_edge(&ds, edge_type, table_key, &edge.id, staging, system)
                    .await?;
                concat_match_batches_to_schema(schema, stored)?
            }
        };
        let mut columns = row.columns().to_vec();
        columns[schema.index_of(moved).map_err(OmniError::arrow_internal)?] =
            Arc::new(StringArray::from(vec![now]));

        let mode = match edge_type.key.as_deref() {
            None => PendingMode::Upsert,
            Some(_) if staged.is_some() => {
                return Err(OmniError::manifest(format!(
                    "relink moves a {} edge this mutation also writes, and its endpoints are \
                     part of its @key; write that edge with its final endpoints",
                    edge_type.name
                )));
            }
            Some(key) => {
                let key = key
                    .iter()
                    .map(|name| Ok(columns[schema.index_of(name)?].clone()))
                    .collect::<std::result::Result<Vec<_>, arrow_schema::ArrowError>>()
                    .map_err(OmniError::arrow_internal)?;
                let id = crate::loader::canonical_key_id(&key, 0)?.ok_or_else(|| {
                    OmniError::manifest_internal("a stored edge has a null in its @key")
                })?;
                claim_strict_key(staging, table_key, &id, system)?;
                let filter = id_in_list_expr(std::slice::from_ref(&edge.id), system.id);
                let mut ids = Vec::new();
                let mut addrs = RowAddrTreeMap::new();
                scan_deleted_ids(
                    self,
                    &ds,
                    system.id,
                    DeletedRowsRead::filtered(filter.clone()),
                    None,
                    &mut staging.deleted_id_budget,
                    &mut ids,
                    &mut addrs,
                )
                .await?;
                staging.supersede(table_key, ds.version(), filter, ids, addrs)?;
                columns[schema
                    .index_of(system.id)
                    .map_err(OmniError::arrow_internal)?] = Arc::new(StringArray::from(vec![id]));
                PendingMode::StrictInsert
            }
        };
        let row =
            RecordBatch::try_new(schema.clone(), columns).map_err(OmniError::arrow_internal)?;
        staging.upsert_statement_batch(table_key, schema.clone(), mode, row, system)?;
        self.invalidate_graph_index_for([table_key.as_str()]).await;
        Ok(edges(1, 1))
    }

    /// The whole committed row of edge `id`, its Blob values included.
    async fn committed_edge(
        &self,
        ds: &SnapshotHandle,
        edge_type: &EdgeType,
        table_key: &str,
        id: &str,
        staging: &MutationStaging,
        system: SystemColumns,
    ) -> Result<Vec<RecordBatch>> {
        let filter = id_in_list_expr(&[id.to_string()], system.id);
        // Nothing is supplied, so every property is the stored one, and a
        // stored external Blob reference, which a rewrite would turn into a
        // copy, is refused.
        let kept = arrow_array::BooleanArray::from(vec![false]);
        let budget = PendingScanBudget::new(
            table_key,
            staging.pending_resource_usage(table_key)?,
            staging.write_budget(),
        );
        if edge_type.blob_properties.is_empty() {
            self.storage()
                .scan_with_pending(ds, &[], None, None, Some(filter), Some(system.id), budget)
                .await
        } else {
            self.storage()
                .scan_with_pending_materialized_blobs(
                    ds,
                    &[],
                    None,
                    Some(filter),
                    Some(system.id),
                    PendingProjection::Upsert {
                        rows: HashMap::from([(id, 0)]),
                        supplied: edge_type
                            .arrow_schema
                            .fields()
                            .iter()
                            .map(|field| (field.name().as_str(), &kept))
                            .collect(),
                    },
                    budget,
                )
                .await
        }
    }
}
