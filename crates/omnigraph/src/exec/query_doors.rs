//! Session and compiled-query read entry points.

use std::sync::Arc;

use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::error::CompilerError;
use omnigraph_compiler::ir::{IROp, ParamMap, QueryIR};
use omnigraph_compiler::query::ast::LoadStmt;
use omnigraph_compiler::query::tree::{TreeRead, shred};
use omnigraph_compiler::result::QueryResult;
use omnigraph_compiler::settings::SessionSettings;
use omnigraph_compiler::{CheckedRead, lower_query};

use crate::db::{Omnigraph, ReadTarget, Snapshot};
use crate::engine;
use crate::error::{OmniError, Result};
use crate::loader::{CsvLoadRequest, csv, plan_load};
use crate::runtime_cache::{CompiledQuery, CompiledRead};
use crate::session::Session;
use crate::storage_layer::WriteBudget;

fn admit_wildcard_target(historical: bool, has_wildcard: bool) -> Result<()> {
    if historical && has_wildcard {
        return Err(CompilerError::Plan(
            "wildcard traversals are not supported on explicit historical targets; select explicit edge types".to_string(),
        ).into());
    }
    Ok(())
}

impl Session {
    /// Run a named query against an explicit branch or snapshot target under
    /// this session's settings and the source's `set` prefix.
    pub async fn query(
        &self,
        target: impl Into<ReadTarget>,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
    ) -> Result<QueryResult> {
        self.query_with_head(target, query_source, query_name, params)
            .await
            .map(|(result, _)| result)
    }

    /// [`Self::query`] additionally returning the graph head commit id of the
    /// exact snapshot the query executed against. A fresh named branch returns
    /// its inherited source commit even though it has no materialized
    /// branch-owned head yet.
    ///
    /// The id comes from the same pinned snapshot as every data read — the
    /// value a caller passes to [`Self::mutate_as_with_expected_head`] for a
    /// read-then-write compare-and-swap.
    pub async fn query_with_head(
        &self,
        target: impl Into<ReadTarget>,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
    ) -> Result<(QueryResult, Option<String>)> {
        let settings = self.effective(query_source)?;
        let (resolved, catalog) = self.capture_read_view(target).await?;

        let compiled = self.compile_named_query(&catalog, query_source, query_name)?;
        admit_wildcard_target(
            matches!(&resolved.requested, ReadTarget::Snapshot(_)),
            compiled.ir().has_wildcard_traversal(),
        )?;
        let head = resolved.graph_commit_id.clone();
        if let CompiledRead::Explain(query) = &compiled {
            let rows =
                engine::explain_rows(query, params, Some(&resolved.snapshot), &catalog, &settings)
                    .await?;
            return Ok((rows, head));
        }
        let result = self
            .execute_compiled_query(
                &settings,
                compiled.query(),
                params,
                &resolved.snapshot,
                &catalog,
            )
            .await?;
        Ok((result, head))
    }

    /// Answer a tree of lists from one snapshot, with that snapshot's head
    /// commit id as [`Self::query_with_head`] returns it.
    ///
    /// The tree runs as one flat read per level, whatever the number of rows:
    /// each list is read for all its parents at once, and lists on one row do
    /// not multiply each other. All of them share one memory pool, one
    /// traversal work limit and one `now()`. A list's order and limit apply
    /// within one parent, and rows its order leaves equal follow their ids.
    ///
    /// No GQ text spells a tree, so the caller builds the [`TreeRead`].
    ///
    /// # Errors
    ///
    /// The refusals of [`shred`]; for each level, every error of
    /// [`Self::query`] on a read of its clauses; a limit of the query that the
    /// levels exceed together. A list cannot be ordered by a search. No error
    /// comes with a part of the tree.
    pub async fn query_tree_with_head(
        &self,
        target: impl Into<ReadTarget>,
        tree: &TreeRead,
        params: &ParamMap,
    ) -> Result<(engine::tree::TreeResult, Option<String>)> {
        let shredded = shred(tree)?;
        let (resolved, catalog) = self.capture_read_view(target).await?;
        let historical = matches!(&resolved.requested, ReadTarget::Snapshot(_));
        let mut levels = Vec::with_capacity(shredded.levels.len());
        for flat in shredded.levels {
            let checked = CheckedRead::check(&catalog, &flat.decl)?;
            let ir = Arc::new(lower_query(&catalog, checked.query())?);
            admit_wildcard_target(historical, ir.has_wildcard_traversal())?;
            levels.push(engine::tree::CompiledLevel {
                graph_index: self.query_graph_index(&ir, &resolved.snapshot, &catalog),
                query: CompiledQuery { ir, checked },
                flat,
            });
        }
        let result = engine::tree::execute_tree(
            levels,
            params,
            &resolved.snapshot,
            &catalog,
            &engine::EmbeddingResolver::new(self.embedding_cell(), self.embedding_config_ref()),
            self.settings(),
        )
        .await?;
        Ok((result, resolved.graph_commit_id.clone()))
    }

    /// Run a named query against the graph at a historical snapshot version.
    ///
    /// Compiles the query normally and executes against the historical
    /// snapshot. A traversal takes its graph index from the handle's cache,
    /// as a live read does: versions whose edge tables are the same share one.
    pub async fn run_query_at(
        &self,
        version: u64,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
    ) -> Result<QueryResult> {
        let settings = self.effective(query_source)?;
        let (snapshot, catalog) = self.capture_historical_read_view(version).await?;

        let compiled = self.compile_named_query(&catalog, query_source, query_name)?;
        admit_wildcard_target(true, compiled.ir().has_wildcard_traversal())?;
        if let CompiledRead::Explain(query) = &compiled {
            return engine::explain_rows(query, params, Some(&snapshot), &catalog, &settings).await;
        }
        self.execute_compiled_query(&settings, compiled.query(), params, &snapshot, &catalog)
            .await
    }

    /// Return a named query's v2 planner document without executing the query.
    ///
    /// Includes the logical and physical plans and optimizer passes; a
    /// traversal mode pinned on this
    /// session (`SessionSettings::with_traversal`) is the mode the document
    /// records. The source may declare the query or wrap it in `explain`. This
    /// document does not include a DataFusion tree.
    ///
    /// # Errors
    ///
    /// Returns an error if the target snapshot or its catalog cannot be resolved,
    /// the named read query cannot be parsed, type-checked or lowered, or the
    /// planner cannot build a plan from the query and supplied parameters.
    pub async fn explain_query(
        &self,
        target: impl Into<ReadTarget>,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
    ) -> Result<serde_json::Value> {
        let settings = self.effective(query_source)?;
        let (resolved, catalog) = self.capture_read_view(target).await?;
        let compiled = self.compile_named_query(&catalog, query_source, query_name)?;
        admit_wildcard_target(
            matches!(&resolved.requested, ReadTarget::Snapshot(_)),
            compiled.ir().has_wildcard_traversal(),
        )?;
        engine::explain_document(
            compiled.query(),
            params,
            &catalog,
            Some(&resolved.snapshot),
            &settings,
        )
        .await
    }

    /// Answer `explain load csv …` on `target`: the plan the statement would
    /// be accepted under, as explain rows, with the graph head commit id of
    /// the pinned snapshot. The source is authorized by the graph's external
    /// Blob policy and probed for its size under the session's
    /// `load_source_max_bytes`; no payload byte is read, nothing is staged.
    ///
    /// # Errors
    ///
    /// A historical snapshot target is refused: a load targets a branch head.
    /// Otherwise the refusals of the probe (policy, deadline, the
    /// `csv_source_bytes` limit) and of the target's resolution.
    pub async fn explain_load(
        &self,
        target: impl Into<ReadTarget>,
        stmt: &LoadStmt,
    ) -> Result<(QueryResult, Option<String>)> {
        let target = target.into();
        if let ReadTarget::Snapshot(snapshot) = &target {
            return Err(OmniError::manifest(format!(
                "explain load csv: a load targets a branch head, not snapshot '{}'",
                snapshot.as_str()
            )));
        }
        let (resolved, catalog) = self.capture_read_view(target).await?;
        let request = CsvLoadRequest::from_statement(stmt);
        let source_bytes = csv::probe_csv_source_size(
            self.db(),
            &request,
            self.settings().load_source_max_bytes(),
        )
        .await?;
        let decision = plan_load(
            &catalog,
            &resolved.snapshot,
            &request,
            source_bytes,
            self.settings().query_memory_bytes(),
            WriteBudget::from_settings(self.settings()).bytes(),
            self.settings().stage_write_concurrency(),
        )
        .await?;
        let explain = decision.explain().ok_or_else(|| {
            OmniError::manifest_internal("explain load csv: the planner answered no document")
        })?;
        Ok((
            engine::explain_load_rows(explain)?,
            resolved.graph_commit_id.clone(),
        ))
    }

    /// The v2 inspection door of the GQT runner: [`Self::query`] answered as an
    /// `Executed`, the run with its own plan, explain and report.
    ///
    /// # Errors
    ///
    /// Beside the errors of [`Self::query`], refuses an `explain` statement,
    /// which runs nothing.
    #[doc(hidden)]
    pub async fn query_inspected(
        &self,
        target: impl Into<ReadTarget>,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
    ) -> Result<engine::Executed> {
        let settings = self.effective(query_source)?;
        let (resolved, catalog) = self.capture_read_view(target).await?;
        let CompiledRead::Query(query) =
            self.compile_named_query(&catalog, query_source, query_name)?
        else {
            return Err(OmniError::manifest(
                "the inspection door runs no `explain` statement",
            ));
        };
        let ir = &query.ir;
        admit_wildcard_target(
            matches!(&resolved.requested, ReadTarget::Snapshot(_)),
            ir.has_wildcard_traversal(),
        )?;
        let graph_index = self.query_graph_index(ir, &resolved.snapshot, &catalog);
        engine::execute_query_inspected(
            &query,
            params,
            Some(&resolved.snapshot),
            graph_index,
            &catalog,
            &engine::EmbeddingResolver::new(self.embedding_cell(), self.embedding_config_ref()),
            &settings,
        )
        .await
    }

    /// The replay door of the plan-replay tests: accepts and executes the
    /// plan a replay envelope carries (an inspected run's bound plan with
    /// its query's source, name and accepted scope, serialized and read
    /// back), with no session setting. The envelope is decoded within the
    /// evidence byte limit, its versions checked first; the query is
    /// recompiled against `target`'s catalog and bound to the plan's own
    /// parameter values, and the plan is accepted again against the
    /// requirements derived from it. It builds the engine context
    /// `query_inspected` builds (the snapshot and catalog of `target`, a
    /// graph index scoped to the plan's `Expand`s), refuses a snapshot whose
    /// dataset versions are not the ones the plan's scans, counts and
    /// traversals pinned, re-establishes every full-text coverage fact the
    /// plan records from that snapshot, and calls the same `execute`.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::query`] on the target; a replan-required
    /// conflict for an unsupported envelope version; a conflict for a
    /// snapshot the plan did not pin; a bad request for a malformed envelope
    /// or a plan that fails acceptance; every run-time error of the plan.
    #[doc(hidden)]
    pub async fn replay_bound_plan(
        &self,
        target: impl Into<ReadTarget>,
        envelope: &[u8],
    ) -> Result<engine::PlanRun> {
        let envelope = omnigraph_planner::decode_replay(
            envelope,
            omnigraph_planner::ValidationLimits::DEFAULT,
        )
        .map_err(engine::replay_refused)?;
        let (resolved, catalog) = self.capture_read_view(target).await?;
        let plan = &envelope.plan.plan;
        let has_wildcard = plan.assumptions().has_wildcard_traversal || plan.live().any(|(_, node)| {
            matches!(node, omnigraph_planner::PhysicalNode::Expand { edges, .. } if edges.is_wildcard())
        });
        admit_wildcard_target(
            matches!(&resolved.requested, ReadTarget::Snapshot(_)),
            has_wildcard,
        )?;
        engine::plan_pins_snapshot(plan, Some(&resolved.snapshot))?;
        engine::replayed_coverage_holds(plan, &resolved.snapshot).await?;
        let CompiledRead::Query(query) =
            self.compile_named_query(&catalog, &envelope.query.source, &envelope.query.name)?
        else {
            return Err(OmniError::manifest(
                "a replay envelope names an `explain` statement, which runs nothing",
            ));
        };
        let accepted = engine::accept_replay(&query, envelope, &catalog)?;
        let plan = &accepted.bound().plan;
        let graph_index = if engine::plan_traverses(plan) {
            engine::GraphIndexHandle::cached(
                Arc::clone(&**self),
                resolved.snapshot.clone(),
                engine::plan_edge_types(plan, &catalog),
                catalog.system_columns,
            )
        } else {
            engine::GraphIndexHandle::none()
        };
        let context = engine::EngineContext {
            snapshot: Some(&resolved.snapshot),
            catalog: &catalog,
            graph_index: Arc::new(graph_index),
            load: None,
            planned: Default::default(),
        };
        engine::execute(accepted, &context).await
    }

    /// Ordinary and inspected reads use the same lazy graph index. An
    /// index-served traversal with no `AntiJoin` never builds the CSR.
    fn query_graph_index(
        &self,
        ir: &QueryIR,
        snapshot: &Snapshot,
        catalog: &Catalog,
    ) -> engine::GraphIndexHandle {
        let needs_graph = ir
            .pipeline
            .iter()
            .any(|op| matches!(op, IROp::Expand { .. } | IROp::AntiJoin { .. }));
        if needs_graph {
            engine::GraphIndexHandle::cached(
                Arc::clone(&**self),
                snapshot.clone(),
                engine::referenced_edge_types(&ir.pipeline, catalog),
                catalog.system_columns,
            )
        } else {
            engine::GraphIndexHandle::none()
        }
    }

    async fn execute_compiled_query(
        &self,
        settings: &SessionSettings,
        query: &CompiledQuery,
        params: &ParamMap,
        snapshot: &Snapshot,
        catalog: &Arc<Catalog>,
    ) -> Result<QueryResult> {
        let graph_index = self.query_graph_index(&query.ir, snapshot, catalog);
        engine::execute_query(
            query,
            params,
            Some(snapshot),
            graph_index,
            catalog,
            &engine::EmbeddingResolver::new(self.embedding_cell(), self.embedding_config_ref()),
            settings,
        )
        .await
    }
}

impl Omnigraph {
    /// Compile the read statement `query_name` of `query_source` (a declaration,
    /// or `explain` over one), cached in `ReadCaches::compiled_queries`; errors are
    /// never cached. A hit needs the memoized catalog `Arc` of the schema gate.
    fn compile_named_query(
        &self,
        catalog: &Arc<Catalog>,
        query_source: &str,
        query_name: &str,
    ) -> Result<CompiledRead> {
        let cache = &self.read_caches().compiled_queries;
        let key = crate::runtime_cache::CompiledQueryCache::key_for(query_source, query_name);
        if let Some(compiled) = cache.get(catalog, &key) {
            return Ok(compiled);
        }
        let statement = omnigraph_compiler::find_read_statement(query_source, query_name)
            .map_err(super::query_lookup_error)?;
        let checked = CheckedRead::check(catalog, statement.decl())?;
        let ir = Arc::new(lower_query(catalog, checked.query())?);
        let query = CompiledQuery { ir, checked };
        let compiled = if statement.is_explain() {
            CompiledRead::Explain(query)
        } else {
            CompiledRead::Query(query)
        };
        crate::instrumentation::record_query_compile();
        cache.insert(catalog, key, compiled.clone());
        Ok(compiled)
    }
}
