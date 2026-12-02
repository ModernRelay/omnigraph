//! A session: one `Arc<Omnigraph>` and the settings every operation that
//! consults a setting reads from. The operations that consult a setting are
//! methods of [`Session`] and exist nowhere else; every other operation of
//! the handle is reachable through `Deref`.

use std::ops::Deref;
use std::sync::Arc;

use omnigraph_compiler::error::CompilerError;
use omnigraph_compiler::query::ast::{BranchDiffSides, BranchRead, SettingStmt};
use omnigraph_compiler::query::codes::Q003;
use omnigraph_compiler::query::diagnostic::QueryDiagnostic;
use omnigraph_compiler::query::parser::{has_settings_prefix, parse_query};
use omnigraph_compiler::settings::{
    DEFINITIONS, SessionSettings, SessionSettingsError, SettingId, SettingRow, SettingValue,
    Source, Sources,
};

use crate::db::Omnigraph;
use crate::error::{OmniError, Result};

#[cfg(feature = "test-util")]
use omnigraph_catalog::read_executor::ReadExecutor;

/// The scope of `set`: one file at the CLI, one request at the server, one
/// value an embedded caller builds. Never persisted; never shared between
/// requests.
#[derive(Clone)]
pub struct Session {
    db: Arc<Omnigraph>,
    settings: SessionSettings,
    sources: Sources,
    baseline: SessionSettings,
    baseline_sources: Sources,
    #[cfg(feature = "test-util")]
    read_executor: Option<Arc<dyn ReadExecutor>>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("settings", &self.settings)
            .field("sources", &self.sources)
            .field("baseline", &self.baseline)
            .finish_non_exhaustive()
    }
}

impl Omnigraph {
    /// A session over this handle whose baseline is `settings` with the
    /// given sources, the pair [`omnigraph_compiler::settings::from_env`]
    /// returns for a process door.
    pub fn session(self: &Arc<Self>, settings: SessionSettings, sources: Sources) -> Session {
        Session {
            db: Arc::clone(self),
            baseline: settings.clone(),
            baseline_sources: sources,
            settings,
            sources,
            #[cfg(feature = "test-util")]
            read_executor: None,
        }
    }
}

impl Deref for Session {
    type Target = Arc<Omnigraph>;

    fn deref(&self) -> &Arc<Omnigraph> {
        &self.db
    }
}

impl Session {
    /// A session whose baseline is `settings` with every source `default`:
    /// `show` reports `default` and `reset` returns to these values.
    pub fn from_defaults(db: Arc<Omnigraph>, settings: SessionSettings) -> Session {
        db.session(settings, [Source::Default; DEFINITIONS.len()])
    }

    /// The same session over a reopened handle: settings, sources and the
    /// baseline survive as they are.
    pub fn rebind(self, db: Arc<Omnigraph>) -> Session {
        self.detach().attach(db)
    }

    /// Drop the handle and keep the settings: a restart releases the old
    /// `Arc<Omnigraph>` before it reopens the store.
    pub fn detach(self) -> Detached {
        Detached {
            settings: self.settings,
            sources: self.sources,
            baseline: self.baseline,
            baseline_sources: self.baseline_sources,
            #[cfg(feature = "test-util")]
            read_executor: self.read_executor,
        }
    }

    /// This session with its reads run on `executor` instead of the engine's
    /// planner; survives `detach` and `rebind`.
    #[cfg(feature = "test-util")]
    pub fn with_read_executor(mut self, executor: Arc<dyn ReadExecutor>) -> Self {
        self.read_executor = Some(executor);
        self
    }

    #[cfg(feature = "test-util")]
    pub(crate) fn read_executor(&self) -> Option<&Arc<dyn ReadExecutor>> {
        self.read_executor.as_ref()
    }

    pub fn db(&self) -> &Arc<Omnigraph> {
        &self.db
    }

    pub fn settings(&self) -> &SessionSettings {
        &self.settings
    }

    /// Whether `id` was set by the operator (environment, file or request)
    /// rather than left at its definition's default.
    fn is_explicit(&self, id: SettingId) -> bool {
        self.sources[id as usize] != Source::Default
    }

    /// The memory one load statement may track. An explicit `query_memory_bytes`
    /// is the operator's choice and is used as given; otherwise the default is
    /// derived from the memory this process can use
    /// ([`crate::memory_budget`]), never below the setting's own default, so an
    /// ordinary first load is admitted on an ordinary host.
    pub fn load_memory_bytes(&self) -> u64 {
        let configured = self.settings.query_memory_bytes();
        if self.is_explicit(SettingId::QueryMemoryBytes) {
            configured
        } else {
            configured.max(crate::memory_budget::default_load_memory())
        }
    }

    /// The largest `load csv` source: an explicit `load_source_max_bytes` as
    /// given, else the default raised to a tenth of the load allowance. A
    /// source is read in pieces and parsed into about eight times its size in
    /// tracked memory, so a tenth is the largest the allowance admits; a larger
    /// one is refused by the memory admission, which names `query_memory_bytes`.
    pub fn load_csv_source_bound(&self) -> u64 {
        let configured = self.settings.load_source_max_bytes();
        if self.is_explicit(SettingId::LoadSourceMaxBytes) {
            configured
        } else {
            configured.max(self.load_memory_bytes() / 10)
        }
    }

    /// The allowance of one staged-write input of a `load csv` overwrite (a
    /// reader batch of up to 8,192 rows): an explicit `write_max_bytes` as
    /// given, else the default raised to a sixteenth of the load allowance, so
    /// rows wider than 4 KiB (vector columns, long text) are staged, not refused.
    pub(crate) fn load_overwrite_batch_budget(&self) -> crate::storage_layer::WriteBudget {
        let configured = self.settings.write_max_bytes();
        if self.is_explicit(SettingId::WriteMaxBytes) {
            crate::storage_layer::WriteBudget::from_bytes(configured)
        } else {
            crate::storage_layer::WriteBudget::from_bytes(
                configured.max(self.load_memory_bytes() / 16),
            )
        }
    }

    /// The settings this session started from, which `reset` returns to.
    pub fn baseline(&self) -> &SessionSettings {
        &self.baseline
    }

    pub fn sources(&self) -> &Sources {
        &self.sources
    }

    /// Assign one setting for the rest of the session. The only mutator.
    ///
    /// # Errors
    ///
    /// The definition's refusal of `value`, or of a setting read only at
    /// start; the session is unchanged then.
    pub fn set(
        &mut self,
        id: SettingId,
        value: &SettingValue,
        source: Source,
    ) -> std::result::Result<(), SessionSettingsError> {
        id.refuse_per_command()?;
        self.settings.set(id, value)?;
        self.sources[id as usize] = source;
        Ok(())
    }

    /// Restore one setting, or every setting on `None`, to the baseline and
    /// its source.
    pub fn reset(&mut self, id: Option<SettingId>) {
        let ids = id.map_or_else(|| SettingId::ALL.to_vec(), |id| vec![id]);
        for id in ids {
            let index = id as usize;
            self.settings.copy_field(&self.baseline, id);
            self.sources[index] = self.baseline_sources[index];
        }
    }

    /// Apply one line of a settings prefix: a `set` with source `file`, a
    /// `reset` from the baseline.
    ///
    /// # Errors
    ///
    /// As [`Session::set`].
    pub fn apply(&mut self, stmt: &SettingStmt) -> std::result::Result<(), SessionSettingsError> {
        match stmt {
            SettingStmt::Set { id, value } => self.set(*id, value, Source::File),
            SettingStmt::Reset { id } => {
                self.reset(*id);
                Ok(())
            }
        }
    }

    /// The `show` rows: one setting, or every setting in definition order.
    pub fn show(&self, id: Option<SettingId>) -> Vec<SettingRow> {
        let ids = id.map_or_else(|| SettingId::ALL.to_vec(), |id| vec![id]);
        ids.into_iter()
            .map(|id| self.settings.row(id, self.sources[id as usize]))
            .collect()
    }

    /// [`Omnigraph::commit_changes_page`] under this session's
    /// `change_lineage`.
    pub async fn commit_changes_page(
        &self,
        commit_id: &str,
        scope: &crate::changes::ChangeFeedScope,
        page_token: Option<&str>,
        max_changes: Option<usize>,
        max_bytes: Option<u64>,
    ) -> Result<crate::changes::CommitChangesPage> {
        self.db
            .commit_changes_page_under(
                commit_id,
                scope,
                page_token,
                max_changes,
                max_bytes,
                self.settings.change_lineage(),
            )
            .await
    }

    /// [`Omnigraph::poll_change_feed`] under this session's `change_lineage`.
    pub async fn poll_change_feed(
        &self,
        request: crate::changes::ChangeFeedRequest,
    ) -> Result<crate::changes::ChangeFeedPage> {
        self.db
            .poll_change_feed_under(request, self.settings.change_lineage())
            .await
    }

    /// [`Omnigraph::diff_page`] under this session's `change_lineage`.
    pub async fn diff_page(
        &self,
        request: &crate::changes::GraphDiffRequest,
    ) -> Result<crate::changes::GraphDiffPage> {
        self.db
            .diff_page_under(request, self.settings.change_lineage())
            .await
    }

    /// [`Omnigraph::diff_page_readable`] under this session's
    /// `change_lineage`.
    pub async fn diff_page_readable(
        &self,
        request: &crate::changes::GraphDiffRequest,
        can_read: &mut crate::db::ReadCheck<'_>,
    ) -> Result<crate::changes::GraphDiffPage> {
        self.db
            .diff_page_readable_under(request, can_read, self.settings.change_lineage())
            .await
    }

    /// Answer a branch control read (`branch diff`, `branch merge-base`,
    /// `branch merge … dry run`) with the engine call it names, an unspelled
    /// `into` meaning `main`. It reads lineage and tables and writes nothing;
    /// a transport authorizes the branches it names before calling it.
    pub async fn branch_read(&self, read: &BranchRead) -> Result<crate::changes::BranchReadAnswer> {
        use crate::changes::{BranchReadAnswer, ChangeFeedScope, GraphDiffRequest, GraphDiffSides};

        let target = |into: &Option<String>| into.clone().unwrap_or_else(|| "main".to_string());
        Ok(match read {
            BranchRead::Diff { sides, page } => {
                let sides = match sides {
                    BranchDiffSides::Branch { source, into } => GraphDiffSides::Branch {
                        source: source.clone(),
                        target: target(into),
                    },
                    BranchDiffSides::Between { from, to } => GraphDiffSides::Between {
                        from: from.clone(),
                        to: to.clone(),
                    },
                };
                BranchReadAnswer::Diff(
                    self.diff_page(&GraphDiffRequest {
                        sides,
                        scope: ChangeFeedScope::default(),
                        page_token: page.after_page.clone(),
                        max_changes: page.limit,
                        max_bytes: None,
                    })
                    .await?,
                )
            }
            BranchRead::MergeBase { source, into } => {
                let target = target(into);
                let base = self.merge_base(source, &target).await?;
                BranchReadAnswer::MergeBase {
                    source: source.clone(),
                    target,
                    base,
                }
            }
            BranchRead::MergeDryRun { source, into } => {
                let target = target(into);
                let result = self.branch_merge_dry_run(source, &target).await?;
                BranchReadAnswer::MergeDryRun {
                    source: source.clone(),
                    target,
                    outcome: result.outcome,
                }
            }
        })
    }

    /// The settings one call runs under: the session's, with the settings
    /// prefix of `source` applied in file order on a copy. The session is
    /// unchanged. A source without a prefix (`has_settings_prefix`) is not
    /// parsed here, so a warm query reaches its compiled-query cache without
    /// a parse.
    ///
    /// # Errors
    ///
    /// A prefix the parser or the definition refuses.
    pub fn effective(&self, source: &str) -> Result<SessionSettings> {
        if !has_settings_prefix(source) {
            return Ok(self.settings.clone());
        }
        let file = parse_query(source).map_err(OmniError::Compiler)?;
        let scoped = self.with_prefix(&file.settings).map_err(|error| {
            OmniError::Compiler(CompilerError::query(QueryDiagnostic::parse(
                Q003,
                error.to_string(),
                None,
            )))
        })?;
        Ok(scoped.settings)
    }

    /// A copy of this session with a settings prefix applied in file order;
    /// this session is unchanged.
    ///
    /// # Errors
    ///
    /// The first line the definition refuses.
    pub fn with_prefix(
        &self,
        stmts: &[SettingStmt],
    ) -> std::result::Result<Session, SessionSettingsError> {
        let mut scoped = self.clone();
        for stmt in stmts {
            scoped.apply(stmt)?;
        }
        Ok(scoped)
    }
}

/// A session with no handle: the settings, sources and baseline of a
/// [`Session`] whose `Arc<Omnigraph>` was dropped, until `attach` gives them
/// a reopened one.
#[derive(Debug, Clone)]
pub struct Detached {
    settings: SessionSettings,
    sources: Sources,
    baseline: SessionSettings,
    baseline_sources: Sources,
    #[cfg(feature = "test-util")]
    read_executor: Option<Arc<dyn ReadExecutor>>,
}

impl Detached {
    /// The same settings over a reopened handle.
    pub fn attach(self, db: Arc<Omnigraph>) -> Session {
        Session {
            db,
            settings: self.settings,
            sources: self.sources,
            baseline: self.baseline,
            baseline_sources: self.baseline_sources,
            #[cfg(feature = "test-util")]
            read_executor: self.read_executor,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCHEMA: &str = "node Person { name: String @key }\n";

    fn seeded_settings() -> SessionSettings {
        SessionSettings::default()
            .with("merge_lineage", "off")
            .unwrap()
            .with("stage_write_concurrency", "4")
            .unwrap()
    }

    fn seeded_sources() -> Sources {
        let mut sources = [Source::Default; DEFINITIONS.len()];
        sources[SettingId::MergeLineage as usize] = Source::Env;
        sources[SettingId::StageWriteConcurrency as usize] = Source::Env;
        sources
    }

    async fn seeded_session(dir: &tempfile::TempDir) -> Session {
        let uri = dir.path().to_str().unwrap();
        let db = Arc::new(Omnigraph::init(uri, SCHEMA).await.unwrap());
        db.session(seeded_settings(), seeded_sources())
    }

    fn shown(session: &Session, id: SettingId) -> (String, Source) {
        let rows = session.show(Some(id));
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].name, id.name());
        (rows[0].value.clone(), rows[0].source)
    }

    #[test]
    fn write_max_bytes_default_is_the_keyed_write_constant() {
        assert_eq!(
            SessionSettings::default().write_max_bytes(),
            crate::storage_layer::KEYED_WRITE_MAX_BYTES
        );
        assert_eq!(
            SettingId::WriteMaxBytes.spec().default,
            crate::storage_layer::KEYED_WRITE_MAX_BYTES.to_string()
        );
        assert!(matches!(
            SettingId::WriteMaxBytes.spec().kind,
            omnigraph_compiler::settings::SettingKind::Integer { min: 1, max: None }
        ));
    }

    #[test]
    fn history_release_bytes_default_is_the_catalog_constant() {
        assert_eq!(
            SessionSettings::default().history_release_bytes(),
            omnigraph_catalog::HISTORY_RELEASE_BYTES
        );
        assert_eq!(
            SettingId::HistoryReleaseBytes.spec().default,
            omnigraph_catalog::HISTORY_RELEASE_BYTES.to_string()
        );
        let omnigraph_compiler::settings::SettingKind::Integer { max, .. } =
            SettingId::HistoryReleaseBytes.spec().kind
        else {
            panic!("history_release_bytes is an integer setting");
        };
        assert_eq!(
            max,
            Some(omnigraph_catalog::HISTORY_RELEASE_BYTES as i64),
            "a session may only lower the budget: the row's maximum is the production constant"
        );
    }

    fn assert_at_baseline(session: &Session) {
        assert_eq!(session.settings(), &seeded_settings());
        assert_eq!(session.sources(), &seeded_sources());
        let rows = session.show(None);
        assert_eq!(rows.len(), DEFINITIONS.len());
        for (row, id) in rows.iter().zip(SettingId::ALL) {
            assert_eq!(row.value, seeded_settings().get(id));
            assert_eq!(row.source, seeded_sources()[id as usize]);
        }
    }

    #[tokio::test]
    async fn baseline_reset_and_refusals_hold_value_and_source_together() {
        let dir = tempfile::tempdir().unwrap();
        let mut session = seeded_session(&dir).await;
        assert_eq!(
            shown(&session, SettingId::MergeLineage),
            ("off".to_string(), Source::Env)
        );
        assert_eq!(
            shown(&session, SettingId::StageWriteConcurrency),
            ("4".to_string(), Source::Env)
        );
        assert_eq!(
            shown(&session, SettingId::RrfPlan),
            ("auto".to_string(), Source::Default)
        );

        session
            .apply(&SettingStmt::Set {
                id: SettingId::MergeLineage,
                value: SettingValue::Ident("on".to_string()),
            })
            .unwrap();
        session
            .set(
                SettingId::StageWriteConcurrency,
                &SettingValue::Integer(2),
                Source::Request,
            )
            .unwrap();
        assert_eq!(
            shown(&session, SettingId::MergeLineage),
            ("on".to_string(), Source::File)
        );
        assert_eq!(
            shown(&session, SettingId::StageWriteConcurrency),
            ("2".to_string(), Source::Request)
        );

        session.reset(Some(SettingId::MergeLineage));
        assert_eq!(
            shown(&session, SettingId::MergeLineage),
            ("off".to_string(), Source::Env)
        );
        assert_eq!(
            shown(&session, SettingId::StageWriteConcurrency),
            ("2".to_string(), Source::Request)
        );

        let wrong_kind = session
            .set(
                SettingId::StageWriteConcurrency,
                &SettingValue::Ident("wide".to_string()),
                Source::File,
            )
            .unwrap_err();
        assert!(matches!(
            wrong_kind,
            SessionSettingsError::WrongKind {
                setting: SettingId::StageWriteConcurrency,
                ..
            }
        ));
        let unknown_value = session
            .set(
                SettingId::MergeLineage,
                &SettingValue::Ident("sometimes".to_string()),
                Source::File,
            )
            .unwrap_err();
        assert!(matches!(
            unknown_value,
            SessionSettingsError::UnknownValue {
                setting: SettingId::MergeLineage,
                ..
            }
        ));
        let out_of_range = session
            .set(
                SettingId::StageWriteConcurrency,
                &SettingValue::Integer(0),
                Source::Request,
            )
            .unwrap_err();
        assert!(matches!(
            out_of_range,
            SessionSettingsError::OutOfRange {
                setting: SettingId::StageWriteConcurrency,
                ..
            }
        ));
        assert_eq!(
            shown(&session, SettingId::MergeLineage),
            ("off".to_string(), Source::Env),
            "a refused assignment changes neither value nor source"
        );
        assert_eq!(
            shown(&session, SettingId::StageWriteConcurrency),
            ("2".to_string(), Source::Request)
        );

        session.apply(&SettingStmt::Reset { id: None }).unwrap();
        assert_at_baseline(&session);

        let refused = session
            .effective("set merge_lineage = sometimes;\nshow all;")
            .unwrap_err();
        assert!(matches!(refused, OmniError::Compiler(_)), "{refused:?}");
        assert!(
            refused.to_string().contains(
                "unknown value `sometimes` for setting `merge_lineage`; expected one of off, on, verify"
            ),
            "{refused}"
        );
        assert_at_baseline(&session);
    }
}
