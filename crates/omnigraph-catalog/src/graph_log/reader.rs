//! The graph log's reader: the second implementation of the reader seam's
//! trait, selected for the graphs of a process told the log. The dataset a read hands
//! it is the branch's anchor, the `__manifest` dataset whose version stands
//! still under the log; the number a read asks for is a position of the
//! branch's log, and the rows are the entry at that position folded over its
//! snapshot, with a chain version that landed above the entry's base (a branch
//! row, a cold fragment, a schema contract, whose entry was lost) folded in as
//! the publisher folds it. One log store state per control session, graph root
//! and branch, shared with the commit point of the same session, so a read in
//! the branch's owner costs no request while the owner holds the tail.

use std::sync::Arc;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use lance::Dataset;
use lance::dataset::refs::BranchIdentifier;
use lance_table::format::Fragment;

use super::log::{LogStore, SharedLogStore, checkpoint_of, drained_through, rows_over_landed};
use super::publisher::GraphLogCommit;
use crate::error::{OmniError, Result};
use crate::reader_seam::{ManifestRowsReader, OnBranch, Resolved};
use crate::state::{
    self, ChainReader, LineageRegistry, ManifestRows, SchemaContractHead, SchemaContractRow,
};

/// How many sources up a branch's line a number is looked for: a longer line
/// is a log that names itself as a source.
const FORK_LINE: usize = 4096;

/// The reader of one graph's log for one session.
pub(crate) struct LogReader {
    root_uri: String,
    session: Arc<lance::session::Session>,
    store: Arc<SharedLogStore>,
}

impl LogReader {
    /// The reader of the graph at `root_uri` for `session` over `store`, the
    /// store the commit points selected with it share.
    pub(crate) fn new(
        root_uri: &str,
        session: &Arc<lance::session::Session>,
        store: Arc<SharedLogStore>,
    ) -> Self {
        Self {
            root_uri: root_uri.trim_end_matches('/').to_string(),
            session: Arc::clone(session),
            store,
        }
    }

    /// The entry at the position `number` with the anchor opened at the
    /// version it stands on. A number below the first entry of `branch` is its
    /// source's, as a version at or below a fork point is on the chain, and is
    /// looked up in the source's log, and so on up the branch's line.
    pub(crate) async fn resolve(&self, branch: OnBranch<'_>, number: u64) -> Result<Resolved> {
        let mut store = self.store_of(branch).await?;
        for _ in 0..FORK_LINE {
            if let Some(entry) = store.entry_at(number).await? {
                let dataset = crate::layout::open_manifest_dataset_native_at_with_session(
                    &self.root_uri,
                    entry.native_branch.as_deref(),
                    entry.base_version,
                    &self.session,
                )
                .await?;
                return Ok(Resolved {
                    dataset,
                    at: number,
                });
            }
            if store.origin().is_none() {
                store.newest_entry().await?;
            }
            let first = match (store.origin(), store.known_tail()) {
                (Some(origin), Some(newest)) if number >= origin && number <= newest => {
                    return Err(OmniError::HistoricalVersionReclaimed {
                        published_dataset_version: number,
                    });
                }
                (Some(origin), _) if number < origin => store.entry_at(origin).await?,
                _ => None,
            };
            match first {
                Some(first) if first.base_branch != first.native_branch => {
                    store = self.store.of(first.base_branch.as_deref()).await?;
                }
                _ => {
                    let (root, session) = (&self.root_uri, &self.session);
                    let dataset = match branch {
                        OnBranch::Native(native) => {
                            crate::layout::open_manifest_dataset_native_at_with_session(
                                root,
                                Some(native),
                                number,
                                session,
                            )
                            .await?
                        }
                        OnBranch::Main | OnBranch::Named(_) => {
                            crate::layout::open_manifest_dataset_at_with_session(
                                root,
                                branch.name(),
                                number,
                                session,
                            )
                            .await?
                        }
                    };
                    return Ok(Resolved {
                        dataset,
                        at: number,
                    });
                }
            }
        }
        Err(OmniError::manifest_internal(format!(
            "the graph log at '{}' names more than {FORK_LINE} sources above one branch",
            self.root_uri
        )))
    }

    /// The log of `branch`: a logical name is the live branch the
    /// registrations name.
    async fn store_of(&self, branch: OnBranch<'_>) -> Result<Arc<LogStore>> {
        match branch {
            OnBranch::Main => self.store.of(None).await,
            OnBranch::Native(native) => self.store.of(Some(native)).await,
            OnBranch::Named(logical) => {
                let dataset = crate::layout::open_manifest_dataset_with_session(
                    &self.root_uri,
                    Some(logical),
                    &self.session,
                )
                .await?;
                self.store.of(dataset.manifest().branch.as_deref()).await
            }
        }
    }

    /// The refusal of a read at `at`, a position the branch's log does not
    /// hold; for a log with no entry at all it names the layout of one log a
    /// graph when the root holds that.
    async fn no_entry(&self, store: &LogStore, at: u64) -> OmniError {
        let root = &self.root_uri;
        let missing = format!("the graph log at '{root}' holds no entry at position {at}");
        let of_no_branch = match store.origin() {
            Some(_) => Ok(false),
            None => store.holds_entries_of_no_branch().await,
        };
        match of_no_branch {
            Ok(false) => OmniError::manifest_internal(missing),
            Ok(true) => OmniError::manifest_internal(format!(
                "{missing}: its entries lie directly under `__log/entries/`, the layout of one \
                 log a graph, and this build reads a branch's log under `__log/entries/<branch>/`"
            )),
            Err(unlisted) => unlisted,
        }
    }

    /// The rows at the position `at` over `dataset`, the branch's anchor. An
    /// entry's rows carry the contract's text always; a version above the entry's
    /// base, a checkpoint apart, is scanned with it only when `with_contract`.
    async fn rows_at(
        &self,
        dataset: &Dataset,
        at: u64,
        with_contract: bool,
    ) -> Result<ManifestRows> {
        let store = self.store.of(dataset.manifest().branch.as_deref()).await?;
        let Some(entry) = store.entry_at(at).await? else {
            if store.origin().is_none() {
                store.newest_entry().await?;
            }
            return match (store.origin(), store.known_tail()) {
                (Some(origin), Some(newest)) if at >= origin && at <= newest => {
                    Err(OmniError::HistoricalVersionReclaimed {
                        published_dataset_version: at,
                    })
                }
                (Some(origin), _) if at < origin => chain_rows(dataset, at, with_contract).await,
                _ => Err(self.no_entry(&store, at).await),
            };
        };
        let landed_above =
            dataset.version().version > entry.base_version && checkpoint_of(dataset).is_none();
        let mut rows = match landed_above {
            true => {
                let scanned = chain_rows(dataset, dataset.version().version, with_contract).await?;
                match drained_through(dataset) == Some(at) {
                    true => scanned,
                    false => rows_over_landed(entry.rows()?, scanned),
                }
            }
            false => entry.rows()?,
        };
        rows.branch_rows = Arc::new(crate::BranchRows::decode(dataset.manifest())?);
        Ok(rows)
    }
}

/// The chain's rows at `version` of `dataset`, with the contract's text or projected.
async fn chain_rows(dataset: &Dataset, version: u64, with_contract: bool) -> Result<ManifestRows> {
    match with_contract {
        true => Ok(ChainReader.rows_with_contract(dataset, version).await?.0),
        false => ChainReader.rows_projected(dataset, version).await,
    }
}

/// The newest incarnation of the branch `dataset` is checked out on, under
/// the log: its tail position as the number, with the branch's identifier
/// read as the chain's probe reads it; the chain's probe where the log holds
/// nothing of the branch.
pub(crate) async fn newest_incarnation(
    store: &LogStore,
    dataset: &Dataset,
    active_branch: Option<&str>,
    main: Option<&Dataset>,
) -> Result<crate::ManifestIncarnation> {
    let Some(position) = store.probe_tail().await? else {
        return crate::probe_dataset_latest_incarnation(dataset, active_branch, main).await;
    };
    let branch_identifier = match (active_branch, main) {
        (None, _) => BranchIdentifier::main(),
        (Some(branch), Some(main)) => {
            crate::probe_latest_incarnation_by_rows(dataset, branch, main)
                .await?
                .branch_identifier()
                .clone()
        }
        (Some(_), None) => {
            return Err(OmniError::manifest_internal(
                "named coordinator has no main manifest",
            ));
        }
    };
    Ok(crate::ManifestIncarnation::at_number(
        position,
        branch_identifier,
    ))
}

/// Whether `dataset` stands at a detached version, a candidate's rows, which
/// the chain's reader reads whatever the format.
fn detached(dataset: &Dataset) -> bool {
    lance_table::format::is_detached_version(dataset.version().version)
}

#[async_trait]
impl ManifestRowsReader for LogReader {
    async fn rows_projected(&self, dataset: &Dataset, at: u64) -> Result<ManifestRows> {
        match detached(dataset) {
            true => ChainReader.rows_projected(dataset, at).await,
            false => self.rows_at(dataset, at, false).await,
        }
    }

    async fn rows_with_contract(
        &self,
        dataset: &Dataset,
        at: u64,
    ) -> Result<(ManifestRows, Result<SchemaContractRow>)> {
        if detached(dataset) {
            return ChainReader.rows_with_contract(dataset, at).await;
        }
        let rows = self.rows_at(dataset, at, true).await?;
        let contract = state::contract_of_rows(dataset, &rows, at);
        Ok((rows, contract))
    }

    async fn rows_with_contract_and_batch(
        &self,
        dataset: &Dataset,
        at: u64,
    ) -> Result<(ManifestRows, Result<SchemaContractRow>, Option<RecordBatch>)> {
        if detached(dataset) {
            return ChainReader.rows_with_contract_and_batch(dataset, at).await;
        }
        let (rows, contract) = self.rows_with_contract(dataset, at).await?;
        Ok((rows, contract, None))
    }

    /// A contract's text lands with a `__manifest` version, so the anchor's
    /// own row is the contract of every position over it, and `expected`, the
    /// head the fold holds, guards it.
    async fn schema_contract(
        &self,
        dataset: &Dataset,
        _at: u64,
        expected: Option<&SchemaContractHead>,
    ) -> Result<SchemaContractRow> {
        ChainReader
            .schema_contract(dataset, dataset.version().version, expected)
            .await
    }

    async fn cold_registry(
        &self,
        dataset: &Dataset,
        at: u64,
        fragments: &[Fragment],
    ) -> Result<LineageRegistry> {
        ChainReader.cold_registry(dataset, at, fragments).await
    }

    async fn newest(
        &self,
        dataset: &Dataset,
        active_branch: Option<&str>,
        main: Option<&Dataset>,
    ) -> Result<crate::ManifestIncarnation> {
        if detached(dataset) {
            return ChainReader.newest(dataset, active_branch, main).await;
        }
        let native = dataset.manifest().branch.clone();
        GraphLogCommit::settle_owed(
            &self.root_uri,
            &self.session,
            &self.store,
            native.as_deref(),
        )
        .await?;
        let store = self.store.of(native.as_deref()).await?;
        newest_incarnation(&store, dataset, active_branch, main).await
    }

    async fn opened_at(&self, dataset: &Dataset) -> Result<u64> {
        if detached(dataset) {
            return ChainReader.opened_at(dataset).await;
        }
        let native = dataset.manifest().branch.clone();
        GraphLogCommit::settle_owed(
            &self.root_uri,
            &self.session,
            &self.store,
            native.as_deref(),
        )
        .await?;
        Ok(self
            .store
            .of(native.as_deref())
            .await?
            .probe_tail()
            .await?
            .unwrap_or(dataset.version().version))
    }

    async fn locate(&self, branch: OnBranch<'_>, number: u64) -> Result<Option<Resolved>> {
        match lance_table::format::is_detached_version(number) {
            true => Ok(None),
            false => self.resolve(branch, number).await.map(Some),
        }
    }
}
