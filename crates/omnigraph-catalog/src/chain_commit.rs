//! The chain as the catalog's commit point: the first implementation of
//! [`CommitPoint`], the one every graph commits through until another is
//! selected for it. The chain's commit is the next `__manifest` version of the
//! branch, written by the chain's storage: [`ChainCommit`], whose opens and
//! version writes stand beside the first writer in `publisher.rs`.

use std::sync::Arc;

use async_trait::async_trait;
use lance::Dataset;

use crate::error::{CompletionEvidence, OmniError, Result};
use crate::publisher::{ChainCommit, CommitPoint, Committed, LoadedPublishState, Record};
use crate::state::{GraphLineageRow, read_manifest_rows_projected};

#[async_trait]
impl CommitPoint for ChainCommit {
    async fn load(&self) -> Result<LoadedPublishState> {
        self.open_publish_state().await
    }

    async fn allocate(&self, floor: u64) -> Result<u64> {
        Ok(floor)
    }

    async fn commit(&self, record: Record<'_>) -> Result<Committed> {
        match record {
            Record::Publication(publication) => {
                let Some(landed) = self.write_version(publication, &[]).await? else {
                    return Ok(Committed::Lost);
                };
                let version = landed.version().version;
                if version != publication.number {
                    return Err(OmniError::manifest_internal(format!(
                        "manifest commit at version {version} is durable but its rows carry \
                         manifest version {}; the coordinator's view is stale, reopen the graph",
                        publication.number
                    ))
                    .with_completion_evidence(CompletionEvidence::Uncertain));
                }
                Ok(Committed::at(landed, version))
            }
            Record::Claim {
                claim,
                dataset,
                rows,
                cold,
            } => match self.merge_rows(dataset.clone(), rows, cold, &[]).await {
                Ok(landed) => {
                    let version = landed.version().version;
                    Ok(Committed::at(landed, version))
                }
                Err(failure) => self.read_back_claim(claim, &dataset, failure).await,
            },
            Record::Row {
                intent,
                dataset,
                rows,
                entries,
            } => {
                let landed = self.write_row(intent, dataset, rows, entries).await?;
                let decoded = crate::BranchRows::decode(landed.manifest())
                    .map_err(|err| err.with_completion_evidence(CompletionEvidence::Uncertain))?;
                rows.branch_rows = Arc::new(decoded);
                let version = landed.version().version;
                Ok(Committed::at(landed, version))
            }
            #[cfg(any(test, feature = "dst"))]
            Record::BranchStart { source, .. } => {
                Ok(Committed::at(source.clone(), source.version().version))
            }
        }
    }

    async fn newest(
        &self,
        dataset: &Dataset,
        active_branch: Option<&str>,
        main: Option<&Dataset>,
    ) -> Result<crate::ManifestIncarnation> {
        crate::probe_dataset_latest_incarnation(dataset, active_branch, main).await
    }

    async fn head_at(
        &self,
        dataset: &Dataset,
        native: Option<&str>,
        number: u64,
    ) -> Result<GraphLineageRow> {
        head_at(dataset, native, number).await
    }

    fn forget(&self) {}

    fn released(&self, _native: &str) {}

    fn for_main(&self, chain: Arc<ChainCommit>) -> Arc<dyn CommitPoint> {
        chain
    }

    fn rebound(&self, chain: Arc<ChainCommit>) -> Arc<dyn CommitPoint> {
        chain
    }
}

/// The head commit the chain holds at `number`, the `__manifest` version of
/// the branch `native` checked out from `dataset`.
pub(crate) async fn head_at(
    dataset: &Dataset,
    native: Option<&str>,
    number: u64,
) -> Result<GraphLineageRow> {
    let current = crate::branch_base::checkout(dataset, (native, Some(number)))
        .await
        .map_err(OmniError::storage)?;
    Ok(read_manifest_rows_projected(&current).await?.head)
}
