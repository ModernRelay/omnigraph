use std::sync::Arc;

use lance::dataset::transaction::Transaction;
use serde::{Deserialize, Serialize};

use crate::error::{OmniError, Result};
use crate::graph_commit_id::is_valid_graph_commit_id;

/// Stable identity of one Lance transaction.
///
/// The read version links a commit to its base. The UUID distinguishes
/// transactions on that base. Lance can give the transaction file a new
/// attempt id, so only the recorded transaction supplies these fields.
/// A rebase may preserve both. An exact linear commit must additionally
/// land at the immediate successor of its base.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedTransactionIdentity {
    pub read_version: u64,
    pub uuid: String,
}

impl From<&Transaction> for StagedTransactionIdentity {
    fn from(transaction: &Transaction) -> Self {
        Self {
            read_version: transaction.read_version,
            uuid: transaction.uuid.clone(),
        }
    }
}

/// A detached registration and each detached parent in its history
/// need an identifiable transaction, including during retention planning.
pub fn required_transaction(version: u64, record: Option<&Transaction>) -> Result<&Transaction> {
    record.filter(|tx| !tx.uuid.is_empty()).ok_or_else(|| {
        OmniError::manifest_internal(format!("version {version} records no transaction identity"))
    })
}

/// Whether a Lance version id names a detached version (ADR 0067).
pub fn is_detached_version(version: u64) -> bool {
    version & lance_table::format::DETACHED_VERSION_MASK != 0
}

/// Transaction property naming the graph branch incarnation a detached
/// commit was staged against (detached-only tables ADR).
pub const STAGED_AGAINST_BRANCH_INCARNATION: &str = "omnigraph.staged_against_branch_incarnation";
/// Transaction property naming the logical graph head a detached commit was
/// staged against; empty when the branch had no materialized head.
pub const STAGED_AGAINST_GRAPH_HEAD: &str = "omnigraph.staged_against_graph_head";

/// The publication authority a detached commit was staged against: the
/// branch incarnation and the logical graph head its publish compares and
/// swaps on. Written into the staged transaction's properties so the
/// collector reads a manifest's owner from the manifest alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagingWitness {
    branch_incarnation: String,
    graph_head: Option<String>,
}

impl StagingWitness {
    pub fn new(
        identifier: &lance::dataset::refs::BranchIdentifier,
        graph_head: Option<&str>,
    ) -> Result<Self> {
        let branch_incarnation = serde_json::to_string(identifier).map_err(|error| {
            OmniError::manifest_internal(format!("branch identifier is not serializable: {error}"))
        })?;
        Ok(Self {
            branch_incarnation,
            graph_head: graph_head.map(str::to_string),
        })
    }

    pub fn branch_incarnation(&self) -> &str {
        &self.branch_incarnation
    }

    pub fn graph_head(&self) -> Option<&str> {
        self.graph_head.as_deref()
    }

    /// The witness a manifest's transaction records; `None` when a writer
    /// from before the witness staged it, or its authority is malformed.
    pub fn from_transaction(transaction: &Transaction) -> Option<Self> {
        let properties = transaction.transaction_properties.as_deref()?;
        let branch_incarnation = properties.get(STAGED_AGAINST_BRANCH_INCARNATION)?.clone();
        let identifier: lance::dataset::refs::BranchIdentifier =
            serde_json::from_str(&branch_incarnation).ok()?;
        if identifier == lance::dataset::refs::BranchIdentifier::missing_identifier_sentinel()
            || serde_json::to_string(&identifier).ok()? != branch_incarnation
            || identifier.version_mapping.iter().any(|(_, uuid)| {
                uuid.len() != 32
                    || uuid.bytes().all(|byte| byte == b'0')
                    || !uuid
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
        {
            return None;
        }
        let recorded_head = properties.get(STAGED_AGAINST_GRAPH_HEAD)?;
        let graph_head = if recorded_head.is_empty() {
            None
        } else {
            if !is_valid_graph_commit_id(recorded_head) {
                return None;
            }
            Some(recorded_head.clone())
        };
        Some(Self {
            branch_incarnation,
            graph_head,
        })
    }

    pub fn stamp(&self, transaction: &mut Transaction) {
        let mut properties = transaction
            .transaction_properties
            .as_deref()
            .cloned()
            .unwrap_or_default();
        properties.insert(
            STAGED_AGAINST_BRANCH_INCARNATION.to_string(),
            self.branch_incarnation.clone(),
        );
        properties.insert(
            STAGED_AGAINST_GRAPH_HEAD.to_string(),
            self.graph_head.clone().unwrap_or_default(),
        );
        transaction.transaction_properties = Some(Arc::new(properties));
    }
}

/// Edit one synthetic detached commit on disk without shifting any offsets.
/// Reopen the fixture on a fresh session to observe the edit.
#[cfg(any(test, feature = "test-util"))]
#[doc(hidden)]
pub mod transaction_fixture {
    use std::path::PathBuf;

    pub enum Edit {
        FileName,
        InlineUuid,
    }

    pub async fn edit(dataset: &lance::Dataset, edit: Edit) -> String {
        let table = match dataset.uri() {
            uri if uri.starts_with("file:") => {
                url::Url::parse(uri).unwrap().to_file_path().unwrap()
            }
            uri => PathBuf::from(uri),
        };
        let name = dataset.manifest_location().path.filename().unwrap();
        let path = table.join("_versions").join(name);
        let mut bytes = std::fs::read(&path).unwrap();
        let tx = dataset.read_transaction().await.unwrap().unwrap();
        let mut other = tx.uuid.clone();
        other.replace_range(..1, if tx.uuid.starts_with('0') { "1" } else { "0" });
        let file = dataset.manifest().transaction_file.as_deref().unwrap();
        let renamed = format!("{}-{other}.txn", tx.read_version);
        assert_eq!(file.len(), renamed.len());
        assert_ne!(file, renamed);
        let at = bytes
            .windows(file.len())
            .position(|w| w == file.as_bytes())
            .unwrap();
        match edit {
            Edit::FileName => {
                let dir = table.join("_transactions");
                std::fs::rename(dir.join(file), dir.join(&renamed)).unwrap();
                bytes[at..at + file.len()].copy_from_slice(renamed.as_bytes());
            }
            Edit::InlineUuid => {
                let start = dataset.manifest().transaction_section.unwrap();
                let section = &mut bytes[start..at];
                let mut matches = section
                    .windows(tx.uuid.len())
                    .enumerate()
                    .filter_map(|(i, w)| (w == tx.uuid.as_bytes()).then_some(i));
                let offset = matches.next().unwrap();
                assert_eq!(matches.next(), None);
                section[offset..offset + other.len()].copy_from_slice(other.as_bytes());
            }
        }
        std::fs::write(path, bytes).unwrap();
        other
    }
}
