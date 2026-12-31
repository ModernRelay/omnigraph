//! Pure history selections, prepared after the existing client-resolution boundary.

use omnigraph_api_types::{ChangeOp, EntityKind};

use super::args::{ChangeKindArg, ChangeOpArg};
use crate::client::{ChangeFilterArgs, ChangePageLimits};

/// An explicit token requests exactly one page and preserves the server's
/// default limit. Automatic traversal asks for the public maximum unless set.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Pagination {
    pub(super) token: Option<String>,
    pub(super) limits: ChangePageLimits,
}
impl Pagination {
    pub(super) fn from_args(token: Option<String>, mut limits: ChangePageLimits) -> Self {
        if token.is_none() {
            limits
                .limit
                .get_or_insert(omnigraph::changes::COMMIT_CHANGES_MAX_CHANGES);
        }
        Self { token, limits }
    }
}

pub(super) struct ChangeFilter {
    kinds: Vec<EntityKind>,
    types: Vec<String>,
    ops: Vec<ChangeOp>,
}

impl ChangeFilter {
    pub(super) fn from_args(
        kinds: Vec<ChangeKindArg>,
        types: Vec<String>,
        ops: Vec<ChangeOpArg>,
    ) -> Self {
        Self {
            kinds: kinds.into_iter().map(Into::into).collect(),
            types,
            ops: ops.into_iter().map(Into::into).collect(),
        }
    }

    pub(super) fn as_args(&self) -> ChangeFilterArgs<'_> {
        ChangeFilterArgs {
            kinds: &self.kinds,
            types: &self.types,
            ops: &self.ops,
        }
    }
}

pub(super) enum CommitListSelection {
    Published,
    Unpublished,
    Unattached,
}

impl CommitListSelection {
    pub(super) fn from_args(unpublished: bool, unattached: bool) -> Self {
        if unattached {
            Self::Unattached
        } else if unpublished {
            Self::Unpublished
        } else {
            Self::Published
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ChangePageLimits, Pagination};

    #[test]
    fn explicit_page_preserves_server_default_while_automatic_uses_public_maximum() {
        for limit in [None, Some(0), Some(17), Some(usize::MAX)] {
            for max_spool_bytes in [0, 1, u64::MAX] {
                let limits = ChangePageLimits {
                    limit,
                    max_spool_bytes,
                };
                let token = Some("opaque".into());
                assert_eq!(
                    Pagination::from_args(token.clone(), limits),
                    Pagination { token, limits }
                );
                assert_eq!(
                    Pagination::from_args(None, limits),
                    Pagination {
                        token: None,
                        limits: ChangePageLimits {
                            limit: Some(
                                limit.unwrap_or(omnigraph::changes::COMMIT_CHANGES_MAX_CHANGES)
                            ),
                            max_spool_bytes
                        },
                    }
                );
            }
        }
    }
}
