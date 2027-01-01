//! The one owner of a write that prepares again.
//!
//! A mutation, a load and a Blob write prepare outside the writer gates and
//! revalidate under them. A publication that moved the branch in between
//! sends the attempt back with `ReadSetChanged` before any effect, unless
//! every publication since the capture changed no row (optimize, an index
//! build): revalidation then carries the attempt onto the current head
//! ([`Omnigraph::revalidate_write_txn_carrying`], reached by every one of
//! these writers through `StagedMutation::commit_all`), and the attempt goes
//! on. Lance's conflict rules still refuse to carry an update of a row in a
//! fragment a rewrite replaced; that attempt is sent back too.
//!
//! A write that was sent back prepares again from its request, whatever its
//! kind: it reruns its query, or rereads its input, on the current head, so
//! it is the write a caller resubmitting the same request would make, and an
//! update or delete reads the rows as they are when it publishes. A caller
//! whose write must apply to the head it read names that head
//! (`expected_head`), and a moved head is then its terminal precondition
//! failure. Which rows a write that selects existing rows (an update, a
//! delete, an overwrite load, a Blob put) touches depends on the branch
//! incarnation and the accepted schema it was compiled against, so such an
//! attempt that sees either differ from the first attempt's returns
//! `ReadSetChanged` instead ([`WriteAttempt::admit`]). Inserts, replacements
//! and appends can cross that change. When the request created its target,
//! every attempt must match the branch it registered, even the first.
//!
//! The next attempt prepares with the branch's writer gates held, from its
//! capture through its publication ([`WriteAttempt`]). Every publisher on the
//! branch in this process, optimize included, takes the same branch gate, so
//! nothing can move the branch under that attempt: a write finishes in at
//! most two attempts, whatever sent it back and however often other writers
//! or maintenance run. The cost, one preparation under the gates, is paid only
//! after a send-back. A publication by another process is outside that bound
//! (one mutation-capable writer process is the supported topology); the
//! publisher's CAS refuses it, and the write prepares again within
//! [`MAX_PRE_EFFECT_REPREPARES`]. Taking all of this from
//! [`PreEffectReprepares`] keeps the next writer of this kind from forgetting
//! any of it.
//!
//! Preparation must take no writer gate of its own: the gates are not
//! reentrant, so a gated attempt that took one would wait on its own gate
//! forever. Each attempt therefore runs inside a preparation scope
//! ([`crate::db::write_queue::preparing`]), where every writer-gate
//! acquisition refuses with an internal error; [`WriteAttempt::admit`]
//! refuses an attempt outside one, and [`WriteAttempt::admitted_gates`], the
//! commit point, ends it.

use super::omnigraph::{Omnigraph, WriteTxn};
use super::write_queue::{self, BranchWriteGates};
use crate::error::{OmniError, Result};
use lance::dataset::refs::BranchIdentifier;

/// How many times a write prepares again before its `ReadSetChanged` is the
/// caller's.
const MAX_PRE_EFFECT_REPREPARES: usize = 32;

/// The branch and accepted schema a write that selects rows must keep
/// across attempts.
#[derive(PartialEq, Eq)]
struct AttemptIdentity {
    branch_identifier: BranchIdentifier,
    schema_ir_hash: String,
    schema_identity_domain: String,
    schema_identity_version: u32,
}

impl AttemptIdentity {
    fn of(txn: &WriteTxn) -> Self {
        Self {
            branch_identifier: txn.authority.branch_identifier.clone(),
            schema_ir_hash: txn.authority.schema_ir_hash.clone(),
            schema_identity_domain: txn.authority.schema_identity_domain.clone(),
            schema_identity_version: txn.authority.schema_identity_version,
        }
    }

    fn branch_changed_since(
        &self,
        expected: &BranchIdentifier,
        branch: Option<&str>,
    ) -> Option<OmniError> {
        (&self.branch_identifier != expected).then(|| {
            OmniError::manifest_read_set_changed(
                format!("branch_identifier:{}", branch.unwrap_or("main")),
                serde_json::to_string(expected).ok(),
                serde_json::to_string(&self.branch_identifier).ok(),
            )
        })
    }

    fn changed_since(&self, first: &Self, branch: Option<&str>) -> Option<OmniError> {
        if let Some(changed) = self.branch_changed_since(&first.branch_identifier, branch) {
            return Some(changed);
        }
        if self.schema_ir_hash != first.schema_ir_hash {
            return Some(OmniError::manifest_read_set_changed(
                "schema_ir_hash",
                Some(first.schema_ir_hash.clone()),
                Some(self.schema_ir_hash.clone()),
            ));
        }
        if self.schema_identity_domain != first.schema_identity_domain {
            return Some(OmniError::manifest_read_set_changed(
                "schema_identity_domain",
                Some(first.schema_identity_domain.clone()),
                Some(self.schema_identity_domain.clone()),
            ));
        }
        if self.schema_identity_version != first.schema_identity_version {
            return Some(OmniError::manifest_read_set_changed(
                "schema_identity_version",
                Some(first.schema_identity_version.to_string()),
                Some(self.schema_identity_version.to_string()),
            ));
        }
        None
    }
}

/// The registration and first capture survive a retry. Each new attempt
/// must admit its own capture before it can commit.
#[derive(Default)]
pub(crate) struct WriteAttempt {
    gates: Option<BranchWriteGates>,
    created_branch: Option<BranchIdentifier>,
    first: Option<AttemptIdentity>,
    admitted: bool,
    identity_changed: bool,
}

impl WriteAttempt {
    /// The schema permit and branch gate this attempt prepared under, for
    /// its commit point to complete with the table gates; `None` on a first
    /// attempt, which takes them at its revalidation. An attempt that never
    /// passed [`WriteAttempt::admit`] cannot commit: a writer that forgot to
    /// admit its capture would otherwise rerun across a recreated branch or a
    /// schema change unchecked. This is the attempt's commit point: its
    /// preparation ends here, and the writer gates may be taken from here on.
    pub(crate) fn admitted_gates(&mut self) -> Result<Option<BranchWriteGates>> {
        if !self.admitted {
            return Err(OmniError::manifest_internal(
                "a write attempt reached its commit without admitting its capture",
            ));
        }
        write_queue::end_preparation();
        Ok(self.gates.take())
    }

    /// Admit the authority this attempt captured. A write that created its
    /// branch must still see that registration on every attempt. The first
    /// attempt records its branch and schema. A later attempt of a write
    /// that `selects_rows` and sees either differ returns `ReadSetChanged`
    /// for the member that did: the rows its request selects are no longer
    /// the rows it was compiled to select.
    ///
    /// An attempt must prepare inside a preparation scope
    /// ([`write_queue::preparing`]), where a writer-gate acquisition refuses
    /// instead of waiting on the gates a gated attempt holds; one admitted
    /// outside it is refused, so a writer cannot skip the check.
    pub(crate) fn admit(&mut self, txn: &WriteTxn, selects_rows: bool) -> Result<()> {
        if !write_queue::is_preparing() {
            return Err(OmniError::manifest_internal(
                "a write attempt admitted its capture outside a preparation scope",
            ));
        }
        let identity = AttemptIdentity::of(txn);
        let branch = txn.branch.as_deref();
        let changed = match &self.first {
            Some(first) if selects_rows => identity.changed_since(first, branch),
            _ => self
                .created_branch
                .as_ref()
                .and_then(|created| identity.branch_changed_since(created, branch)),
        };
        if let Some(changed) = changed {
            self.identity_changed = true;
            return Err(if self.first.is_none() {
                changed.before_effect()
            } else {
                // An earlier attempt may have staged detached effects.
                changed.without_pre_effect_evidence()
            });
        }
        self.first.get_or_insert(identity);
        self.admitted = true;
        Ok(())
    }
}

/// One write that may prepare again: its attempt count and the state of its
/// current attempt.
pub(crate) struct PreEffectReprepares<'a> {
    db: &'a Omnigraph,
    branch: Option<&'a str>,
    what: &'static str,
    attempt: usize,
    current: WriteAttempt,
}

impl<'a> PreEffectReprepares<'a> {
    /// A write of `what` on `branch` starts. Main is one gate whether the
    /// caller names it or not.
    pub(crate) fn begin(
        db: &'a Omnigraph,
        branch: Option<&'a str>,
        created_branch: Option<BranchIdentifier>,
        what: &'static str,
    ) -> Self {
        Self {
            db,
            branch: branch.filter(|name| *name != "main"),
            what,
            attempt: 0,
            current: WriteAttempt {
                created_branch,
                ..WriteAttempt::default()
            },
        }
    }

    /// Whether the attempt about to run is the write's first.
    pub(crate) fn is_first(&self) -> bool {
        self.attempt == 0
    }

    /// The attempt about to run, for its writer to admit its capture with and
    /// to pass to `commit_all`.
    pub(crate) fn attempt(&mut self) -> &mut WriteAttempt {
        &mut self.current
    }

    /// Whether `error` from an attempt sends the write back to prepare
    /// again. A `ReadSetChanged` from [`WriteAttempt::admit`] is terminal.
    /// Preparing again cannot restore the branch or schema the request needs.
    pub(crate) fn may_prepare_again(&self, error: &OmniError) -> bool {
        error.is_read_set_changed()
            && self.attempt < MAX_PRE_EFFECT_REPREPARES
            && !self.current.identity_changed
    }

    /// Go round again: take the branch's writer gates for the next attempt,
    /// then refresh the coordinator it prepares from under them.
    pub(crate) async fn prepare_again(&mut self) -> Result<()> {
        self.attempt += 1;
        tracing::debug!(
            attempt = self.attempt,
            branch = self.branch.unwrap_or("main"),
            write = self.what,
            "prepared write authority changed before effects; preparing again under the writer gates"
        );
        crate::instrumentation::record_mutation_reprepare();
        // The last attempt's gates, if it never reached `commit_all`, go
        // first: the gates are not reentrant.
        self.current.gates = None;
        self.current.admitted = false;
        let gates = self
            .db
            .write_queue()
            .acquire_branch_write_gates(self.branch)
            .await?;
        self.current.gates = Some(gates);
        self.db.refresh_coordinator_only().await
    }
}
