//! The Lance scan plans a query builds while it is planned, held for that
//! query's execution to take instead of building them again.
//!
//! Planning inspects a scan's Lance plan to see which index it uses; the
//! execution of the same scan needs the same plan. A plan is reused only under
//! its [`ScanPlanKey`]: the table version it opens and every setting that
//! shaped it. A different pin, filter, projection or batch size is a different
//! key, so a plan built for one scan is never handed to another. The memo
//! belongs to one query and hands each plan out once; it is no cache.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;

/// A pipelined scan uses the same settings to key and build the plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct ScanBatch {
    pub(super) rows: usize,
    pub(super) bytes: usize,
    pub(super) materialize_early: bool,
}

/// Everything that shapes the Lance plan of an unranked table read.
///
/// `NodeRead::plan_key` is the only constructor and sits beside
/// `NodeRead::configure`: a setting `configure` applies belongs in this key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ScanPlanKey {
    /// The table the plan opens, at the exact version the query pinned.
    pub(super) dataset_uri: String,
    pub(super) dataset_version: u64,
    pub(super) filter: Option<Expr>,
    /// The pushed conjuncts rechecked on an identity probe's rows, which the
    /// plan applies above Lance's read and whose columns it reads.
    pub(super) recheck: Option<Expr>,
    pub(super) projection: Option<Vec<String>>,
    pub(super) scalar_index: Option<bool>,
    pub(super) batch: ScanBatch,
    /// A limit Lance applies itself.
    pub(super) limit: Option<i64>,
}

#[derive(Clone, Default)]
pub(crate) struct PlannedScans(Arc<Mutex<HashMap<ScanPlanKey, Arc<dyn ExecutionPlan>>>>);

impl PlannedScans {
    pub(super) fn keep(&self, key: ScanPlanKey, plan: Arc<dyn ExecutionPlan>) {
        self.map().insert(key, plan);
    }

    /// The plan built under `key`, which no later call gets again.
    pub(super) fn take(&self, key: &ScanPlanKey) -> Option<Arc<dyn ExecutionPlan>> {
        self.map().remove(key)
    }

    fn map(&self) -> std::sync::MutexGuard<'_, HashMap<ScanPlanKey, Arc<dyn ExecutionPlan>>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Schema;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::{col, lit};

    fn key() -> ScanPlanKey {
        ScanPlanKey {
            dataset_uri: "memory://person".to_string(),
            dataset_version: 7,
            filter: Some(col("age").eq(lit(30))),
            recheck: None,
            projection: Some(vec!["age".to_string()]),
            scalar_index: Some(true),
            batch: ScanBatch {
                rows: 8192,
                bytes: 1 << 20,
                materialize_early: false,
            },
            limit: None,
        }
    }

    fn plan() -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(Schema::empty())))
    }

    #[test]
    fn a_plan_is_handed_out_once() {
        let planned = PlannedScans::default();
        planned.keep(key(), plan());
        assert!(planned.take(&key()).is_some());
        assert!(planned.take(&key()).is_none(), "a taken plan is gone");
    }

    /// Each member of the key separates plans: a plan built for another pin,
    /// filter, projection, index choice, materialization, batch or limit is never handed over.
    #[test]
    fn every_member_of_the_key_separates_plans() {
        let variants: [fn(&mut ScanPlanKey); 10] = [
            |k| k.dataset_uri = "memory://other".to_string(),
            |k| k.dataset_version += 1,
            |k| k.filter = Some(col("age").eq(lit(31))),
            |k| k.filter = None,
            |k| k.projection = None,
            |k| k.scalar_index = Some(false),
            |k| k.batch.materialize_early = true,
            |k| k.batch.rows = 4096,
            |k| k.batch.bytes /= 2,
            |k| k.limit = Some(10),
        ];
        for vary in variants {
            let planned = PlannedScans::default();
            planned.keep(key(), plan());
            let mut other = key();
            vary(&mut other);
            assert_ne!(other, key());
            assert!(
                planned.take(&other).is_none(),
                "a differing key took the plan: {other:?}"
            );
            assert!(planned.take(&key()).is_some());
        }
    }
}
