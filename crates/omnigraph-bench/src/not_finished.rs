//! A scenario whose measured step runs past its budget is recorded as not
//! finished and the suite goes on to the next scenario. A defect of the step
//! (a wrong row count, a crashed worker, a protocol error) stays a failure
//! that ends the run.

use std::time::Duration;

use serde::Serialize;

use crate::gqt_runner::BUDGET_EXCEEDED;
use crate::gqt_supervisor::UNDECLARED_MEASUREMENT_WATCHDOG;
use crate::runner::RunnerError;
use crate::suite::ResolvedRun;

/// The ceiling the measured step ran past.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum NotFinishedBudget {
    /// The workload's `timeout_ms`, the plan's `deadline_seconds`.
    DeclaredDeadline,
    /// The harness watchdog of a scenario that declares no deadline.
    Watchdog,
}

/// One scenario left where its budget stopped it: the budget, the
/// repetitions completed before it, and the runner's own account of the stop.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NotFinishedRun {
    pub case_id: String,
    pub budget: NotFinishedBudget,
    /// The ceiling the supervisor enforced, in whole seconds rounded up: the
    /// declared deadline (or the watchdog), counted past a measured block's
    /// declared warmup and duration.
    pub budget_seconds: u64,
    pub requested_repetitions: u32,
    pub completed_repetitions: u32,
    /// The settled time of every repetition verified before the stop, in
    /// repetition order; empty when the stop came before the first.
    pub completed_elapsed_us: Vec<u64>,
    pub code: String,
    pub message: String,
}

impl NotFinishedRun {
    /// `Some` when `error` says the measured step ran past its budget: the
    /// supervisor's `operation_deadline_exceeded`, the worker's own
    /// `gqt_budget_exceeded` (its whole-file stop landing in the step, a backstop),
    /// `worker_measurement_watchdog_exceeded` for a plan with no budget.
    /// Every other failure is `None` and stays a failure of the run.
    pub fn classify(run: &ResolvedRun, error: &RunnerError) -> Option<Self> {
        let plan = run.case.gqt().ok();
        let ceiling = |budget: Duration| plan.map_or(budget, |plan| plan.past_declared_run(budget));
        let (budget, enforced) = match error.code.as_str() {
            "operation_deadline_exceeded" | BUDGET_EXCEEDED => {
                let declared = plan
                    .and_then(|plan| plan.definition.protocol.deadline_seconds)
                    .map(Duration::from_secs)
                    .or_else(|| {
                        error
                            .context
                            .child_process
                            .as_ref()
                            .and_then(|child| child.declared_deadline_us)
                            .map(Duration::from_micros)
                    })?;
                (NotFinishedBudget::DeclaredDeadline, ceiling(declared))
            }
            "worker_measurement_watchdog_exceeded" => (
                NotFinishedBudget::Watchdog,
                ceiling(UNDECLARED_MEASUREMENT_WATCHDOG),
            ),
            _ => return None,
        };
        let verified = error.context.gqt_partial_run.as_deref();
        let completed_elapsed_us: Vec<u64> = verified
            .map(|partial| {
                partial
                    .samples
                    .iter()
                    .map(|sample| sample.elapsed_us)
                    .collect()
            })
            .unwrap_or_default();
        let completed_repetitions = match verified {
            Some(partial) => {
                u32::try_from(partial.samples.len()).expect("runner repetition bounds fit u32")
            }
            None => error
                .context
                .repetition
                .map_or(0, |numbered_from_one| numbered_from_one.saturating_sub(1)),
        };
        Some(Self {
            case_id: run.case.id().to_owned(),
            budget,
            budget_seconds: whole_seconds_up(enforced),
            requested_repetitions: run.repetitions,
            completed_repetitions,
            completed_elapsed_us,
            code: error.code.clone(),
            message: error.message.clone(),
        })
    }

    /// The row a summary prints: `<case> not finished within <N> s (<k> of
    /// <n> repetitions completed; <code>: <message>)`.
    pub fn summary_line(&self) -> String {
        let budget = match self.budget {
            NotFinishedBudget::DeclaredDeadline => "",
            NotFinishedBudget::Watchdog => ", the watchdog of a scenario with no deadline",
        };
        format!(
            "{} not finished within {} s{budget} ({} of {} repetitions completed; {}: {})",
            self.case_id,
            self.budget_seconds,
            self.completed_repetitions,
            self.requested_repetitions,
            self.code,
            self.message
        )
    }
}

fn whole_seconds_up(duration: Duration) -> u64 {
    duration.as_secs() + u64::from(duration.subsec_nanos() > 0)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::catalog::Catalog;

    fn tiny_read(repetitions: u32) -> ResolvedRun {
        let catalog = Catalog::load(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../benchmarks/benchmarks.yaml"),
        )
        .unwrap();
        let mut suite = catalog
            .resolve(Some("tiny-read"), Some(repetitions))
            .unwrap();
        suite.runs.remove(0)
    }

    fn declared_deadline(run: &ResolvedRun) -> u64 {
        run.case
            .gqt()
            .unwrap()
            .definition
            .protocol
            .deadline_seconds
            .expect("tiny-read runs under the catalog's default deadline")
    }

    #[test]
    fn a_run_past_its_declared_deadline_is_not_finished_with_the_repetitions_before_it() {
        let run = tiny_read(5);
        let deadline = declared_deadline(&run);
        let message = format!(
            "repetition 3 did not settle before the supervisor ceiling within the declared {deadline} second deadline; the worker process group was killed and reaped"
        );
        let error =
            RunnerError::new("operation_deadline_exceeded", message.clone()).with_repetition(3);

        let row = NotFinishedRun::classify(&run, &error).expect("a deadline is a budget");

        assert_eq!(row.case_id, "tiny-read");
        assert_eq!(row.budget, NotFinishedBudget::DeclaredDeadline);
        assert_eq!(row.budget_seconds, deadline);
        assert_eq!(row.requested_repetitions, 5);
        assert_eq!(row.completed_repetitions, 2);
        assert!(row.completed_elapsed_us.is_empty());
        assert_eq!(row.code, "operation_deadline_exceeded");
        assert_eq!(
            row.summary_line(),
            format!(
                "tiny-read not finished within {deadline} s (2 of 5 repetitions completed; operation_deadline_exceeded: {message})"
            )
        );
        let encoded = serde_json::to_value(&row).unwrap();
        assert_eq!(
            encoded
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            [
                "case_id",
                "budget",
                "budget_seconds",
                "requested_repetitions",
                "completed_repetitions",
                "completed_elapsed_us",
                "code",
                "message",
            ]
        );
        assert_eq!(encoded["budget"], "declared-deadline");
        assert_eq!(encoded["completed_elapsed_us"], serde_json::json!([]));
    }

    #[test]
    fn a_stop_on_the_first_repetition_completed_none() {
        let run = tiny_read(5);
        let deadline = declared_deadline(&run);
        let killed = RunnerError::new(
            "operation_deadline_exceeded",
            format!(
                "repetition 1 did not settle before the supervisor ceiling within the declared {deadline} second deadline; the worker process group was killed and reaped"
            ),
        )
        .with_repetition(1);
        assert!(killed.context.gqt_partial_run.is_none());
        let row = NotFinishedRun::classify(&run, &killed).expect("a deadline is a budget");
        assert_eq!(row.completed_repetitions, 0, "{}", row.summary_line());
        assert!(
            row.summary_line()
                .contains("(0 of 5 repetitions completed;"),
            "{}",
            row.summary_line()
        );

        let watchdog = RunnerError::new(
            "worker_measurement_watchdog_exceeded",
            "repetition 1 did not settle before the supervisor ceiling within the independent 3600 second safety watchdog for an operation with no declared deadline; the worker process group was killed and reaped",
        )
        .with_repetition(1);
        let row = NotFinishedRun::classify(&run, &watchdog).expect("the watchdog is a budget");
        assert_eq!(row.completed_repetitions, 0, "{}", row.summary_line());

        let workers_own = RunnerError::new(BUDGET_EXCEEDED, crate::gqt_runner::WHOLE_FILE_TIMEOUT)
            .with_repetition(1);
        let row = NotFinishedRun::classify(&run, &workers_own)
            .expect("the worker's whole-file stop is the same budget");
        assert_eq!(row.budget, NotFinishedBudget::DeclaredDeadline);
        assert_eq!(row.budget_seconds, deadline);
        assert_eq!(row.completed_repetitions, 0);
    }

    #[test]
    fn the_watchdog_is_the_budget_of_a_scenario_without_a_deadline() {
        let run = tiny_read(5);
        let error = RunnerError::new(
            "worker_measurement_watchdog_exceeded",
            "repetition 1 did not settle before the supervisor ceiling within the independent 3600 second safety watchdog for an operation with no declared deadline; the worker process group was killed and reaped",
        );

        let row = NotFinishedRun::classify(&run, &error).expect("the watchdog is a budget");

        assert_eq!(row.budget, NotFinishedBudget::Watchdog);
        assert_eq!(row.budget_seconds, 3_600);
        assert_eq!(row.completed_repetitions, 0);
        assert!(
            row.summary_line().starts_with(
                "tiny-read not finished within 3600 s, the watchdog of a scenario with no deadline (0 of 5 repetitions completed; worker_measurement_watchdog_exceeded: "
            ),
            "{}",
            row.summary_line()
        );
        assert_eq!(serde_json::to_value(&row).unwrap()["budget"], "watchdog");
    }

    #[test]
    fn every_other_failure_stays_a_failure_of_the_run() {
        let run = tiny_read(1);
        for code in [
            "worker_protocol_error",
            "worker_prepare_timeout",
            "worker_verification_timeout",
            "worker_exit_timeout",
            "gqt_record_budget_exceeded",
            "worker_build_attestation_invalid",
            "release_build_required",
            "gqt_expectation_failed",
            "merge_deadline_exceeded",
            "real_graph_operation_deadline_exceeded",
            "fixture_build_watchdog_exceeded",
            "suite_run_budget_exceeded",
            "Operation_deadline_exceeded",
            "operation_deadline_exceeded ",
        ] {
            let error = RunnerError::new(code, "not a measured-step budget").with_repetition(1);
            assert!(
                NotFinishedRun::classify(&run, &error).is_none(),
                "{code} ended the run before and still does"
            );
        }
        let whole_file_before_begin =
            RunnerError::new("gqt_prepare_failed", crate::gqt_runner::WHOLE_FILE_TIMEOUT)
                .with_repetition(1);
        assert!(
            NotFinishedRun::classify(&run, &whole_file_before_begin).is_none(),
            "the row is keyed on the code, never on the worker's message"
        );
    }

    #[test]
    fn a_fraction_of_a_second_rounds_the_budget_up() {
        assert_eq!(whole_seconds_up(Duration::from_secs(300)), 300);
        assert_eq!(whole_seconds_up(Duration::from_millis(1_500)), 2);
        assert_eq!(whole_seconds_up(Duration::from_micros(1)), 1);
        assert_eq!(whole_seconds_up(Duration::ZERO), 0);
    }
}
