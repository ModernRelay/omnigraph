//! Typed, versioned definitions for the Omnigraph benchmark harness.
//!
//! Each case pairs a GQT dataset with a workload. The runner executes each
//! resolved plan and records canonical JSON. Omnigraph provides a disposable
//! query projection over the archive.
//!
//! Three levels, each inside the one before. The harness is this crate: it
//! plans the points, prepares and resets the fixture, runs each repetition in
//! a fresh process, verifies, and writes the record. The host (`BenchHost` in
//! [`gqt_runner`]) runs one frozen GQT program inside that process and times
//! the selected step. The driver ([`driver`]) issues the statements of a
//! measured block, and runs only when the selected step is one.
#![recursion_limit = "512"]

pub mod archive;
pub mod case;
pub mod catalog;
pub mod check;
pub mod counting;
pub mod dataset_cache;
pub mod dataset_identity;
#[doc(hidden)]
pub mod dataset_worker;
pub mod discovery;
pub mod driver;
pub mod environment;
mod executable;
pub mod export;
pub mod fixture_reference;
pub mod gqt_case;
#[doc(hidden)]
pub mod gqt_evidence;
#[cfg(unix)]
mod gqt_owned_server;
#[doc(hidden)]
pub mod gqt_protocol;
pub mod gqt_record;
pub mod gqt_runner;
pub mod gqt_served;
#[cfg(unix)]
mod gqt_server_process;
mod gqt_supervisor;
#[doc(hidden)]
pub mod gqt_worker;
pub mod machine;
pub mod model;
pub mod not_finished;
mod preparation;
pub mod projection;
pub mod real_graph;
pub mod record;
pub mod registered_fixture;
pub mod reset;
pub mod runner;
#[doc(hidden)]
pub mod source_provenance;
pub mod store;
pub mod suite;

pub use case::{load_case, parse_case, validate_case};
pub use fixture_reference::{
    FixtureReferenceV1, NormalizedFixtureReferenceV1, load_fixture_reference,
    normalize_fixture_reference, parse_fixture_reference,
};
pub use gqt_case::{GqtCaseV1, GqtPointIdentityV1, PlannedGqt};
pub use model::{Diagnostic, DiagnosticSeverity, ValidationOutcome};
pub use not_finished::{NotFinishedBudget, NotFinishedRun};
pub use runner::{BuildEvidence, RUNNER_OUTPUT_VERSION, RunnerError};
pub use suite::{
    ResolvedRun, ResolvedSuite, SuiteRunV1, SuiteV1, load_suite, parse_suite, validate_suite,
};

/// The only case-file version this crate understands.
pub const CASE_FORMAT_VERSION: u32 = 1;

/// The only suite-file version this crate understands.
pub const SUITE_FORMAT_VERSION: u32 = 1;

/// Version of the canonical typed experiment identity hashed into `point_id`.
pub const POINT_IDENTITY_VERSION: u32 = 1;

/// Version of the CLI's resolved, execution-free suite-plan projection.
pub const PLAN_FORMAT_VERSION: u32 = 2;

pub use gqt_runner::{RunExecution, RunOptions, SuiteExecution, execute_run, execute_suite};

#[cfg(test)]
mod gqt_tests;

#[cfg(test)]
mod catalog_tests;
