use omnigraph_cluster::test_support::applied_graph_path;
use std::io::{self, Write};

use color_eyre::eyre::eyre;
use reqwest::Method;
use serde_json::{Value, json};

use super::{Completion, UndeliveredFailure, finish, run_from};
use crate::{client::GraphClient, command_outcome, invocation::MachineErrors};

#[tokio::test]
async fn login_uses_the_default_profile_without_starting_onboarding_issue_1115() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("config.yaml");
    let source = "version: 1\nprofiles:\n  work:\n    api: https://control.example.com\n    organization_id: org_work\n    auth: {provider: token, source: {env: UNUSED_TOKEN}}\ndefaults: {profile: work}\n";
    std::fs::write(&path, source).unwrap();
    for (explicit, json) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut args = vec!["omnigraph", "login"];
        if explicit {
            args.extend(["--profile", "work"]);
        }
        if json {
            args.push("--json");
        }
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let result = super::execute(
            crate::invocation::parse_from(args).unwrap(),
            crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None),
            &mut io::empty(),
            false,
            &mut stdout,
            false,
            &mut stderr,
        )
        .await
        .unwrap();
        assert_ne!(result.code(), 0);
        let report = String::from_utf8(stderr).unwrap();
        if json {
            let error: Value = serde_json::from_slice(&stdout).unwrap();
            assert_eq!(error["type"], "authentication_mode_conflict", "{error}");
            assert!(
                report.contains("profile work") && report.contains("org_work"),
                "{report}"
            );
        } else {
            let source = if explicit { "explicit" } else { "default" };
            assert!(stdout.is_empty());
            assert!(report.starts_with(&format!("profile work ({source}) on https://control.example.com · organization org_work\n")), "{report}");
            assert!(report.contains("authentication_mode_conflict"));
            assert!(!report.contains("config="));
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), source);
    }
}

#[tokio::test]
async fn managed_target_add_uses_the_resolved_default_profile_issue_1115() {
    let home = tempfile::tempdir().unwrap();
    let source = "version: 1\nprofiles:\n  work:\n    api: https://control.example.com\n    organization_id: org_work\n    auth: {provider: omnigraph}\ndefaults: {profile: work}\n";
    std::fs::write(home.path().join("config.yaml"), source).unwrap();
    for explicit in [false, true] {
        let mut args = vec![
            "omnigraph",
            "target",
            "add",
            "production",
            "--cluster",
            "invalid/id",
        ];
        if explicit {
            args.extend(["--profile", "work"]);
        }
        let error = super::execute(
            crate::invocation::parse_from(args).unwrap(),
            crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None),
            &mut io::empty(),
            false,
            &mut Vec::new(),
            false,
            &mut Vec::new(),
        )
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains("identifier_invalid"),
            "profile selection must reach the cluster-ID check before credentials or HTTP: {error}"
        );
        assert_eq!(
            std::fs::read_to_string(home.path().join("config.yaml")).unwrap(),
            source
        );
    }
}

#[tokio::test]
async fn login_never_creates_or_overwrites_a_profile_implicitly() {
    let home = tempfile::tempdir().unwrap();
    let source = "version: 1\nprofiles:\n  work:\n    api: https://control.example.com\n    organization_id: org_work\n    auth: {provider: omnigraph}\n";
    std::fs::write(home.path().join("config.yaml"), source).unwrap();
    for (args, message) in [
        (vec!["omnigraph", "login"], "--create-profile"),
        (
            vec!["omnigraph", "login", "--profile", "typo"],
            "unknown profile",
        ),
        (
            vec!["omnigraph", "login", "--create-profile", "work"],
            "already exists",
        ),
    ] {
        for terminal in [false, true] {
            let mut stderr = Vec::new();
            let result = super::execute(
                crate::invocation::parse_from(args.clone()).unwrap(),
                crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None),
                &mut io::empty(),
                terminal,
                &mut Vec::new(),
                false,
                &mut stderr,
            )
            .await;
            let diagnostic = match result {
                Ok(completion) => {
                    assert_ne!(completion.code(), 0);
                    String::from_utf8(stderr).unwrap()
                }
                Err(error) => error.to_string(),
            };
            assert!(diagnostic.contains(message), "{args:?}: {diagnostic}");
            assert_eq!(
                std::fs::read_to_string(home.path().join("config.yaml")).unwrap(),
                source
            );
            assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 1);
        }
    }
}

#[test]
fn onboarding_only_reads_an_answer_for_human_terminal_output() {
    for terminal in [false, true] {
        for json in [false, true] {
            let mut input = io::empty();
            assert_eq!(
                matches!(
                    super::onboarding_choice(&mut input, terminal, json),
                    crate::managed::OrganizationChoice::Ask(_)
                ),
                terminal && !json
            );
        }
    }
}

#[tokio::test]
async fn profile_creation_emits_a_managed_refusal_through_the_cli() {
    let home = tempfile::tempdir().unwrap();
    for json in [false, true] {
        let mut arguments = vec![
            "omnigraph",
            "login",
            "--create-profile",
            "work",
            "--organization",
            "bad id",
        ];
        if json {
            arguments.push("--json");
        }
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let completion = super::execute(
            crate::invocation::parse_from(arguments).unwrap(),
            crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None),
            &mut io::empty(),
            true,
            &mut stdout,
            false,
            &mut stderr,
        )
        .await
        .unwrap();
        assert_eq!(completion.code(), 2);
        if json {
            let refusal: Value = serde_json::from_slice(&stdout).unwrap();
            assert_eq!(refusal["type"], "organization_invalid");
            assert!(refusal["detail"].is_string());
        } else {
            assert!(stdout.is_empty());
            assert!(
                String::from_utf8(stderr)
                    .unwrap()
                    .contains("organization_invalid:")
            );
        }
        assert!(!home.path().join("config.yaml").exists());
    }
}

#[test]
fn profile_creation_has_one_explicit_non_overlapping_spelling() {
    for args in [
        vec!["login", "--create-profile", "work"],
        vec![
            "login",
            "--create-profile",
            "work",
            "--api",
            "https://control.example.com",
            "--organization",
            "org_work",
        ],
    ] {
        assert!(crate::invocation::parse_from(std::iter::once("omnigraph").chain(args)).is_ok());
    }
    for args in [
        vec!["login", "--register", "work"],
        vec!["login", "--api", "https://control.example.com"],
        vec!["login", "--organization", "org_work"],
        vec!["login", "--create-profile", "work", "--profile", "work"],
        vec![
            "login",
            "--create-profile",
            "work",
            "--target",
            "production",
        ],
        vec![
            "login",
            "--create-profile",
            "work",
            "--replace-principal",
            "person",
        ],
        vec!["target", "register", "production"],
    ] {
        assert!(crate::invocation::parse_from(std::iter::once("omnigraph").chain(args)).is_err());
    }
}

#[tokio::test]
async fn argument_refusal_help_and_success_return_without_terminating_the_caller() {
    for (args, expected) in [
        (vec!["omnigraph", "--unknown-option"], 64),
        (vec!["omnigraph", "query", "--help"], 0),
        (vec!["omnigraph", "version", "--json"], 0),
        (vec!["omnigraph", "version", "--json"], 0),
    ] {
        let completion = run_from(args).await.unwrap();
        assert_eq!(completion.code(), expected);
    }
    for verb in ["query", "mutate"] {
        let parsed =
            crate::invocation::parse_from(["omnigraph", verb, "stored", "--json"]).unwrap();
        let mut out = Vec::new();
        let completion = super::execute(
            parsed,
            crate::operator::InvocationConfig::at(None, None),
            &mut io::empty(),
            false,
            &mut out,
            false,
            &mut Vec::new(),
        )
        .await
        .unwrap();
        let error: Value = serde_json::from_slice(&out).unwrap();
        // A classified command's target refusal exits as its disposition says.
        assert_eq!(completion.code(), 1, "{verb}: {error}");
        assert_eq!(error["code"], "target_required");
        assert_eq!(
            error["disposition"],
            json!({"effects": "none", "action": "fix"}),
            "{verb}: {error}"
        );
    }
}

#[tokio::test]
async fn handled_lint_failure_allows_a_following_successful_invocation() {
    let temp = tempfile::tempdir().unwrap();
    let schema = temp.path().join("schema.pg");
    std::fs::write(&schema, "node Person {\n    slug: String @key\n}\n").unwrap();
    for (source, expected) in [
        (
            "query broken($slug: String) { update Person set { missing: \"nope\" } where slug = $slug }",
            1,
        ),
        (
            "query people() { match { $p: Person } return { $p.slug } }",
            0,
        ),
    ] {
        let query = temp.path().join("query.gq");
        std::fs::write(&query, source).unwrap();
        let args = [
            "omnigraph".into(),
            "lint".into(),
            "--query".into(),
            query.into_os_string(),
            "--schema".into(),
            schema.clone().into_os_string(),
            "--json".into(),
        ];
        for fault in [
            Some(OutputFault::AfterPrefix),
            Some(OutputFault::Flush),
            None,
        ] {
            let parsed = crate::invocation::parse_from(args.clone()).unwrap();
            let mut delivered = Vec::new();
            let mut failing = FailingOutput {
                fault: fault.unwrap_or(OutputFault::Flush),
                bytes: Vec::new(),
            };
            let stdout: &mut dyn Write = if fault.is_some() {
                &mut failing
            } else {
                &mut delivered
            };
            let mut stderr = Vec::new();
            let result = super::execute(
                parsed,
                crate::operator::InvocationConfig::at(None, None),
                &mut io::empty(),
                false,
                stdout,
                false,
                &mut stderr,
            )
            .await;
            if fault.is_some() {
                assert_eq!(
                    result
                        .unwrap_err()
                        .downcast_ref::<io::Error>()
                        .unwrap()
                        .kind(),
                    io::ErrorKind::BrokenPipe
                );
            } else {
                assert_eq!(result.unwrap().code(), expected, "{source}");
                let report: Value = serde_json::from_slice(&delivered).unwrap();
                assert_eq!(report["status"], if expected == 0 { "ok" } else { "error" });
            }
            assert!(stderr.is_empty());
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum OutputFault {
    AfterPrefix,
    Flush,
}

struct FailingOutput {
    fault: OutputFault,
    bytes: Vec<u8>,
}

impl Write for FailingOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let count = match self.fault {
            OutputFault::AfterPrefix => {
                let remaining = 5 - self.bytes.len();
                if remaining == 0 {
                    return Err(io::Error::new(io::ErrorKind::BrokenPipe, "output closed"));
                }
                remaining.min(bytes.len())
            }
            OutputFault::Flush => bytes.len(),
        };
        self.bytes.extend_from_slice(&bytes[..count]);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.fault {
            OutputFault::AfterPrefix => Ok(()),
            OutputFault::Flush => Err(io::Error::new(io::ErrorKind::BrokenPipe, "output closed")),
        }
    }
}

#[tokio::test]
async fn output_failures_retain_dispatch_evidence_without_leaking_to_the_next_invocation() {
    for fault in [OutputFault::AfterPrefix, OutputFault::Flush] {
        let mut stdout = FailingOutput {
            fault,
            bytes: Vec::new(),
        };
        let (result, evidence) =
            command_outcome::observe(command_outcome::CommandKind::Write, async {
                command_outcome::dispatched(&Method::POST);
                stdout.write_all(b"committed\n")?;
                Ok::<_, color_eyre::Report>(Completion::success())
            })
            .await;
        match fault {
            OutputFault::AfterPrefix => {
                assert!(result.is_err());
                assert_eq!(stdout.bytes, b"commi");
            }
            OutputFault::Flush => {
                assert!(result.is_ok(), "flush belongs to completion");
                assert_eq!(stdout.bytes, b"committed\n");
            }
        }
        let mut stderr = Vec::new();
        let error = finish(
            result,
            Some(evidence),
            None,
            Some(MachineErrors::Json),
            false,
            &mut stdout,
            &mut stderr,
        )
        .unwrap_err();
        let undelivered = error.downcast_ref::<UndeliveredFailure>().unwrap();
        let failure = serde_json::to_value(&undelivered.failure).unwrap();
        assert_eq!(
            failure["disposition"],
            json!({"effects": "unknown", "action": "reconcile"}),
            "{fault:?}: {failure}"
        );
        assert_eq!(undelivered.failure.exit, 2);
        assert_eq!(
            undelivered
                .delivery
                .downcast_ref::<io::Error>()
                .unwrap()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
        assert!(stderr.is_empty());

        let (result, evidence) =
            command_outcome::observe(command_outcome::CommandKind::Write, async {
                Err::<Completion, _>(eyre!("input refused before dispatch"))
            })
            .await;
        let mut stdout = Vec::new();
        let completion = finish(
            result,
            Some(evidence),
            None,
            Some(MachineErrors::Json),
            false,
            &mut stdout,
            &mut stderr,
        )
        .unwrap();
        assert_eq!(completion.code(), 1);
        let failure: Value = serde_json::from_slice(&stdout).unwrap();
        assert_eq!(
            failure["disposition"],
            json!({"effects": "none", "action": "refresh"}),
            "{fault:?}: {failure}"
        );
        assert!(stderr.is_empty());
    }

    // A failed stderr flush must retain write evidence without appending a
    // failure document to a receipt already delivered on healthy stdout.
    for machine in [None, Some(MachineErrors::Json)] {
        let (result, evidence) =
            command_outcome::observe(command_outcome::CommandKind::Write, async {
                command_outcome::dispatched(&Method::POST);
                Ok::<_, color_eyre::Report>(Completion::success())
            })
            .await;
        let receipt = b"{\"receipt\":\"committed\"}\n";
        let mut stdout = receipt.to_vec();
        let mut stderr = FailingOutput {
            fault: OutputFault::Flush,
            bytes: b"warning after committed write\n".to_vec(),
        };
        let error = finish(
            result,
            Some(evidence),
            None,
            machine,
            false,
            &mut stdout,
            &mut stderr,
        )
        .unwrap_err();
        let undelivered = error.downcast_ref::<UndeliveredFailure>().unwrap();
        let failure = serde_json::to_value(&undelivered.failure).unwrap();
        assert_eq!(
            failure["disposition"],
            json!({"effects":"unknown", "action":"reconcile"})
        );
        assert_eq!(stdout, receipt);
    }

    let (result, evidence) = command_outcome::observe(command_outcome::CommandKind::Write, async {
        command_outcome::dispatched(&Method::POST);
        Err::<Completion, _>(eyre!("response lost after dispatch"))
    })
    .await;
    let mut stdout = Vec::new();
    let mut stderr = FailingOutput {
        fault: OutputFault::Flush,
        bytes: Vec::new(),
    };
    let error = finish(
        result,
        Some(evidence),
        None,
        None,
        false,
        &mut stdout,
        &mut stderr,
    )
    .unwrap_err();
    let undelivered = error.downcast_ref::<UndeliveredFailure>().unwrap();
    let failure = serde_json::to_value(&undelivered.failure).unwrap();
    assert_eq!(failure["error"], "response lost after dispatch");
    assert_eq!(
        failure["disposition"],
        json!({"effects": "unknown", "action": "reconcile"})
    );
    assert_eq!(
        undelivered
            .delivery
            .downcast_ref::<io::Error>()
            .unwrap()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
    assert!(stdout.is_empty());
    assert!(String::from_utf8_lossy(&stderr.bytes).contains("disposition:"));
}

#[tokio::test]
async fn a_failure_after_part_of_a_json_result_goes_to_stderr() {
    // A streamed read can fail after its first page reached stdout; appending
    // the failure envelope there would leave two documents in one stream.
    for (result_started, on_stdout) in [(false, true), (true, false)] {
        let (result, evidence) =
            command_outcome::observe(command_outcome::CommandKind::Read, async {
                command_outcome::dispatched(&Method::GET);
                Err::<Completion, color_eyre::Report>(eyre!("response body ended early"))
            })
            .await;
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let completion = finish(
            result,
            Some(evidence),
            None,
            Some(MachineErrors::Json),
            result_started,
            &mut stdout,
            &mut stderr,
        )
        .unwrap();
        assert_eq!(completion.code(), 1);
        let (envelope, other) = if on_stdout {
            (&stdout, &stderr)
        } else {
            (&stderr, &stdout)
        };
        let failure: Value = serde_json::from_slice(envelope).unwrap();
        assert_eq!(failure["disposition"]["effects"], "none");
        assert!(other.is_empty(), "{result_started}: {other:?}");
    }
}

#[tokio::test]
async fn delivered_refusals_keep_their_exit_status_when_unused_stdout_cannot_flush() {
    use crate::helpers::{PreconditionFailedCli, RemoteErrorCli};
    use omnigraph_api_types::{ErrorCode, ErrorOutput};
    use reqwest::StatusCode;

    let mut busy = ErrorOutput::message("writer busy");
    busy.code = Some(ErrorCode::TooManyRequests);
    let refusals = [
        (
            PreconditionFailedCli {
                output: ErrorOutput::message("commit changed"),
                http_status: Some(412),
                retry_after: None,
            }
            .into(),
            4,
            "commit changed",
        ),
        (
            RemoteErrorCli {
                output: busy,
                status: StatusCode::TOO_MANY_REQUESTS,
                retry_after: Some("3".into()),
                missing_credential: None,
            }
            .into(),
            75,
            "writer busy",
        ),
    ];
    for (error, expected, message) in refusals {
        let (result, evidence) =
            command_outcome::observe(command_outcome::CommandKind::Write, async {
                command_outcome::dispatched(&Method::POST);
                Err::<Completion, color_eyre::Report>(error)
            })
            .await;
        let mut stdout = FailingOutput {
            fault: OutputFault::Flush,
            bytes: Vec::new(),
        };
        let mut stderr = Vec::new();
        let completion = finish(
            result,
            Some(evidence),
            None,
            None,
            false,
            &mut stdout,
            &mut stderr,
        )
        .unwrap();
        assert_eq!(completion.code(), expected);
        assert!(stdout.bytes.is_empty());
        let diagnostic = String::from_utf8(stderr).unwrap();
        assert_eq!(diagnostic.matches(message).count(), 1);
        assert_eq!(diagnostic.matches("disposition:").count(), 1);
        if expected == 75 {
            assert!(diagnostic.contains("Retry-After: 3"));
        }
    }
}

#[test]
fn handled_nonzero_completions_do_not_flush_an_unrelated_or_failed_stream() {
    for code in [1, 2, 3, 4, 5, 6, 75] {
        for delivered_on_stdout in [false, true] {
            let mut delivered = b"already delivered and flushed\n".to_vec();
            let mut unused = FailingOutput {
                fault: OutputFault::Flush,
                bytes: Vec::new(),
            };
            let (stdout, stderr): (&mut dyn Write, &mut dyn Write) = if delivered_on_stdout {
                (&mut delivered, &mut unused)
            } else {
                (&mut unused, &mut delivered)
            };
            let completion = finish(
                Ok(Completion::exit(code)),
                None,
                None,
                None,
                false,
                stdout,
                stderr,
            )
            .unwrap();
            assert_eq!(completion.code(), code);
            assert_eq!(delivered, b"already delivered and flushed\n");
            assert!(unused.bytes.is_empty());
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn baseline_keeps_installed_snapshot_locked_through_cursor_delivery() {
    use std::fs::{File, OpenOptions};
    use std::os::fd::AsRawFd;
    use std::path::PathBuf;

    use crate::client::{ChangeFilterArgs, GraphClient};
    use crate::commands::history::changes::capture_baseline;
    use crate::managed_http_fixture::{IntentApiFixture, IntentReply};

    const SNAPSHOT: &[u8] = b"{\"type\":\"Person\",\"id\":\"alice\"}\n";
    struct CursorOutput {
        path: PathBuf,
        competing_lock: File,
        fault: Option<OutputFault>,
        bytes: Vec<u8>,
        flushes: usize,
    }
    impl CursorOutput {
        fn assert_installed_and_locked(&self) {
            assert_eq!(std::fs::read(&self.path).unwrap(), SNAPSHOT);
            // A distinct open file description must not acquire the capture's
            // lock while its cursor is being written OR flushed.
            assert_eq!(
                unsafe {
                    libc::flock(
                        self.competing_lock.as_raw_fd(),
                        libc::LOCK_EX | libc::LOCK_NB,
                    )
                },
                -1,
                "baseline lock released before cursor delivery finished"
            );
            assert_eq!(io::Error::last_os_error().kind(), io::ErrorKind::WouldBlock);
        }
    }
    impl Write for CursorOutput {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.assert_installed_and_locked();
            let count = if matches!(self.fault, Some(OutputFault::AfterPrefix)) {
                let remaining = 5 - self.bytes.len();
                if remaining == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "cursor output closed",
                    ));
                }
                remaining.min(bytes.len())
            } else {
                bytes.len()
            };
            self.bytes.extend_from_slice(&bytes[..count]);
            Ok(count)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.assert_installed_and_locked();
            self.flushes += 1;
            if matches!(self.fault, Some(OutputFault::Flush)) {
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "cursor output closed",
                ))
            } else {
                Ok(())
            }
        }
    }

    for json in [false, true] {
        for fault in [
            None,
            Some(OutputFault::AfterPrefix),
            Some(OutputFault::Flush),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("snapshot.jsonl");
            std::fs::write(&path, b"previous snapshot\n").unwrap();
            let mut body = SNAPSHOT.to_vec();
            body.extend_from_slice(
                b"{\"baseline\":{\"snapshot_commit_id\":\"head\",\"resume_cursor\":\"resume\"}}\n",
            );
            let server = IntentApiFixture::graph(vec![IntentReply {
                status: 200,
                headers: vec![("content-type".into(), "application/x-ndjson".into())],
                body,
            }]);
            crate::operator_routing::test_transport_scope(&[&server.origin], async {
                let client = GraphClient::managed(
                    &server.origin,
                    "knowledge",
                    crate::credential_sources::test_credential(&server.origin, "test-token"),
                )
                .unwrap();
                let mut output = CursorOutput {
                    path: path.clone(),
                    competing_lock: OpenOptions::new()
                        .create(true)
                        .truncate(false)
                        .write(true)
                        .open(temp.path().join("snapshot.jsonl.lock"))
                        .unwrap(),
                    fault,
                    bytes: Vec::new(),
                    flushes: 0,
                };
                let result = capture_baseline(
                    &client,
                    None,
                    &ChangeFilterArgs {
                        kinds: &[],
                        types: &[],
                        ops: &[],
                    },
                    &path,
                    json,
                    &mut output,
                )
                .await;
                if fault.is_some() {
                    assert_eq!(
                        result
                            .unwrap_err()
                            .downcast_ref::<io::Error>()
                            .unwrap()
                            .kind(),
                        io::ErrorKind::BrokenPipe
                    );
                } else {
                    result.unwrap();
                    if json {
                        assert_eq!(
                            serde_json::from_slice::<Value>(&output.bytes).unwrap(),
                            json!({"snapshot_commit_id":"head", "resume_cursor":"resume"})
                        );
                    } else {
                        let text = String::from_utf8(output.bytes.clone()).unwrap();
                        assert!(text.contains("head") && text.contains("resume"), "{text}");
                    }
                }
                assert_eq!(
                    output.flushes,
                    usize::from(!matches!(fault, Some(OutputFault::AfterPrefix)))
                );
                assert_eq!(
                    std::fs::read(&path).unwrap(),
                    SNAPSHOT,
                    "output failure must preserve the installed snapshot"
                );
                assert_eq!(
                    unsafe {
                        libc::flock(
                            output.competing_lock.as_raw_fd(),
                            libc::LOCK_EX | libc::LOCK_NB,
                        )
                    },
                    0,
                    "capture must release its lock on success and failure"
                );
                assert_eq!(
                    unsafe { libc::flock(output.competing_lock.as_raw_fd(), libc::LOCK_UN) },
                    0
                );
                assert_eq!(
                    server.workflow_requests().len(),
                    1,
                    "capture must not replay"
                );
                server.assert_complete();
            })
            .await;
        }
    }
}

#[tokio::test]
async fn transfer_receipt_delivery_failure_keeps_write_evidence_without_replay() {
    use crate::client::GraphClient;
    use crate::commands::transfer::blob::{BlobOperation, execute_blob};
    use crate::commands::transfer::load::{LoadOperation, execute_load};
    use crate::managed_http_fixture::{IntentApiFixture, IntentReply};
    use omnigraph::loader::LoadMode;
    use omnigraph_api_types::{BlobWriteQuery, EntityKind};

    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("data.jsonl");
    let source = b"{\"type\":\"Document\",\"id\":\"manual\"}\n";
    std::fs::write(&data, source).unwrap();
    let commit = json!({
        "graph_commit_id":"written", "graph_branch":"main", "graph_manifest_version":2,
        "parent_commit_id":"before", "merged_parent_commit_id":null,
        "actor_id":null, "created_at":1, "published":true, "kind":"published"
    });
    for command in ["load", "put", "clear"] {
        for json in [false, true] {
            for fault in [OutputFault::AfterPrefix, OutputFault::Flush] {
                let receipt = if command == "load" {
                    json!({"branch":"main", "base_branch":null, "branch_created":false,
                        "mode":"append", "nodes":[{"name":"Document", "entities_loaded":1}],
                        "edges":[], "total_entities":1, "embedding_generation":null,
                        "status":"published", "actor_id":null, "commit":commit})
                } else {
                    json!({"selector":{"entity":"node", "type":"Document", "id":"manual", "property":"content"},
                        "branch":"main", "kind":if command == "put" { "managed" } else { "null" },
                        "size":if command == "put" { Some(3) } else { None },
                        "etag":if command == "put" { Some("\"blob\"") } else { None },
                        "actor_id":null, "commit":commit})
                };
                let server = IntentApiFixture::graph(vec![IntentReply::json(200, receipt)]);
                crate::operator_routing::test_transport_scope(&[&server.origin], async {
                    let client = GraphClient::managed(
                        &server.origin,
                        "knowledge",
                        crate::credential_sources::test_credential(&server.origin, "test-token"),
                    )
                    .unwrap();
                    let mut stdout = FailingOutput {
                        fault,
                        bytes: Vec::new(),
                    };
                    let mut stderr = Vec::new();
                    let (result, evidence) =
                        command_outcome::observe(command_outcome::CommandKind::Write, async {
                            if command == "load" {
                                execute_load(
                                    &client,
                                    LoadOperation {
                                        branch: "main".into(),
                                        from: None,
                                        data: data.clone(),
                                        mode: LoadMode::Append,
                                        settings: Vec::new(),
                                        options: crate::client::LoadRequestOptions::default(),
                                        json,
                                    },
                                    false,
                                    &mut crate::input::Input {
                                        reader: &mut io::empty(),
                                        is_terminal: false,
                                    },
                                    &mut stdout,
                                    &mut stderr,
                                )
                                .await?;
                            } else {
                                execute_blob(
                                    &client,
                                    BlobOperation::Write {
                                        query: BlobWriteQuery {
                                            entity: EntityKind::Node,
                                            r#type: "Document".into(),
                                            id: "manual".into(),
                                            property: "content".into(),
                                            branch: None,
                                        },
                                        payload: (command == "put").then(|| {
                                            crate::blob_cli::open_put_input(
                                                None,
                                                &mut b"\x00\xff\n".as_slice(),
                                                false,
                                            )
                                            .unwrap()
                                        }),
                                        if_match: None,
                                        precondition: None,
                                        json,
                                    },
                                    &mut stdout,
                                    &mut Vec::new(),
                                )
                                .await?;
                            }
                            Ok::<_, color_eyre::Report>(Completion::success())
                        })
                        .await;
                    assert_eq!(result.is_ok(), matches!(fault, OutputFault::Flush));
                    let completed = finish(
                        result,
                        Some(evidence),
                        None,
                        json.then_some(MachineErrors::Json),
                        false,
                        &mut stdout,
                        &mut stderr,
                    );
                    if json || matches!(fault, OutputFault::Flush) {
                        let error = completed.unwrap_err();
                        let undelivered = error.downcast_ref::<UndeliveredFailure>().unwrap();
                        let failure = serde_json::to_value(&undelivered.failure).unwrap();
                        assert_eq!(
                            failure["disposition"],
                            json!({"effects":"unknown", "action":"reconcile"})
                        );
                        assert_eq!(
                            undelivered
                                .delivery
                                .downcast_ref::<io::Error>()
                                .unwrap()
                                .kind(),
                            io::ErrorKind::BrokenPipe
                        );
                    } else {
                        assert_eq!(completed.unwrap().code(), 2);
                    }
                    if json || matches!(fault, OutputFault::Flush) {
                        assert!(stderr.is_empty());
                    } else {
                        let diagnostic = String::from_utf8(stderr).unwrap();
                        assert!(
                            diagnostic.contains("unknown") && diagnostic.contains("reconcile"),
                            "{diagnostic}"
                        );
                    }
                    let requests = server.workflow_requests();
                    assert_eq!(
                        requests.len(),
                        1,
                        "{command}: output failure must not replay"
                    );
                    assert_eq!(
                        requests[0].method,
                        match command {
                            "load" => "POST",
                            "put" => "PUT",
                            _ => "DELETE",
                        }
                    );
                    assert_eq!(
                        requests[0].raw_body.as_slice(),
                        match command {
                            "load" => source.as_slice(),
                            "put" => b"\x00\xff\n",
                            _ => b"",
                        }
                    );
                    if command == "put" {
                        assert_eq!(requests[0].headers["content-length"], "3");
                    }
                    server.assert_complete();
                })
                .await;
            }
        }
    }
    // Losing the target announcement happens before the load is dispatched.
    let server = IntentApiFixture::graph(Vec::new());
    crate::operator_routing::test_transport_scope(&[&server.origin], async {
        let client = GraphClient::managed(
            &server.origin,
            "knowledge",
            crate::credential_sources::test_credential(&server.origin, "test-token"),
        )
        .unwrap();
        let mut stdout = Vec::new();
        let mut stderr = FailingOutput {
            fault: OutputFault::AfterPrefix,
            bytes: Vec::new(),
        };
        let (result, evidence) =
            command_outcome::observe(command_outcome::CommandKind::Write, async {
                crate::scope::report(
                    &crate::operator::InvocationConfig::at(None, None),
                    &server_test_target(&server.origin),
                    Some("knowledge"),
                    Some(crate::scope::WriteScope::Branch("main")),
                    &mut stderr,
                )?;
                execute_load(
                    &client,
                    LoadOperation {
                        branch: "main".into(),
                        from: None,
                        data,
                        mode: LoadMode::Append,
                        settings: Vec::new(),
                        options: crate::client::LoadRequestOptions::default(),
                        json: true,
                    },
                    false,
                    &mut crate::input::Input {
                        reader: &mut io::empty(),
                        is_terminal: false,
                    },
                    &mut stdout,
                    &mut stderr,
                )
                .await?;
                Ok::<_, color_eyre::Report>(Completion::success())
            })
            .await;
        let completion = finish(
            result,
            Some(evidence),
            None,
            Some(MachineErrors::Json),
            false,
            &mut stdout,
            &mut stderr,
        )
        .unwrap();
        assert_eq!(completion.code(), 1);
        let failure: Value = serde_json::from_slice(&stdout).unwrap();
        assert_eq!(
            failure["disposition"],
            json!({"effects":"none", "action":"refresh"})
        );
        assert!(server.requests().is_empty());
        server.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn mutation_scope_delivery_failure_precedes_writable_open() {
    use crate::cli::Command;
    use crate::commands::query::{GraphScope, run_mutate};

    for source in [
        "query add() { insert Person { slug: \"new\" } }",
        "branch create review",
    ] {
        for fault in [OutputFault::AfterPrefix, OutputFault::Flush] {
            let temp = tempfile::tempdir().unwrap();
            let uri = temp.path().join("graph.omni").to_str().unwrap().to_owned();
            omnigraph::db::Omnigraph::init(&uri, "node Person { slug: String @key }")
                .await
                .unwrap();
            let client = GraphClient::embedded_test(uri.clone(), None);
            let before = client
                .snapshot("main")
                .await
                .unwrap()
                .graph_manifest_version;
            let parsed = crate::invocation::parse_from([
                "omnigraph",
                "mutate",
                "--target",
                &uri,
                "-e",
                source,
                "--json",
            ])
            .unwrap();
            let Command::Mutate(args) = parsed.cli.command else {
                unreachable!()
            };
            let mut stdout = Vec::new();
            let mut stderr = FailingOutput {
                fault,
                bytes: Vec::new(),
            };
            let error = run_mutate(
                args,
                GraphScope {
                    operator: &crate::operator::InvocationConfig::at(None, None),
                    target: &direct_test_target(&uri, false),
                    graph: None,
                    actor: None,
                    yes: false,
                },
                &mut crate::input::Input {
                    reader: &mut io::empty(),
                    is_terminal: false,
                },
                &mut stdout,
                &mut stderr,
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::BrokenPipe
            );
            assert!(stdout.is_empty());
            assert_eq!(
                client
                    .snapshot("main")
                    .await
                    .unwrap()
                    .graph_manifest_version,
                before
            );
            assert_eq!(client.branch_list().await.unwrap().branches, ["main"]);
        }
    }
}

#[tokio::test]
async fn transfer_reads_use_the_supplied_sink_and_propagate_delivery_errors() {
    use crate::blob_cli::blob_query;
    use crate::client::GraphClient;
    use crate::commands::transfer::{
        blob::{BlobOperation, execute_blob},
        execute_export,
    };
    use crate::managed_http_fixture::{IntentApiFixture, IntentReply};
    use omnigraph_api_types::EntityKind;

    for command in ["export", "get", "stat", "stat-json"] {
        for fault in [OutputFault::AfterPrefix, OutputFault::Flush] {
            let body = if command == "export" {
                b"{\"type\":\"Document\",\"id\":\"manual\"}\n".as_slice()
            } else {
                b"\x00\xff\xfe\n\r\x01\x02\x03".as_slice()
            };
            let server = IntentApiFixture::graph(vec![IntentReply {
                status: 200,
                headers: vec![
                    ("etag".into(), "\"blob\"".into()),
                    ("omnigraph-snapshot-id".into(), "head".into()),
                ],
                body: body.to_vec(),
            }]);
            crate::operator_routing::test_transport_scope(&[&server.origin], async {
                let client = GraphClient::managed(
                    &server.origin,
                    "knowledge",
                    crate::credential_sources::test_credential(&server.origin, "test-token"),
                )
                .unwrap();
                let mut stdout = FailingOutput {
                    fault,
                    bytes: Vec::new(),
                };
                let query = blob_query(
                    EntityKind::Node,
                    "Document".into(),
                    "manual".into(),
                    "content".into(),
                    None,
                    None,
                );
                let result = if command == "export" {
                    execute_export(&client, "main", &[], &mut stdout).await
                } else {
                    let operation = if command == "get" {
                        BlobOperation::Get {
                            query,
                            range: None,
                            out: None,
                        }
                    } else {
                        BlobOperation::Stat {
                            query,
                            json: command == "stat-json",
                        }
                    };
                    execute_blob(&client, operation, &mut stdout, &mut Vec::new()).await
                };
                let mut stderr = Vec::new();
                let error = finish(
                    result.map(|()| Completion::success()),
                    None,
                    None,
                    None,
                    false,
                    &mut stdout,
                    &mut stderr,
                )
                .unwrap_err();
                assert_eq!(
                    error.downcast_ref::<io::Error>().unwrap().kind(),
                    io::ErrorKind::BrokenPipe
                );
                assert!(stderr.is_empty());
                if command == "export" || command == "get" {
                    let expected = if matches!(fault, OutputFault::AfterPrefix) {
                        &body[..5]
                    } else {
                        body
                    };
                    assert_eq!(
                        stdout.bytes, expected,
                        "raw output must not include diagnostics"
                    );
                }
                assert_eq!(server.workflow_requests().len(), 1);
                server.assert_complete();
            })
            .await;
        }
    }
}

#[tokio::test]
async fn blob_input_failure_returns_before_resolution_or_dispatch() {
    use crate::invocation::parse_from;
    use crate::managed_http_fixture::IntentApiFixture;
    struct FailedInput;
    impl io::Read for FailedInput {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("input disappeared"))
        }
    }
    let server = IntentApiFixture::graph(Vec::new());
    crate::operator_routing::test_transport_scope(&[&server.origin], async {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("config.yaml"), format!("version: 1\ntargets:\n  test:\n    kind: server\n    endpoint: {}\n    auth: {{provider: anonymous}}\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{}'}}\n", server.origin, crate::tls_gateway::ca_path().display())).unwrap();
    let parsed = parse_from([
        "omnigraph",
        "--target",
        "test",
        "--graph",
        "knowledge",
        "blob",
        "put",
        "node",
        "Document",
        "manual",
        "content",
        "--json",
    ])
    .unwrap();
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    // Boxed: the whole command future, inside the transport scope, outgrows
    // the default test-thread stack.
    let completion = Box::pin(super::execute(
        parsed,
        crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None),
        &mut FailedInput,
        false,
        &mut stdout,
        false,
        &mut stderr,
    ))
    .await
    .unwrap();
    assert_eq!(completion.code(), 1);
    let failure: Value = serde_json::from_slice(&stdout).unwrap();
    assert_eq!(failure["error"], "cannot read stdin: input disappeared");
    assert_eq!(
        failure["disposition"],
        json!({"effects":"none", "action":"refresh"})
    );
    let diagnostic = String::from_utf8(stderr).unwrap();
    assert!(
        diagnostic.starts_with("target ") && diagnostic.contains(&server.origin),
        "{diagnostic}"
    );
    assert!(server.requests().is_empty());
    server.assert_complete();
}).await;
}

/// A remote put streams its captured input under its exact Content-Length.
/// A non-empty input whose length no longer matches fails the body before its
/// last byte: the server never holds a complete request, and the command
/// reports the input failure with no effects. An input proven empty at
/// capture is a fixed empty body: growth after capture reaches no request.
#[tokio::test]
async fn remote_blob_put_streams_exact_length_and_never_completes_a_changed_input() {
    use crate::blob_cli::open_put_input;
    use crate::client::GraphClient;
    use crate::commands::transfer::blob::{BlobOperation, execute_blob};
    use crate::managed_http_fixture::{IntentApiFixture, IntentReply};
    use omnigraph_api_types::{BlobWriteQuery, EntityKind};

    let query = BlobWriteQuery {
        entity: EntityKind::Node,
        r#type: "Document".into(),
        id: "manual".into(),
        property: "content".into(),
        branch: None,
    };
    let receipt = |size: usize| {
        json!({"selector":{"entity":"node", "type":"Document", "id":"manual", "property":"content"},
            "branch":"main", "kind":"managed", "size":size, "etag":"\"blob\"", "actor_id":null,
            "commit":{"graph_commit_id":"written", "graph_branch":"main", "graph_manifest_version":2,
                "parent_commit_id":"before", "merged_parent_commit_id":null, "actor_id":null,
                "created_at":1, "published":true, "kind":"published"}})
    };
    let temp = tempfile::tempdir().unwrap();
    // (label, bytes captured, size the file has once the request head is
    // built, whether the put is refused)
    let large = 3 * 64 * 1024 + 5;
    for (label, length, changed, refused) in [
        ("empty", 0, None, false),
        ("empty, then grown", 0, Some(large as u64), false),
        ("chunked", large, None, false),
        ("shrunk", large, Some(large as u64 - 1), true),
        ("grown", large, Some(large as u64 + 1), true),
        ("emptied", large, Some(0), true),
    ] {
        let path = temp.path().join(format!("{label}.bin"));
        let bytes: Vec<u8> = (0..length).map(|index| (index % 253) as u8).collect();
        std::fs::write(&path, &bytes).unwrap();
        let resize = path.clone();
        let replies = if refused {
            Vec::new()
        } else {
            vec![IntentReply::json(200, receipt(length))]
        };
        let server = IntentApiFixture::graph_with_discovery_hook(replies, move || {
            if let Some(size) = changed {
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&resize)
                    .unwrap()
                    .set_len(size)
                    .unwrap();
            }
        });
        // Only a refused put may leave the fixture a short body.
        let server = if refused {
            server.tolerating_truncated_bodies()
        } else {
            server
        };
        crate::operator_routing::test_transport_scope(&[&server.origin], async {
            let client = GraphClient::managed(
                &server.origin,
                "knowledge",
                crate::credential_sources::test_credential(&server.origin, "test-token"),
            )
            .unwrap();
            let payload = open_put_input(Some(&path), &mut io::empty(), false).unwrap();
            let mut stdout = Vec::new();
            let (result, evidence) =
                command_outcome::observe(command_outcome::CommandKind::Write, async {
                    execute_blob(
                        &client,
                        BlobOperation::Write {
                            query: query.clone(),
                            payload: Some(payload),
                            if_match: None,
                            precondition: None,
                            json: true,
                        },
                        &mut stdout,
                        &mut Vec::new(),
                    )
                    .await?;
                    Ok::<_, color_eyre::Report>(Completion::success())
                })
                .await;
            let requests = server.workflow_requests();
            match refused {
                false => {
                    let _completion = result.unwrap();
                    let output: Value = serde_json::from_slice(&stdout).unwrap();
                    assert_eq!(output["size"], length, "{label}");
                    assert_eq!(requests.len(), 1, "{label}");
                    assert_eq!(requests[0].method, "PUT");
                    assert_eq!(
                        requests[0].headers["content-length"],
                        length.to_string(),
                        "{label}"
                    );
                    assert!(!requests[0].headers.contains_key("transfer-encoding"));
                    assert_eq!(requests[0].raw_body, bytes, "{label}");
                }
                true => {
                    let error = result.unwrap_err();
                    assert_eq!(
                        error.to_string(),
                        format!(
                            "cannot read --file {}: the input changed size while it was read",
                            path.display()
                        ),
                        "{label}"
                    );
                    assert!(requests.is_empty(), "{label}: no complete request");
                    // The fixture sees the abort once its relay closes.
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                    while server.truncated_requests() == 0 && std::time::Instant::now() < deadline {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    assert_eq!(server.truncated_requests(), 1, "{label}");
                    assert!(server.workflow_requests().is_empty(), "{label}");
                    let mut stdout = Vec::new();
                    let mut stderr = Vec::new();
                    let completed = finish(
                        Err(error),
                        Some(evidence),
                        None,
                        Some(MachineErrors::Json),
                        false,
                        &mut stdout,
                        &mut stderr,
                    )
                    .unwrap();
                    assert_eq!(completed.code(), 1, "{label}");
                    let failure: Value = serde_json::from_slice(&stdout).unwrap();
                    assert_eq!(
                        failure["disposition"],
                        json!({"effects":"none", "action":"refresh"}),
                        "{label}"
                    );
                }
            }
            server.assert_complete();
        })
        .await;
    }
}

#[tokio::test]
async fn schema_apply_delivery_failure_retains_publication_and_actor() {
    use crate::client::GraphClient;
    use crate::commands::schema::apply_schema;
    const BEFORE: &str = "node Person {\n    slug: String @key\n}\n";
    const AFTER: &str = "node Person {\n    slug: String @key\n    age: I32?\n}\n";

    for json in [false, true] {
        for fault in [OutputFault::AfterPrefix, OutputFault::Flush] {
            let temp = tempfile::tempdir().unwrap();
            let uri = temp
                .path()
                .join("graph.omni")
                .to_string_lossy()
                .into_owned();
            omnigraph::db::Omnigraph::init(&uri, BEFORE).await.unwrap();
            let source = temp.path().join("next.pg");
            std::fs::write(&source, AFTER).unwrap();
            let client = GraphClient::embedded_test(uri, Some("schema-operator".into()));
            let before = client
                .snapshot("main")
                .await
                .unwrap()
                .graph_manifest_version;
            let before_count = client.list_commits(None).await.unwrap().commits.len();
            let mut stdout = FailingOutput {
                fault,
                bytes: Vec::new(),
            };
            let mut stderr = Vec::new();
            let (result, evidence) =
                command_outcome::observe(command_outcome::CommandKind::Write, async {
                    apply_schema(&client, &source, json, &mut stdout, &mut stderr).await?;
                    Ok::<_, color_eyre::Report>(Completion::success())
                })
                .await;
            assert_eq!(result.is_ok(), matches!(fault, OutputFault::Flush));
            let completed = finish(
                result,
                Some(evidence),
                None,
                json.then_some(MachineErrors::Json),
                false,
                &mut stdout,
                &mut stderr,
            );
            if json || matches!(fault, OutputFault::Flush) {
                let error = completed.unwrap_err();
                let undelivered = error.downcast_ref::<UndeliveredFailure>().unwrap();
                let failure = serde_json::to_value(&undelivered.failure).unwrap();
                assert_eq!(
                    failure["disposition"],
                    json!({"effects":"unknown", "action":"reconcile"})
                );
                assert_eq!(
                    undelivered
                        .delivery
                        .downcast_ref::<io::Error>()
                        .unwrap()
                        .kind(),
                    io::ErrorKind::BrokenPipe
                );
            } else {
                assert_eq!(completed.unwrap().code(), 2);
            }
            if json || matches!(fault, OutputFault::Flush) {
                assert!(stderr.is_empty());
            } else {
                let text = String::from_utf8(stderr).unwrap();
                assert!(
                    text.contains("unknown") && text.contains("reconcile"),
                    "{text}"
                );
            }
            // Delivery failed after exactly one publication; its actor and
            // accepted source survive when read through a fresh client session.
            assert_eq!(client.schema_source().await.unwrap().schema_source, AFTER);
            assert_eq!(
                client
                    .snapshot("main")
                    .await
                    .unwrap()
                    .graph_manifest_version,
                before + 1
            );
            let commits = client.list_commits(None).await.unwrap().commits;
            assert_eq!(commits.len(), before_count + 1);
            assert!(
                commits
                    .iter()
                    .any(|commit| commit.graph_manifest_version == before + 1
                        && commit.actor_id.as_deref() == Some("schema-operator"))
            );
        }
    }

    // An undeliverable target line precedes writable open and schema effects.
    let temp = tempfile::tempdir().unwrap();
    let uri = temp
        .path()
        .join("graph.omni")
        .to_string_lossy()
        .into_owned();
    omnigraph::db::Omnigraph::init(&uri, BEFORE).await.unwrap();
    let source = temp.path().join("next.pg");
    std::fs::write(&source, AFTER).unwrap();
    let client = GraphClient::embedded_test(uri, None);
    let before = client
        .snapshot("main")
        .await
        .unwrap()
        .graph_manifest_version;
    let mut stdout = Vec::new();
    let mut stderr = FailingOutput {
        fault: OutputFault::AfterPrefix,
        bytes: Vec::new(),
    };
    let parsed = crate::invocation::parse_from([
        "omnigraph",
        "schema",
        "apply",
        "--target",
        client.uri(),
        "--schema",
        source.to_str().unwrap(),
        "--json",
    ])
    .unwrap();
    let completion = super::execute(
        parsed,
        crate::operator::InvocationConfig::at(None, None),
        &mut io::empty(),
        false,
        &mut stdout,
        false,
        &mut stderr,
    )
    .await
    .unwrap();
    assert_eq!(completion.code(), 1);
    let failure: Value = serde_json::from_slice(&stdout).unwrap();
    assert_eq!(
        failure["disposition"],
        json!({"effects":"none", "action":"refresh"})
    );
    assert_eq!(
        client
            .snapshot("main")
            .await
            .unwrap()
            .graph_manifest_version,
        before
    );
    assert_eq!(client.schema_source().await.unwrap().schema_source, BEFORE);
}

#[tokio::test]
async fn init_output_failure_preserves_the_initialized_graph() {
    use crate::client::GraphClient;
    use crate::commands::schema::{args::InitArgs, run_init};
    const SOURCE: &str = "node Person {\n    slug: String @key\n}\n";
    for fault in [OutputFault::AfterPrefix, OutputFault::Flush] {
        let temp = tempfile::tempdir().unwrap();
        let uri = temp
            .path()
            .join("nested/graph.omni")
            .to_string_lossy()
            .into_owned();
        let schema = temp.path().join("schema.pg");
        std::fs::write(&schema, SOURCE).unwrap();
        let mut stdout = FailingOutput {
            fault,
            bytes: Vec::new(),
        };
        let mut stderr = Vec::new();
        let result = run_init(
            InitArgs {
                uri: Some(uri.clone()),
                schema: schema.clone(),
                force: false,
            },
            &direct_test_target(&uri, false),
            &mut stdout,
        )
        .await;
        let error = finish(
            result.map(|()| Completion::success()),
            None,
            None,
            None,
            false,
            &mut stdout,
            &mut stderr,
        )
        .unwrap_err();
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::BrokenPipe
        );
        assert!(
            stderr.is_empty(),
            "init must not invent data-write evidence"
        );
        let client = GraphClient::embedded_test(uri.clone(), None);
        assert_eq!(client.schema_source().await.unwrap().schema_source, SOURCE);
        let version = client
            .snapshot("main")
            .await
            .unwrap()
            .graph_manifest_version;
        // A caller retry still refuses the existing graph, even with --force.
        assert!(
            run_init(
                InitArgs {
                    uri: Some(uri.clone()),
                    schema,
                    force: true
                },
                &direct_test_target(&uri, false),
                &mut Vec::new()
            )
            .await
            .is_err()
        );
        assert_eq!(
            client
                .snapshot("main")
                .await
                .unwrap()
                .graph_manifest_version,
            version
        );
    }
}

#[tokio::test]
async fn maintenance_delivery_failure_preserves_one_rebuild_and_its_actor() {
    use crate::client::GraphClient;
    use crate::commands::maintenance::{
        IndexCommand, IndexRebuildArgs, IndexRebuildKind, MaintenanceScope, run_index,
    };

    for json in [false, true] {
        for fault in [OutputFault::AfterPrefix, OutputFault::Flush] {
            let temp = tempfile::tempdir().unwrap();
            let uri = temp
                .path()
                .join("graph.omni")
                .to_string_lossy()
                .into_owned();
            omnigraph::db::Omnigraph::init(&uri, "node Person { slug: String @key }\n")
                .await
                .unwrap();
            let client = GraphClient::embedded_test(uri.clone(), None);
            client
                .mutate(
                    None,
                    None,
                    "query add() { insert Person { slug: \"one\" } }",
                    None,
                    None,
                    None,
                    &[],
                    &mut Vec::new(),
                )
                .await
                .unwrap();
            client
                .branch_create(
                    omnigraph::db::ReadTarget::branch("main"),
                    "search",
                    &mut Vec::new(),
                )
                .await
                .unwrap();
            let main_before = client
                .snapshot("main")
                .await
                .unwrap()
                .graph_manifest_version;
            let before = client
                .snapshot("search")
                .await
                .unwrap()
                .graph_manifest_version;
            let count_before = client
                .list_commits(Some("search"))
                .await
                .unwrap()
                .commits
                .len();
            let parsed = crate::invocation::parse_from([
                "omnigraph",
                "index",
                "rebuild",
                "--kind",
                "full-text",
                "--target",
                &uri,
                "--branch",
                "search",
            ])
            .unwrap();
            assert!(command_outcome::kind(&parsed.cli).is_none());

            let mut stdout = FailingOutput {
                fault,
                bytes: Vec::new(),
            };
            let mut stderr = Vec::new();
            let operator = crate::operator::InvocationConfig::at(None, None);
            let target = direct_test_target(&uri, false);
            let scope = MaintenanceScope {
                operator: &operator,
                target: &target,
                graph: None,
                actor: Some("maintenance-operator"),
                yes: false,
            };
            let rebuild = || {
                IndexCommand::Rebuild(IndexRebuildArgs {
                    kind: IndexRebuildKind::FullText,
                    branch: "search".to_owned(),
                    json,
                })
            };
            let result = crate::admission::scope(
                false,
                run_index(rebuild(), scope, &mut stdout, &mut stderr),
            )
            .await;
            assert_eq!(result.is_ok(), matches!(fault, OutputFault::Flush));
            let error = finish(
                result,
                None,
                None,
                json.then_some(MachineErrors::Json),
                false,
                &mut stdout,
                &mut stderr,
            )
            .unwrap_err();
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::BrokenPipe
            );
            let stderr = String::from_utf8_lossy(&stderr);
            assert!(!stderr.contains("\"disposition\"") && !stderr.contains("disposition: {"));
            assert_eq!(
                client
                    .snapshot("main")
                    .await
                    .unwrap()
                    .graph_manifest_version,
                main_before
            );
            assert_eq!(
                client
                    .snapshot("search")
                    .await
                    .unwrap()
                    .graph_manifest_version,
                before + 1
            );
            let commits = client.list_commits(Some("search")).await.unwrap().commits;
            assert_eq!(commits.len(), count_before + 1);
            assert!(
                commits
                    .iter()
                    .any(|commit| commit.graph_manifest_version == before + 1
                        && commit.actor_id.as_deref() == Some("maintenance-operator")
                        && commit.graph_branch.as_deref() == Some("search"))
            );

            // The target line belongs before writable admission. If it cannot
            // be delivered, a second rebuild must not publish anything.
            let mut stdout = Vec::new();
            let mut stderr = FailingOutput {
                fault: OutputFault::AfterPrefix,
                bytes: Vec::new(),
            };
            let error = crate::admission::scope(false, async {
                crate::scope::report(
                    &operator,
                    &target,
                    None,
                    Some(crate::scope::WriteScope::Branch("search")),
                    &mut stderr,
                )?;
                run_index(rebuild(), scope, &mut stdout, &mut stderr).await
            })
            .await
            .unwrap_err();
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::BrokenPipe
            );
            assert!(stdout.is_empty());
            assert_eq!(
                client
                    .snapshot("search")
                    .await
                    .unwrap()
                    .graph_manifest_version,
                before + 1
            );
            assert_eq!(
                client
                    .list_commits(Some("search"))
                    .await
                    .unwrap()
                    .commits
                    .len(),
                count_before + 1
            );
        }
    }
}

#[tokio::test]
async fn direct_deployment_delivery_failure_retains_one_result_and_original_identity() {
    use crate::commands::cluster::apply_source;
    use omnigraph_cluster::{DeploymentCaller, DeploymentLookup};

    for fault in [OutputFault::AfterPrefix, OutputFault::Flush] {
        for failed_stream in ["stdout", "stderr", "both"] {
            let temp = tempfile::tempdir().unwrap();
            std::fs::write(
                temp.path().join("schema.pg"),
                "node Person { slug: String @key }\n",
            )
            .unwrap();
            std::fs::write(temp.path().join("cluster.yaml"),
                "version: 1\nstate: { backend: cluster, lock: true }\ngraphs:\n  people:\n    schema: schema.pg\n").unwrap();
            let caller = DeploymentCaller::storage_owner(Some("deployment-operator".to_owned()));
            let mut failed_out = FailingOutput {
                fault,
                bytes: Vec::new(),
            };
            let mut failed_err = FailingOutput {
                fault,
                bytes: Vec::new(),
            };
            let mut delivered_out = Vec::new();
            let mut delivered_err = Vec::new();
            let stdout: &mut dyn Write = if failed_stream == "stderr" {
                &mut delivered_out
            } else {
                &mut failed_out
            };
            let stderr: &mut dyn Write = if failed_stream == "stdout" {
                &mut delivered_err
            } else {
                &mut failed_err
            };
            let error = apply_source(
                temp.path(),
                &local_test_binding(temp.path()),
                None,
                &caller,
                true,
                stdout,
                stderr,
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::BrokenPipe
            );

            let root = temp.path().to_str().unwrap();
            let status = omnigraph_cluster::deployment_status(root, None, &caller)
                .await
                .unwrap();
            assert_eq!(status.next_sequence, 2);
            assert_eq!(status.result_revision, 1);
            assert!(status.outstanding_id.is_none());
            let state_path = temp.path().join("__cluster/state.json");
            let state: Value =
                serde_json::from_slice(&std::fs::read(&state_path).unwrap()).unwrap();
            let results = state["deployment_results"].as_array().unwrap();
            assert_eq!(results.len(), 1);
            let id = results[0]["id"].as_str().unwrap();
            let message = format!("{error:#}");
            assert!(message.contains(id), "{message}");
            assert!(message.contains("Admission lock: "), "{message}");
            assert!(!message.contains("\"disposition\""));
            // The converged apply released its lock (#1359). A later owner that
            // stops without release leaves the lock the checks below deliver.
            assert!(status.lock_id.is_none());
            let later = omnigraph_cluster::acquire_cluster_admission(
                root,
                omnigraph_cluster::ClusterAdmissionPurpose::GraphOperation,
            )
            .await
            .unwrap()
            .unwrap();
            let lock = later.lock_id().to_owned();
            drop(later);
            let lock = lock.as_str();
            // Each fresh writer advances only the admission stamp, even if
            // the command cannot deliver its custody warning.
            let mut expected = state.clone();
            let mut read_stamped = |lock_id: &str| {
                let previous = &expected["admission_stamp"];
                assert_ne!(previous["lock_id"], lock_id);
                let generation = previous["generation"].as_u64().unwrap() + 1;
                expected["admission_stamp"] =
                    serde_json::json!({"lock_id": lock_id, "generation": generation});
                let bytes = std::fs::read(&state_path).unwrap();
                assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), expected);
                bytes
            };
            let state_bytes = read_stamped(lock);
            let receipt = omnigraph_cluster::deployment_status(root, Some(id), &caller)
                .await
                .unwrap()
                .lookup
                .unwrap();
            assert!(matches!(&receipt, DeploymentLookup::Complete { result } if result.converged));
            let receipt = serde_json::to_value(receipt).unwrap();
            assert_eq!(
                receipt["result"]["authority"]["actor"],
                "deployment-operator"
            );
            let graph_uri = applied_graph_path(temp.path(), "people")
                .to_str()
                .unwrap()
                .to_owned();
            let graph = GraphClient::embedded_test(graph_uri, None);
            let snapshot = graph.snapshot("main").await.unwrap();
            let commits = graph.list_commits(Some("main")).await.unwrap().commits;
            let lock_path = temp.path().join("__cluster/lock.json");
            let lock_bytes = std::fs::read(&lock_path).unwrap();

            // Resubmitting the known identity observes the original result even
            // while another owner's admission is retained. It must not run the deployment again.
            let mut observed = Vec::new();
            let mut custody = Vec::new();
            apply_source(
                temp.path(),
                &local_test_binding(temp.path()),
                Some(id),
                &caller,
                true,
                &mut observed,
                &mut custody,
            )
            .await
            .unwrap();
            assert_eq!(serde_json::from_slice::<Value>(&observed).unwrap(), receipt);
            assert!(custody.is_empty());
            assert_eq!(std::fs::read(&state_path).unwrap(), state_bytes);
            assert_eq!(std::fs::read(&lock_path).unwrap(), lock_bytes);
            assert_eq!(
                graph.snapshot("main").await.unwrap().graph_manifest_version,
                snapshot.graph_manifest_version
            );
            assert_eq!(
                graph
                    .list_commits(Some("main"))
                    .await
                    .unwrap()
                    .commits
                    .len(),
                commits.len()
            );

            // Root-only reconciliation also retains the complete identity if
            // its lock warning cannot be delivered, without touching the ledger.
            use crate::commands::cluster::{ClusterCommand, ClusterRunArgs, ClusterScope};
            let mut failing = FailingOutput {
                fault,
                bytes: Vec::new(),
            };
            let mut output = Vec::new();
            let error = crate::commands::cluster::run(
                ClusterCommand::Apply {
                    config: None,
                    deployment_id: Some(id.to_owned()),
                    writers_stopped: true,
                    json: true,
                    plan: None,
                    run: ClusterRunArgs::default(),
                },
                ClusterScope {
                    operator: &crate::operator::InvocationConfig::at(None, None),
                    target: Some(&direct_test_target(root, true)),
                    actor: Some("deployment-operator"),
                },
                &mut output,
                &mut failing,
            )
            .await
            .unwrap_err();
            let message = format!("{error:#}");
            for retained in [id, lock, status.canonical_root.as_str()] {
                assert!(message.contains(retained), "{message}");
            }
            assert_eq!(serde_json::from_slice::<Value>(&output).unwrap(), receipt);
            assert_eq!(std::fs::read(&state_path).unwrap(), state_bytes);
            assert_eq!(std::fs::read(&lock_path).unwrap(), lock_bytes);

            // A delivered unlock is not replayed when its result stream closes.
            // Cover both root-addressed and config-addressed dispatch.
            let mut failing = FailingOutput {
                fault,
                bytes: Vec::new(),
            };
            let error = crate::commands::cluster::run(
                ClusterCommand::ForceUnlock {
                    lock_id: lock.to_owned(),
                    json: true,
                },
                ClusterScope {
                    operator: &crate::operator::InvocationConfig::at(None, None),
                    target: Some(&direct_test_target(root, true)),
                    actor: None,
                },
                &mut failing,
                &mut Vec::new(),
            )
            .await
            .unwrap_err();
            let message = format!("{error:#}");
            assert!(message.contains(lock), "{message}");
            assert!(!lock_path.exists());
            assert_eq!(std::fs::read(&state_path).unwrap(), state_bytes);

            // A graph command acquires fresh admission after the explicit unlock.
            // If its custody warning is lost, stop before opening for write and
            // retain the new lock identity in the error for manual recovery.
            let mut failing = FailingOutput {
                fault,
                bytes: Vec::new(),
            };
            let error = crate::admission::scope(
                false,
                graph.mutate(
                    None,
                    None,
                    "query add() { insert Person { slug: \"never-written\" } }",
                    None,
                    None,
                    None,
                    &[],
                    &mut failing,
                ),
            )
            .await
            .unwrap_err();
            let message = format!("{error:#}");
            let retained: Value =
                serde_json::from_slice(&std::fs::read(&lock_path).unwrap()).unwrap();
            assert!(
                message.contains(retained["lock_id"].as_str().unwrap()),
                "{message}"
            );
            assert!(message.contains(&status.canonical_root), "{message}");
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::BrokenPipe
            );
            read_stamped(retained["lock_id"].as_str().unwrap());
            assert_eq!(
                graph.snapshot("main").await.unwrap().graph_manifest_version,
                snapshot.graph_manifest_version
            );
            assert_eq!(
                graph
                    .list_commits(Some("main"))
                    .await
                    .unwrap()
                    .commits
                    .len(),
                commits.len()
            );
        }
    }
}

/// Runs one command line against the default operator configuration and
/// returns its completion with both streams as text.
async fn run_cli(args: &[&str]) -> (Completion, String, String) {
    let parsed = crate::invocation::parse_from(args.iter().copied()).unwrap();
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let completion = super::execute(
        parsed,
        crate::operator::InvocationConfig::at(None, None),
        &mut io::empty(),
        false,
        &mut stdout,
        false,
        &mut stderr,
    )
    .await
    .unwrap();
    (
        completion,
        String::from_utf8(stdout).unwrap(),
        String::from_utf8(stderr).unwrap(),
    )
}

#[tokio::test]
async fn repeated_claim_preserves_the_refused_commands_effects() {
    let temp = tempfile::tempdir().unwrap();
    let graph = temp.path().join("people.omni");
    let uri = graph.to_str().unwrap();
    let db = omnigraph::db::Omnigraph::init(uri, "node Person { slug: String @key }")
        .await
        .unwrap();
    let main = omnigraph::db::ReadTarget::branch("main");
    let before = db.graph_manifest_version_of(main.clone()).await.unwrap();

    // contract: E4. Only the first invocation raises the epoch before the data write is refused.
    for (effects, exit) in [
        ("partial", crate::EXIT_OUTCOME_UNKNOWN),
        ("none", crate::EXIT_PRECONDITION_FAILED),
    ] {
        let (completion, stdout, stderr) = run_cli(&[
            "omnigraph",
            "mutate",
            "--target",
            uri,
            "--claim",
            "--if-commit",
            "stale",
            "-e",
            r#"query add() { insert Person { slug: "never" } }"#,
            "--json",
        ])
        .await;
        let refused: Value = serde_json::from_str(&stdout).unwrap();
        assert_eq!(
            refused["precondition_failure"]["expected"], "stale",
            "{refused}"
        );
        assert_eq!(
            db.graph_manifest_version_of(main.clone()).await.unwrap(),
            before + 1
        );
        assert_eq!(
            refused["disposition"],
            json!({"effects": effects, "action": "refresh"}),
            "{refused}"
        );
        assert_eq!(completion.code(), exit, "{refused} {stderr}");
    }
}

#[tokio::test]
async fn base_opens_a_graph_shallow_clone_and_leaves_the_base_unchanged() {
    const PEOPLE: &str = "query people() { match { $p: Person } return { $p.slug } }";
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().join("base.omni").to_str().unwrap().to_owned();
    let clone = temp.path().join("clone").to_str().unwrap().to_owned();
    omnigraph::db::Omnigraph::init(&base, "node Person { slug: String @key }")
        .await
        .unwrap();
    let insert = |slug: &str| format!("query add() {{ insert Person {{ slug: \"{slug}\" }} }}");
    let (seeded, _, _) = run_cli(&[
        "omnigraph",
        "mutate",
        "--target",
        &base,
        "-e",
        &insert("a"),
        "--json",
    ])
    .await;
    assert_eq!(seeded.code(), 0);
    let base_listing_before = list_tree(temp.path().join("base.omni"));

    let (written, _, stderr) = run_cli(&[
        "omnigraph",
        "mutate",
        "--target",
        &clone,
        "--base",
        &base,
        "-e",
        &insert("b"),
        "--json",
    ])
    .await;
    assert_eq!(written.code(), 0, "{stderr}");
    let (read, clone_rows, _) = run_cli(&[
        "omnigraph",
        "query",
        "--target",
        &clone,
        "--base",
        &base,
        "-e",
        PEOPLE,
        "--json",
    ])
    .await;
    assert_eq!(read.code(), 0);
    let clone_rows: Value = serde_json::from_str(&clone_rows).unwrap();
    assert_eq!(clone_rows["row_count"], 2, "{clone_rows}");

    let (read, base_rows, _) = run_cli(&[
        "omnigraph",
        "query",
        "--target",
        &base,
        "-e",
        PEOPLE,
        "--json",
    ])
    .await;
    assert_eq!(read.code(), 0);
    let base_rows: Value = serde_json::from_str(&base_rows).unwrap();
    assert_eq!(
        base_rows["row_count"], 1,
        "the base answers as before: {base_rows}"
    );
    assert_eq!(
        list_tree(temp.path().join("base.omni")),
        base_listing_before,
        "the base records no clone"
    );
    assert!(temp.path().join("clone/__clone/created").is_file());
}

#[tokio::test]
async fn stats_writes_one_document_with_the_invocation_s_store_calls() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().join("base.omni").to_str().unwrap().to_owned();
    let clone = temp.path().join("clone").to_str().unwrap().to_owned();
    let stats = temp.path().join("stats.json");
    omnigraph::db::Omnigraph::init(&base, "node Person { slug: String @key }")
        .await
        .unwrap();
    let (completion, _, stderr) = run_cli(&[
        "omnigraph",
        "query",
        "--target",
        &clone,
        "--base",
        &base,
        "--stats",
        stats.to_str().unwrap(),
        "-e",
        "query people() { match { $p: Person } return { $p.slug } }",
        "--json",
    ])
    .await;
    assert_eq!(completion.code(), 0, "{stderr}");
    let document: Value = serde_json::from_slice(&std::fs::read(&stats).unwrap()).unwrap();
    assert_eq!(document["stats_version"], 1);
    assert_eq!(document["exit_code"], 0);
    assert!(document["elapsed_ms"].as_f64().unwrap() > 0.0, "{document}");
    let manifest = &document["storage"]["manifest"];
    assert!(
        manifest["get"].as_u64().unwrap() + manifest["list"].as_u64().unwrap() > 0,
        "the open through the clone's mount is object-store I/O the `__manifest` plane counts: {document}"
    );
    for class in [
        "put", "put_part", "head", "list", "delete", "copy", "rename",
    ] {
        assert!(manifest[class].is_u64(), "{class} missing: {document}");
    }
    assert!(document["storage"]["table"].is_object(), "{document}");
}

#[tokio::test]
async fn stats_that_cannot_be_written_fails_after_the_mutation_committed() {
    const PEOPLE: &str = "query people() { match { $p: Person } return { $p.slug } }";
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().join("base.omni").to_str().unwrap().to_owned();
    let blocker = temp.path().join("blocker");
    std::fs::write(&blocker, b"").unwrap();
    let stats = blocker.join("stats.json");
    omnigraph::db::Omnigraph::init(&base, "node Person { slug: String @key }")
        .await
        .unwrap();
    let (completion, _, stderr) = run_cli(&[
        "omnigraph",
        "mutate",
        "--target",
        &base,
        "--stats",
        stats.to_str().unwrap(),
        "-e",
        "query add() { insert Person { slug: \"a\" } }",
        "--json",
    ])
    .await;
    assert_ne!(completion.code(), 0, "{stderr}");
    assert!(stderr.contains("writing --stats"), "{stderr}");
    let (read, rows, _) = run_cli(&[
        "omnigraph",
        "query",
        "--target",
        &base,
        "-e",
        PEOPLE,
        "--json",
    ])
    .await;
    assert_eq!(read.code(), 0);
    let rows: Value = serde_json::from_str(&rows).unwrap();
    assert_eq!(
        rows["row_count"], 1,
        "the mutation committed before the document failed: {rows}"
    );
}

#[tokio::test]
async fn base_is_refused_where_the_command_has_no_clone_form() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().join("base.omni").to_str().unwrap().to_owned();
    let clone = temp.path().join("clone").to_str().unwrap().to_owned();
    omnigraph::db::Omnigraph::init(&base, "node Person { slug: String @key }")
        .await
        .unwrap();
    let (completion, stdout, stderr) =
        run_cli(&["omnigraph", "optimize", "--target", &clone, "--base", &base]).await;
    assert_ne!(completion.code(), 0);
    assert!(
        format!("{stdout}{stderr}").contains("no clone form"),
        "{stdout}{stderr}"
    );
    assert!(!temp.path().join("clone").exists());
}

/// `--format arrow` writes the result batches of a query run on direct
/// storage. A served target, whose server answers JSON, refuses it from the
/// target's kind alone: before the credential is read (the token's variable
/// is unset) and before any request.
#[tokio::test]
async fn query_format_arrow_refuses_a_served_target_before_credentials_issue_1428() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.yaml"),
        "version: 1\ntargets:\n  prod:\n    kind: server\n    endpoint: https://data.example\n    default_graph: knowledge\n    auth: {provider: token, source: {env: OMNIGRAPH_ISSUE_1428_UNSET_TOKEN}}\n",
    )
    .unwrap();
    for verb_args in [
        vec![
            "-e",
            "query people() { match { $p: Person } return { $p.slug } }",
        ],
        vec!["stored_people"],
    ] {
        let parsed = crate::invocation::parse_from(
            [
                "omnigraph",
                "query",
                "--target",
                "prod",
                "--format",
                "arrow",
            ]
            .into_iter()
            .chain(verb_args.iter().copied()),
        )
        .unwrap();
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let completion = super::execute(
            parsed,
            crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None),
            &mut io::empty(),
            false,
            &mut stdout,
            false,
            &mut stderr,
        )
        .await
        .unwrap();
        let stderr = String::from_utf8(stderr).unwrap();
        assert_eq!(completion.code(), 1, "{verb_args:?}: {stderr}");
        assert!(stdout.is_empty(), "{verb_args:?}");
        assert_eq!(
            stderr,
            "target_kind_unsupported: `--format arrow` writes the result batches of a query \
             run on direct storage; target 'prod' is served, and its server answers JSON: use \
             `--format json` or `--format jsonl`\n",
            "{verb_args:?}"
        );
    }
}

/// Every file under `root` with its length, so a tree can be compared
/// before and after an operation that must not write it.
fn list_tree(root: std::path::PathBuf) -> Vec<(std::path::PathBuf, u64)> {
    let mut out = Vec::new();
    let mut pending = vec![root];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                pending.push(path);
            } else {
                out.push((path, entry.metadata().unwrap().len()));
            }
        }
    }
    out.sort();
    out
}

fn direct_test_target(uri: &str, root: bool) -> crate::targets::ResolvedTarget {
    use crate::targets::*;
    ResolvedTarget::new(
        if root {
            TargetBinding::DirectRoot {
                uri: uri.into(),
                provider: StorageProvider::Local,
                default_graph: None,
            }
        } else {
            TargetBinding::DirectGraph {
                uri: uri.into(),
                provider: StorageProvider::Local,
            }
        },
        TargetProvenance::Inline {
            address: uri.into(),
        },
    )
}
fn local_test_binding(path: &std::path::Path) -> omnigraph::storage::CapturedStorageBinding {
    crate::scope::capture_storage_binding(&direct_test_target(path.to_str().unwrap(), true))
        .unwrap()
}
fn server_test_target(endpoint: &str) -> crate::targets::ResolvedTarget {
    use crate::targets::*;
    ResolvedTarget::new(
        TargetBinding::Server {
            endpoint: endpoint.into(),
            auth: ServerAuth::Anonymous,
            default_graph: None,
        },
        TargetProvenance::Inline {
            address: endpoint.into(),
        },
    )
}

#[tokio::test]
async fn registered_target_refusals_are_machine_readable() {
    let home = tempfile::tempdir().unwrap();
    for args in [
        vec!["login", "--target", "missing"],
        vec!["target", "inspect", "missing"],
        vec!["target", "inspect", "missing", "--resolved"],
    ] {
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let result = super::execute(
            crate::invocation::parse_from(["omnigraph"].into_iter().chain(args).chain(["--json"]))
                .unwrap(),
            crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None),
            &mut io::empty(),
            false,
            &mut stdout,
            false,
            &mut stderr,
        )
        .await
        .unwrap();
        assert_eq!(result.code(), 2);
        let body: Value = serde_json::from_slice(&stdout).unwrap();
        assert_eq!(body["code"], "target_unknown");
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("omnigraph target list")
        );
        assert!(!body.to_string().contains("./missing"));
        assert!(!stderr.contains(&27));
    }
}

#[tokio::test]
async fn profile_status_and_duplicate_registration_are_offline() {
    let home = tempfile::tempdir().unwrap();
    let config = "version: 1\nprofiles:\n  work:\n    api: https://control.example.com\n    organization_id: org_work\n    auth: {provider: omnigraph}\n  robot:\n    api: https://control.example.com\n    organization_id: org_robot\n    auth: {provider: token, source: {env: UNUSED_TOKEN}}\n";
    std::fs::write(home.path().join("config.yaml"), config).unwrap();
    for args in [
        vec!["credentials", "status", "--profile", "work"],
        vec!["credentials", "status", "--profile", "work", "--json"],
        vec!["login", "--create-profile", "work", "--json"],
        vec!["login", "--create-profile", "robot", "--json"],
        vec![
            "login",
            "--create-profile",
            "good",
            "--api",
            "invalid",
            "--json",
        ],
        vec!["login", "--create-profile", "abc!", "--json"],
    ] {
        let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
        let result = super::execute(
            crate::invocation::parse_from(["omnigraph"].into_iter().chain(args.iter().copied()))
                .unwrap(),
            crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None),
            &mut io::empty(),
            false,
            &mut stdout,
            false,
            &mut stderr,
        )
        .await
        .unwrap();
        if args[0] == "login" {
            assert_eq!(result.code(), 2);
            let body = serde_json::from_slice::<Value>(&stdout).unwrap();
            let message = body["error"].as_str().unwrap();
            match args[2] {
                "work" => assert!(message.contains("login --profile work")),
                "robot" => assert!(!message.contains("login --profile")),
                "good" => assert!(message.contains("api")),
                _ => assert!(message.contains("ASCII")),
            }
            assert_eq!(
                body["code"],
                if matches!(args[2], "work" | "robot") {
                    "profile_exists"
                } else {
                    "profile_invalid"
                }
            );
        } else {
            assert_eq!(result.code(), 0);
            if args.contains(&"--json") {
                let body = serde_json::from_slice::<Value>(&stdout).unwrap();
                assert_eq!(body["identity"], "unknown");
                assert_eq!(body["server_validity"], "unverified");
            } else {
                assert!(
                    String::from_utf8(stdout)
                        .unwrap()
                        .contains("Identity unknown")
                );
            }
        }
    }
}
