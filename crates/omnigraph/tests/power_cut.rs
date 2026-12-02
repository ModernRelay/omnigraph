//! Local-filesystem durability: an acknowledged commit on a `file://` root
//! survives a power cut.
//!
//! A power cut loses what the kernel holds and the disk does not: file data
//! no `fsync` has covered, and a directory entry (a created, linked or
//! renamed name) no `fsync` of its directory has covered. Linux only,
//! because the model is an `LD_PRELOAD` shim (`fixtures/power_cut_shim.c`)
//! that follows those calls in a child process and, when the child exits,
//! lists what a cut at that instant would take from under the graph root.
//! The child is this binary, re-executed on the commits below; the shim is
//! compiled with the system `cc`.
//!
//! The shim must first show it can see a loss: `shim_reports_unsynced_write`
//! is the negative control, `shim_reports_nothing_after_sync` the positive.
//!
//! contract: E4

#![cfg(target_os = "linux")]

mod helpers;

use std::path::{Path, PathBuf};
use std::process::Command;

use helpers::*;
use omnigraph::db::Omnigraph;
use omnigraph::loader::LoadMode;

const CHILD: &str = "OMNIGRAPH_POWER_CUT_CHILD";
const CHILD_ROOT: &str = "OMNIGRAPH_POWER_CUT_ROOT";

/// Compile the shim into `dir` and return the library's path.
fn build_shim(dir: &Path) -> PathBuf {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/power_cut_shim.c");
    let library = dir.join("libpowercut.so");
    let status = Command::new("cc")
        .args(["-shared", "-fPIC", "-O1", "-o"])
        .arg(&library)
        .arg(&source)
        .args(["-ldl", "-lpthread"])
        .status()
        .expect("the power-cut shim needs a C compiler (`cc`)");
    assert!(status.success(), "the power-cut shim did not compile");
    library
}

/// Run `command` under the shim and return what a power cut would lose under
/// `root`, one `DATA <path>` or `NAME <path>` per line.
fn losses(shim: &Path, root: &Path, mut command: Command) -> Vec<String> {
    let report = root.with_extension("report");
    let output = command
        .env("LD_PRELOAD", shim)
        .env("POWERCUT_ROOT", root)
        .env("POWERCUT_REPORT", &report)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "the child failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::read_to_string(&report)
        .expect("the shim wrote no report: the child exited without running its destructor")
        .lines()
        .map(str::to_owned)
        .collect()
}

fn dd(target: &Path, fsync: bool) -> Command {
    let mut command = Command::new("dd");
    command
        .args(["if=/etc/hostname", "status=none"])
        .arg(format!("of={}", target.display()));
    if fsync {
        command.arg("conv=fsync");
    }
    command
}

#[test]
fn shim_reports_unsynced_write() {
    let work = tempfile::tempdir().unwrap();
    let shim = build_shim(work.path());
    let root = work.path().join("root");
    std::fs::create_dir(&root).unwrap();
    let lost = losses(&shim, &root, dd(&root.join("f"), false));
    assert_eq!(lost.len(), 2, "{lost:?}");
    assert!(
        lost.iter().any(|line| line.starts_with("DATA ")),
        "{lost:?}"
    );
    assert!(
        lost.iter().any(|line| line.starts_with("NAME ")),
        "{lost:?}"
    );
}

#[test]
fn shim_reports_nothing_after_sync() {
    let work = tempfile::tempdir().unwrap();
    let shim = build_shim(work.path());
    let root = work.path().join("root");
    std::fs::create_dir(&root).unwrap();
    let mut command = Command::new("sh");
    command.arg("-c").arg(format!(
        "dd if=/etc/hostname of={0}/f status=none conv=fsync && sync {0}",
        root.display()
    ));
    let lost = losses(&shim, &root, command);
    assert!(lost.is_empty(), "{lost:?}");
}

/// The commits whose acknowledgement the test is about: graph creation, a
/// load, index build, mutations on `main` and a branch, a merge and a schema
/// change, then a handful of control-plane objects through the storage
/// adapter every local root uses.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "subprocess helper; exercised by acknowledged_local_commits_survive_a_power_cut"]
async fn power_cut_workload_child() {
    if std::env::var(CHILD).is_err() {
        return;
    }
    let root = std::env::var(CHILD_ROOT).unwrap();
    let uri = format!("{root}/graph");
    let db = session(Omnigraph::init(&uri, TEST_SCHEMA).await.unwrap());
    db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
    db.ensure_indices_as(None).await.unwrap();
    db.mutate(
        "main",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Zed")], &[("$age", 40)]),
    )
    .await
    .unwrap();
    db.branch_create("feature").await.unwrap();
    db.mutate(
        "feature",
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Yan")], &[("$age", 41)]),
    )
    .await
    .unwrap();
    db.branch_merge("feature", "main").await.unwrap();

    let storage = omnigraph::storage::storage_for_uri(&root).unwrap();
    storage
        .write_text(&format!("{root}/control/state.json"), "{}")
        .await
        .unwrap();
    assert!(
        storage
            .write_text_if_absent(&format!("{root}/control/claim.json"), "claim")
            .await
            .unwrap()
    );
    storage
        .write_text(&format!("{root}/control/staged.json"), "staged")
        .await
        .unwrap();
    storage
        .rename_text(
            &format!("{root}/control/staged.json"),
            &format!("{root}/control/final.json"),
        )
        .await
        .unwrap();
}

#[test]
fn acknowledged_local_commits_survive_a_power_cut() {
    let work = tempfile::tempdir().unwrap();
    let shim = build_shim(work.path());
    let root = work.path().join("root");
    std::fs::create_dir(&root).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--exact",
            "power_cut_workload_child",
            "--ignored",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env(CHILD_ROOT, &root);
    let lost = losses(&shim, &root, child);
    assert!(
        lost.is_empty(),
        "{} file(s) or name(s) under the graph root were acknowledged without reaching the disk; \
         a power cut loses them:\n  {}",
        lost.len(),
        lost.join("\n  ")
    );
}
