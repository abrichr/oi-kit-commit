//! Genuine OS process-kill (SIGKILL) and restart recovery tests against a surviving HTTP server
//! and persistent on-disk JSONL WAL.
//! Run with `cargo test --test process_crash_recovery`.

use oi_kit_commit::kernel::ExecutionReceipt;
use oi_kit_commit::mock_gitea::{FaultMode, Issue, MockGiteaServer};
use oi_kit_commit::wal::{IntentPhase, WriteAheadLog};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn temp_wal_path(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "oi-sigkill-{tag}-{}-{}.jsonl",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

fn seeded_identical_issue() -> Vec<Issue> {
    vec![Issue {
        id: 1,
        title: "Example".to_string(),
        body: "Same text".to_string(),
        label: "bug".to_string(),
    }]
}

#[test]
fn sigkill_after_server_save_reconciles_new_record_without_duplicate() {
    let (tx, rx) = mpsc::channel();
    let srv = MockGiteaServer::start_with_crash_barrier(
        seeded_identical_issue(),
        FaultMode::DropAckAfterSave,
        tx,
    );
    let wal_path = temp_wal_path("after-save");
    let bin = env!("CARGO_BIN_EXE_oi-kit-commit");

    // Process 1: persists WAL Dispatched, sends POST, server saves issue #2 and holds socket open.
    let mut child1 = Command::new(bin)
        .args([
            "--worker",
            &srv.addr().to_string(),
            wal_path.to_str().unwrap(),
            "sigkill-key-after-save",
            "Example",
            "Same text",
            "bug",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn worker process 1");

    rx.recv_timeout(Duration::from_secs(5))
        .expect("server should save issue #2 and hit crash barrier");

    // Hard-kill Process 1 mid-flight (SIGKILL on Unix) before any HTTP response or WAL completion.
    child1.kill().expect("SIGKILL worker process 1");
    let status1 = child1.wait().expect("wait for killed worker 1");
    assert!(
        !status1.success(),
        "killed child process must not exit cleanly"
    );

    // Verify durable on-disk WAL stopped at Dispatched and server persisted issue #2.
    let wal = WriteAheadLog::open(&wal_path).unwrap();
    assert_eq!(
        wal.latest_for_key("sigkill-key-after-save")
            .unwrap()
            .unwrap()
            .phase,
        IntentPhase::Dispatched
    );
    assert_eq!(srv.write_attempts(), 1);
    assert_eq!(srv.snapshot_issues().len(), 2);

    // Process 2: brand-new OS process restarts using the same surviving server and on-disk WAL.
    let out2 = Command::new(bin)
        .args([
            "--worker",
            &srv.addr().to_string(),
            wal_path.to_str().unwrap(),
            "sigkill-key-after-save",
            "Example",
            "Same text",
            "bug",
        ])
        .output()
        .expect("run restarted worker process 2");
    assert!(
        out2.status.success(),
        "restarted worker failed: {}",
        String::from_utf8_lossy(&out2.stderr)
    );

    let receipt: ExecutionReceipt =
        serde_json::from_slice(&out2.stdout).expect("parse receipt JSON from restarted worker");
    let _ = std::fs::remove_file(&wal_path);

    assert_eq!(
        srv.write_attempts(),
        1,
        "restarted process must never re-submit POST"
    );
    assert_eq!(
        srv.snapshot_issues().len(),
        2,
        "server must still hold only pre-existing #1 and saved #2"
    );
    assert_eq!(receipt.status, IntentPhase::ReconciledCommit);
    assert_eq!(
        receipt.matched_issue_id,
        Some(2),
        "reconciliation must attribute new issue #2, never pre-existing identical #1"
    );
}

#[test]
fn sigkill_before_server_save_escalates_without_crediting_existing_identical_record() {
    let (tx, rx) = mpsc::channel();
    let srv = MockGiteaServer::start_with_crash_barrier(
        seeded_identical_issue(),
        FaultMode::DropBeforeSave,
        tx,
    );
    let wal_path = temp_wal_path("before-save");
    let bin = env!("CARGO_BIN_EXE_oi-kit-commit");

    // Process 1: persists WAL Dispatched, connects to server, which holds BEFORE mutating store.
    let mut child1 = Command::new(bin)
        .args([
            "--worker",
            &srv.addr().to_string(),
            wal_path.to_str().unwrap(),
            "sigkill-key-before-save",
            "Example",
            "Same text",
            "bug",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn worker process 1");

    rx.recv_timeout(Duration::from_secs(5))
        .expect("server should intercept POST before save");

    child1.kill().expect("SIGKILL worker process 1");
    let status1 = child1.wait().expect("wait for killed worker 1");
    assert!(!status1.success());

    let wal = WriteAheadLog::open(&wal_path).unwrap();
    assert_eq!(
        wal.latest_for_key("sigkill-key-before-save")
            .unwrap()
            .unwrap()
            .phase,
        IntentPhase::Dispatched
    );
    assert_eq!(srv.write_attempts(), 1);
    assert_eq!(srv.snapshot_issues().len(), 1);

    // Process 2: brand-new OS process restarts against the same server and WAL.
    let out2 = Command::new(bin)
        .args([
            "--worker",
            &srv.addr().to_string(),
            wal_path.to_str().unwrap(),
            "sigkill-key-before-save",
            "Example",
            "Same text",
            "bug",
        ])
        .output()
        .expect("run restarted worker process 2");
    assert!(
        out2.status.success(),
        "restarted worker failed: {}",
        String::from_utf8_lossy(&out2.stderr)
    );

    let receipt: ExecutionReceipt =
        serde_json::from_slice(&out2.stdout).expect("parse receipt JSON from restarted worker");
    let _ = std::fs::remove_file(&wal_path);

    assert_eq!(
        srv.write_attempts(),
        1,
        "restarted process must not blind-retry"
    );
    assert_eq!(srv.snapshot_issues().len(), 1);
    assert_eq!(receipt.status, IntentPhase::EscalatedUncertain);
    assert_eq!(
        receipt.matched_issue_id, None,
        "must not falsely credit pre-existing identical issue #1"
    );
}
