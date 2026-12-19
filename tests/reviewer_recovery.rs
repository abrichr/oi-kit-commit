//! Regression checks for identical pre-existing records and crash-recovery attribution.
//! Run with `cargo test --test reviewer_recovery`.

use oi_kit_commit::kernel::{run_protected_commit, AuthorizationGrant};
use oi_kit_commit::mock_gitea::{http_post_issue, CreateIssueRequest, FaultMode, Issue, MockGiteaServer};
use oi_kit_commit::wal::{IntentPhase, WriteAheadLog};
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_test_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "oi-recovery-{tag}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    dir
}

#[test]
fn a_dropped_request_must_not_take_credit_for_an_old_report() {
    check_recovery(FaultMode::DropBeforeSave, None);
}

#[test]
fn a_saved_request_must_not_take_credit_for_an_old_report() {
    check_recovery(FaultMode::DropAckAfterSave, Some(2));
}

#[test]
fn ambiguous_concurrent_identical_reports_escalate_fail_closed() {
    let grant = AuthorizationGrant {
        idempotency_key: "approval-203".to_string(),
        principal: "test-user".to_string(),
        target_resource: "demo/issues".to_string(),
        create_issue: CreateIssueRequest {
            title: "Example".into(),
            body: "Same text".into(),
            label: "bug".into(),
        },
        preserve_existing_records: true,
    };
    let seeded = Issue {
        id: 1,
        title: "Example".into(),
        body: "Same text".into(),
        label: "bug".into(),
    };
    let srv = MockGiteaServer::start(vec![seeded], FaultMode::DropAckAfterSave);
    let dir = temp_test_dir("ambiguous");
    let wal = WriteAheadLog::open(dir.join("full.jsonl")).unwrap();

    // First attempt saves issue #2 and drops the response.
    let first = run_protected_commit(srv.addr(), &wal, &grant, false);
    assert_eq!(first.matched_issue_id, Some(2));

    // Simulate a second concurrent writer filing another identical issue (#3) before restart.
    let concurrent = http_post_issue(srv.addr(), &grant.create_issue).unwrap();
    assert_eq!(concurrent.id, 3);

    // Truncate WAL to Dispatched so restart recovery sees two new matching records (#2 and #3).
    let partial = WriteAheadLog::open(dir.join("restart.jsonl")).unwrap();
    for e in wal.read_all().unwrap() {
        partial.append(&e).unwrap();
        if e.phase == IntentPhase::Dispatched {
            break;
        }
    }

    let restarted = run_protected_commit(srv.addr(), &partial, &grant, false);
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(restarted.status, IntentPhase::EscalatedUncertain);
    assert_eq!(restarted.matched_issue_id, None);
    assert_eq!(srv.write_attempts(), 2, "restart must not issue another write");
}

fn check_recovery(mode: FaultMode, actual_new_id: Option<u64>) {
    let grant = AuthorizationGrant {
        idempotency_key: "approval-202".to_string(),
        principal: "test-user".to_string(),
        target_resource: "demo/issues".to_string(),
        create_issue: CreateIssueRequest {
            title: "Example".into(),
            body: "Same text".into(),
            label: "bug".into(),
        },
        preserve_existing_records: true,
    };
    let seeded = Issue {
        id: 1,
        title: "Example".into(),
        body: "Same text".into(),
        label: "bug".into(),
    };
    let srv = MockGiteaServer::start(vec![seeded], mode);
    let dir = temp_test_dir(&format!("{mode:?}"));
    let wal = WriteAheadLog::open(dir.join("full.jsonl")).unwrap();
    let first = run_protected_commit(srv.addr(), &wal, &grant, false);
    assert_eq!(first.matched_issue_id, actual_new_id);
    let before_restart = srv.snapshot_issues();
    assert_eq!(
        before_restart.len(),
        1 + usize::from(actual_new_id.is_some())
    );

    // Keep the real server state and only the two entries recorded before sending.
    let partial = WriteAheadLog::open(dir.join("restart.jsonl")).unwrap();
    for e in wal.read_all().unwrap() {
        partial.append(&e).unwrap();
        if e.phase == IntentPhase::Dispatched {
            break;
        }
    }
    assert_eq!(
        partial
            .latest_for_key(&grant.idempotency_key)
            .unwrap()
            .unwrap()
            .phase,
        IntentPhase::Dispatched
    );

    let restarted = run_protected_commit(srv.addr(), &partial, &grant, false);
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(
        srv.write_attempts(),
        1,
        "a restart must not submit this request again"
    );
    assert_eq!(srv.snapshot_issues(), before_restart);
    if matches!(
        restarted.status,
        IntentPhase::ReconciledCommit | IntentPhase::VerifiedCommit
    ) {
        assert!(
            actual_new_id.is_some() && restarted.matched_issue_id == actual_new_id,
            "claimed {:?} for report {:?}, actual new report {:?}. Report 1 predates the attempt.",
            restarted.status,
            restarted.matched_issue_id,
            actual_new_id
        );
    } else {
        assert_eq!(restarted.status, IntentPhase::EscalatedUncertain);
        assert_eq!(restarted.matched_issue_id, None);
    }
}
