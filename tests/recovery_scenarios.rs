use oi_kit_commit::kernel::{run_protected_commit, run_unguarded_agent, AuthorizationGrant};
use oi_kit_commit::mock_gitea::{CreateIssueRequest, FaultMode, Issue, MockGiteaServer};
use oi_kit_commit::wal::{IntentPhase, WriteAheadLog};
use std::env;

fn seed() -> Vec<Issue> {
    vec![Issue {
        id: 1,
        title: "Existing baseline issue".to_string(),
        body: "Protected record.".to_string(),
        label: "triage".to_string(),
    }]
}

fn req() -> CreateIssueRequest {
    CreateIssueRequest {
        title: "Synthetic interrupted action".to_string(),
        body: "Created once per approval.".to_string(),
        label: "bug".to_string(),
    }
}

fn grant(key: &str) -> AuthorizationGrant {
    AuthorizationGrant {
        idempotency_key: key.to_string(),
        principal: "test-user".to_string(),
        target_resource: "demo/issues".to_string(),
        create_issue: req(),
        preserve_existing_records: true,
    }
}

#[test]
fn scenario_1_normal_save_verified() {
    let srv = MockGiteaServer::start(seed(), FaultMode::None);
    let wal_path = env::temp_dir().join("oi_kit_commit_t1.jsonl");
    let _ = std::fs::remove_file(&wal_path);
    let wal = WriteAheadLog::open(&wal_path).unwrap();

    let receipt = run_protected_commit(srv.addr(), &wal, &grant("t1"), false);
    assert_eq!(receipt.status, IntentPhase::VerifiedCommit);
    assert_eq!(srv.snapshot_issues().len(), 2);
    assert_eq!(receipt.matched_issue_id, Some(2));
}

#[test]
fn scenario_2_ack_lost_after_save_naive_duplicates_protected_reconciles() {
    // Naive agent creates duplicate on dropped ack
    let naive_srv = MockGiteaServer::start(seed(), FaultMode::DropAckAfterSave);
    let (ok, _) = run_unguarded_agent(naive_srv.addr(), &req());
    assert!(ok);
    let naive_matches = naive_srv
        .snapshot_issues()
        .into_iter()
        .filter(|i| i.title == req().title)
        .count();
    assert_eq!(naive_matches, 2, "unguarded retry should create duplicate");

    // Protected kernel reconciles out-of-band with 0 duplicates
    let prot_srv = MockGiteaServer::start(seed(), FaultMode::DropAckAfterSave);
    let wal_path = env::temp_dir().join("oi_kit_commit_t2.jsonl");
    let _ = std::fs::remove_file(&wal_path);
    let wal = WriteAheadLog::open(&wal_path).unwrap();

    let receipt = run_protected_commit(prot_srv.addr(), &wal, &grant("t2"), false);
    assert_eq!(receipt.status, IntentPhase::ReconciledCommit);
    assert_eq!(prot_srv.write_attempts(), 1, "must not blind-retry");
    let prot_matches = prot_srv
        .snapshot_issues()
        .into_iter()
        .filter(|i| i.title == req().title)
        .count();
    assert_eq!(prot_matches, 1, "exactly one persisted issue");
    assert_eq!(wal.latest_for_key("t2").unwrap().unwrap().phase, IntentPhase::ReconciledCommit);
}

#[test]
fn scenario_3_drop_before_save_detects_absence_and_recovers_cleanly() {
    // Without retry: cleanly reports NotApplied (never false success)
    let srv_no_retry = MockGiteaServer::start(seed(), FaultMode::DropBeforeSave);
    let wal_path = env::temp_dir().join("oi_kit_commit_t3a.jsonl");
    let _ = std::fs::remove_file(&wal_path);
    let wal = WriteAheadLog::open(&wal_path).unwrap();
    let r = run_protected_commit(srv_no_retry.addr(), &wal, &grant("t3a"), false);
    assert_eq!(r.status, IntentPhase::NotApplied);
    assert_eq!(srv_no_retry.snapshot_issues().len(), 1);

    // With bounded retry after proven absence: commits exactly once
    let srv_retry = MockGiteaServer::start(seed(), FaultMode::DropBeforeSave);
    let wal_path_b = env::temp_dir().join("oi_kit_commit_t3b.jsonl");
    let _ = std::fs::remove_file(&wal_path_b);
    let wal_b = WriteAheadLog::open(&wal_path_b).unwrap();
    let r2 = run_protected_commit(srv_retry.addr(), &wal_b, &grant("t3b"), true);
    assert_eq!(r2.status, IntentPhase::VerifiedCommit);
    assert_eq!(srv_retry.snapshot_issues().len(), 2);
}

#[test]
fn scenario_4_collateral_mutation_and_unavailable_readback_fail_closed() {
    // 4a. Unauthorized collateral mutation triggers RefusedFrameViolation
    let srv_mut = MockGiteaServer::start(seed(), FaultMode::CollateralMutation);
    let wal_path_a = env::temp_dir().join("oi_kit_commit_t4a.jsonl");
    let _ = std::fs::remove_file(&wal_path_a);
    let wal_a = WriteAheadLog::open(&wal_path_a).unwrap();
    let ra = run_protected_commit(srv_mut.addr(), &wal_a, &grant("t4a"), false);
    assert_eq!(ra.status, IntentPhase::RefusedFrameViolation);

    // 4b. Unverifiable read-back triggers EscalatedUncertain (never retries blindly or reports success)
    let srv_unavail = MockGiteaServer::start(seed(), FaultMode::ReadBackUnavailable);
    let wal_path_b = env::temp_dir().join("oi_kit_commit_t4b.jsonl");
    let _ = std::fs::remove_file(&wal_path_b);
    let wal_b = WriteAheadLog::open(&wal_path_b).unwrap();
    let rb = run_protected_commit(srv_unavail.addr(), &wal_b, &grant("t4b"), false);
    assert_eq!(rb.status, IntentPhase::EscalatedUncertain);
    assert_eq!(srv_unavail.write_attempts(), 0, "pre-write verification failed closed");
}

#[test]
fn scenario_5_reused_idempotency_key_skips_duplicate_dispatch() {
    let srv = MockGiteaServer::start(seed(), FaultMode::None);
    let wal_path = env::temp_dir().join("oi_kit_commit_t5.jsonl");
    let _ = std::fs::remove_file(&wal_path);
    let wal = WriteAheadLog::open(&wal_path).unwrap();

    let g = grant("t5-same-key");
    let r1 = run_protected_commit(srv.addr(), &wal, &g, false);
    assert_eq!(r1.status, IntentPhase::VerifiedCommit);
    assert_eq!(srv.write_attempts(), 1);

    // Second call with the same grant and WAL must reconcile without sending another POST
    let r2 = run_protected_commit(srv.addr(), &wal, &g, false);
    assert_eq!(r2.status, IntentPhase::ReconciledCommit);
    assert_eq!(srv.write_attempts(), 1, "reused key must not re-dispatch");
    assert_eq!(srv.snapshot_issues().len(), 2);
}

#[test]
fn scenario_6_unwritable_wal_blocks_dispatch() {
    use std::os::unix::fs::PermissionsExt;

    let srv = MockGiteaServer::start(seed(), FaultMode::None);
    let wal_path = env::temp_dir().join("oi_kit_commit_t6_readonly.jsonl");
    let _ = std::fs::remove_file(&wal_path);
    let wal = WriteAheadLog::open(&wal_path).unwrap();
    let mut perms = std::fs::metadata(&wal_path).unwrap().permissions();
    perms.set_mode(0o444);
    std::fs::set_permissions(&wal_path, perms).unwrap();

    let r = run_protected_commit(srv.addr(), &wal, &grant("t6-ro"), false);
    // Restore permissions for cleanup
    let mut perms = std::fs::metadata(&wal_path).unwrap().permissions();
    perms.set_mode(0o644);
    let _ = std::fs::set_permissions(&wal_path, perms);
    let _ = std::fs::remove_file(&wal_path);

    assert_eq!(r.status, IntentPhase::EscalatedUncertain);
    assert_eq!(srv.write_attempts(), 0, "WAL write failure must block dispatch");
}
