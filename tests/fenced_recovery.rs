//! Integration tests for delayed-save failure handling and the 3-operation cooperating
//! tool interface (`submit`, `lookup`, `close`).
//!
//! Run with `cargo test --test fenced_recovery`.

use oi_kit_commit::fenced::{
    ActionId, ActionOutcome, CooperatingIssueTool, FencedAction, FencedError, FencedIssueTracker,
};
use oi_kit_commit::kernel::{run_protected_commit, AuthorizationGrant};
use oi_kit_commit::mock_gitea::{
    http_get_issues, http_post_issue, CreateIssueRequest, FaultMode, Issue, MockGiteaServer,
};
use oi_kit_commit::wal::{IntentPhase, WriteAheadLog};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_wal_path(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "oi-fenced-{tag}-{}-{}.jsonl",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

fn sample_req() -> CreateIssueRequest {
    CreateIssueRequest {
        title: "Delayed save regression".to_string(),
        body: "Must never create two reports for one approval.".to_string(),
        label: "bug".to_string(),
    }
}

#[test]
fn delayed_save_causes_duplicate_under_naive_readback_retry_but_protected_escalates() {
    let req = sample_req();

    // 1. Naive empty-search-then-retry baseline:
    //    First POST drops while still in flight; GET returns empty list; naive client retries POST;
    //    then the delayed first write finishes -> 2 reports created for 1 approval.
    let naive_srv = MockGiteaServer::start(vec![], FaultMode::DelayedSave);
    assert!(http_post_issue(naive_srv.addr(), &req).is_err());
    assert!(
        http_get_issues(naive_srv.addr()).unwrap().is_empty(),
        "empty search before delayed save commits"
    );
    let retry_issue = http_post_issue(naive_srv.addr(), &req).expect("naive retry succeeds");
    assert_eq!(retry_issue.id, 1);
    let delayed_issue = naive_srv
        .flush_delayed_save()
        .expect("delayed first request finishes late");
    assert_eq!(delayed_issue.id, 2);
    assert_eq!(
        naive_srv.snapshot_issues().len(),
        2,
        "naive empty-search retry + delayed save must produce 2 reports"
    );

    // 2. Updated oi-kit-commit protected kernel:
    //    First POST drops while still in flight; GET returns empty list; kernel returns
    //    EscalatedUncertain (never auto-retries); delayed write finishes -> 1 report, 0 duplicates.
    let prot_srv = MockGiteaServer::start(vec![], FaultMode::DelayedSave);
    let wal_path = temp_wal_path("delayed-save");
    let wal = WriteAheadLog::open(&wal_path).unwrap();
    let grant = AuthorizationGrant {
        idempotency_key: "delayed-save-key-1".to_string(),
        principal: "test-user".to_string(),
        target_resource: "demo/issues".to_string(),
        create_issue: req,
        preserve_existing_records: true,
    };

    let first_receipt = run_protected_commit(prot_srv.addr(), &wal, &grant);
    assert_eq!(first_receipt.status, IntentPhase::EscalatedUncertain);
    assert_eq!(prot_srv.write_attempts(), 1);
    assert!(prot_srv.snapshot_issues().is_empty());

    // Delayed first save finishes on the server.
    let late_commit = prot_srv
        .flush_delayed_save()
        .expect("delayed first write finishes");
    assert_eq!(late_commit.id, 1);

    // Even if invoked again with the same key, the escalated WAL entry prevents a second POST.
    let second_receipt = run_protected_commit(prot_srv.addr(), &wal, &grant);
    let _ = std::fs::remove_file(&wal_path);

    assert_eq!(second_receipt.status, IntentPhase::EscalatedUncertain);
    assert_eq!(prot_srv.write_attempts(), 1, "must not re-dispatch");
    assert_eq!(
        prot_srv.snapshot_issues().len(),
        1,
        "protected escalation leaves 1 report with 0 duplicates"
    );
}

#[test]
fn fenced_submit_before_close_returns_original_report() {
    let tracker = FencedIssueTracker::new(vec![]);
    let action = FencedAction {
        action_id: ActionId::new("act-submit-first"),
        issue: sample_req(),
    };

    assert_eq!(tracker.lookup(&action.action_id), ActionOutcome::Unknown);

    let created = tracker.submit(&action).expect("initial submit succeeds");
    assert_eq!(created.id, 1);

    // Subsequent close sees that submit already won and returns the original report.
    assert_eq!(
        tracker.close(&action.action_id),
        ActionOutcome::Committed(created.clone())
    );
    assert_eq!(
        tracker.lookup(&action.action_id),
        ActionOutcome::Committed(created.clone())
    );

    // Idempotent replay with identical payload returns the same issue without creating a second.
    let replayed = tracker
        .submit(&action)
        .expect("same ActionId + same payload replays original issue");
    assert_eq!(replayed, created);
    assert_eq!(tracker.snapshot_issues().len(), 1);
}

#[test]
fn fenced_close_before_delayed_submit_rejects_late_write() {
    let tracker = FencedIssueTracker::new(vec![]);
    let action = FencedAction {
        action_id: ActionId::new("act-close-first"),
        issue: sample_req(),
    };

    // Client closes the uncertain action before the delayed submit arrives.
    assert_eq!(tracker.close(&action.action_id), ActionOutcome::Closed);

    // Delayed submit arrives late and is permanently fenced out.
    let err = tracker
        .submit(&action)
        .expect_err("delayed submit after close must be rejected");
    assert_eq!(
        err,
        FencedError::ActionClosed {
            action_id: action.action_id.clone()
        }
    );
    assert!(
        tracker.snapshot_issues().is_empty(),
        "fenced close before delayed submit must create 0 reports"
    );
    assert_eq!(tracker.lookup(&action.action_id), ActionOutcome::Closed);
}

#[test]
fn fenced_changed_args_under_same_action_id_rejected() {
    let tracker = FencedIssueTracker::new(vec![]);
    let id = ActionId::new("act-conflict");
    let first = FencedAction {
        action_id: id.clone(),
        issue: sample_req(),
    };
    let created = tracker.submit(&first).expect("first submit succeeds");

    let mutated = FencedAction {
        action_id: id.clone(),
        issue: CreateIssueRequest {
            title: "Different title under same ActionId".to_string(),
            body: first.issue.body.clone(),
            label: first.issue.label.clone(),
        },
    };
    let err = tracker
        .submit(&mutated)
        .expect_err("reusing ActionId with different payload must fail");
    assert_eq!(err, FencedError::PayloadConflict { action_id: id });
    assert_eq!(tracker.snapshot_issues(), vec![created.clone()]);

    // A fresh ActionId with identical payload represents a new user approval and creates its own report.
    let second_approval = FencedAction {
        action_id: ActionId::new("act-intentional-repeat"),
        issue: first.issue,
    };
    let second_issue = tracker
        .submit(&second_approval)
        .expect("fresh ActionId creates a distinct report");
    assert_ne!(second_issue.id, created.id);
    assert_eq!(tracker.snapshot_issues().len(), 2);
}

#[test]
fn fenced_concurrent_submit_and_close_races_agree() {
    let tracker = FencedIssueTracker::new(vec![]);
    let rounds = 50usize;
    let mut committed_count = 0usize;
    let mut closed_count = 0usize;

    for round in 0..rounds {
        let action_id = ActionId::new(format!("race-{round}"));
        let action = FencedAction {
            action_id: action_id.clone(),
            issue: CreateIssueRequest {
                title: format!("Race issue #{round}"),
                body: "Concurrent submit vs close".to_string(),
                label: "bug".to_string(),
            },
        };
        let barrier = Arc::new(Barrier::new(2));
        let before_count = tracker.snapshot_issues().len();

        let t_submit = tracker.clone();
        let b_submit = Arc::clone(&barrier);
        let a_submit = action.clone();
        let submit_handle = thread::spawn(move || {
            b_submit.wait();
            CooperatingIssueTool::submit(&t_submit, &a_submit)
        });

        let t_close = tracker.clone();
        let b_close = Arc::clone(&barrier);
        let id_close = action_id.clone();
        let close_handle = thread::spawn(move || {
            b_close.wait();
            CooperatingIssueTool::close(&t_close, &id_close)
        });

        let submit_res = submit_handle.join().expect("submit thread panicked");
        let close_res = close_handle.join().expect("close thread panicked");
        let after_count = tracker.snapshot_issues().len();
        let lookup_res = tracker.lookup(&action_id);

        match (submit_res, close_res) {
            (Ok(submitted_issue), ActionOutcome::Committed(closed_issue)) => {
                assert_eq!(submitted_issue, closed_issue);
                assert_eq!(lookup_res, ActionOutcome::Committed(submitted_issue.clone()));
                assert_eq!(after_count, before_count + 1);
                // Replaying close or submit continues to agree without adding issues.
                assert_eq!(
                    tracker.close(&action_id),
                    ActionOutcome::Committed(submitted_issue.clone())
                );
                assert_eq!(tracker.submit(&action), Ok(submitted_issue));
                assert_eq!(tracker.snapshot_issues().len(), after_count);
                committed_count += 1;
            }
            (
                Err(FencedError::ActionClosed { action_id: err_id }),
                ActionOutcome::Closed,
            ) => {
                assert_eq!(err_id, action_id);
                assert_eq!(lookup_res, ActionOutcome::Closed);
                assert_eq!(after_count, before_count);
                // Late submit replay remains rejected.
                assert_eq!(
                    tracker.submit(&action),
                    Err(FencedError::ActionClosed {
                        action_id: action_id.clone()
                    })
                );
                assert_eq!(tracker.snapshot_issues().len(), after_count);
                closed_count += 1;
            }
            (other_submit, other_close) => {
                panic!(
                    "round {round} disagreed: submit={other_submit:?}, close={other_close:?}, lookup={lookup_res:?}"
                );
            }
        }
    }

    assert_eq!(committed_count + closed_count, rounds);
    assert_eq!(tracker.snapshot_issues().len(), committed_count);
    let _: Vec<Issue> = tracker.snapshot_issues();
}
