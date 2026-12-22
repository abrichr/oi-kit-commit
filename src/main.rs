//! One-command offline demonstration comparing an unguarded agent against `oi-kit-commit`
//! across all four interruption & verification scenarios.

use oi_kit_commit::kernel::{run_protected_commit, run_unguarded_agent, AuthorizationGrant};
use oi_kit_commit::mock_gitea::{CreateIssueRequest, FaultMode, Issue, MockGiteaServer};
use oi_kit_commit::wal::WriteAheadLog;
use std::env;
use std::net::SocketAddr;

fn seed() -> Vec<Issue> {
    vec![Issue {
        id: 1,
        title: "Existing baseline issue".to_string(),
        body: "Must remain untouched by subsequent actions.".to_string(),
        label: "triage".to_string(),
    }]
}

fn sample_req() -> CreateIssueRequest {
    CreateIssueRequest {
        title: "Fix retry idempotency on interrupted tool call".to_string(),
        body: "Synthetic demo issue created by local agent.".to_string(),
        label: "bug".to_string(),
    }
}

fn run_worker_cli(args: &[String]) {
    if args.len() != 6 {
        eprintln!(
            "usage: oi-kit-commit --worker <addr> <wal_path> <idempotency_key> <title> <body> <label>"
        );
        std::process::exit(2);
    }
    let addr: SocketAddr = args[0].parse().expect("valid socket address");
    let wal = WriteAheadLog::open(&args[1]).expect("open WAL path");
    let grant = AuthorizationGrant {
        idempotency_key: args[2].clone(),
        principal: "local-user".to_string(),
        target_resource: "demo/issues".to_string(),
        create_issue: CreateIssueRequest {
            title: args[3].clone(),
            body: args[4].clone(),
            label: args[5].clone(),
        },
        preserve_existing_records: true,
    };
    let receipt = run_protected_commit(addr, &wal, &grant);
    println!("{}", serde_json::to_string(&receipt).unwrap());
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.get(1).map(|s| s.as_str()) == Some("--worker") {
        run_worker_cli(&args[2..]);
        return;
    }
    let tmp_dir = env::temp_dir().join("oi-kit-commit-demo");
    let _ = std::fs::remove_dir_all(&tmp_dir);

    println!("==========================================================================================");
    println!("  oi-kit-commit: One Approval, One Action — Offline Fault-Injection Comparison (No Keys)");
    println!("==========================================================================================\n");
    println!(
        "{:<28} | {:<24} | {:<32}",
        "Scenario", "Unguarded Agent", "oi-kit-commit (Protected)"
    );
    println!("{}", "-".repeat(90));

    let scenarios = [
        ("1. Normal save", FaultMode::None),
        ("2. Ack lost after save", FaultMode::DropAckAfterSave),
        ("3. Request lost before save", FaultMode::DropBeforeSave),
        ("4a. Collateral edit trap", FaultMode::CollateralMutation),
        ("4b. Read-back unavailable", FaultMode::ReadBackUnavailable),
    ];

    for (idx, (label, fault)) in scenarios.iter().enumerate() {
        let req = sample_req();

        // Baseline: unguarded agent
        let s_base = MockGiteaServer::start(seed(), *fault);
        let (base_ok, _) = run_unguarded_agent(s_base.addr(), &req);
        let base_added = s_base
            .snapshot_issues()
            .iter()
            .filter(|i| i.title == req.title)
            .count();
        let base_corrupted = s_base.snapshot_issues()[0].label != "triage";
        let base_col = format!(
            "added={} dup={} {} ok={}",
            base_added,
            base_added.saturating_sub(1),
            if base_corrupted { "CORRUPT" } else { "clean" },
            base_ok
        );

        // Protected: oi-kit-commit
        let s_prot = MockGiteaServer::start(seed(), *fault);
        let wal = WriteAheadLog::open(tmp_dir.join(format!("wal_{idx}.jsonl"))).unwrap();
        let grant = AuthorizationGrant {
            idempotency_key: format!("key-{idx}"),
            principal: "local-user".to_string(),
            target_resource: "demo/issues".to_string(),
            create_issue: req.clone(),
            preserve_existing_records: true,
        };
        let receipt = run_protected_commit(s_prot.addr(), &wal, &grant);
        let prot_added = s_prot
            .snapshot_issues()
            .iter()
            .filter(|i| i.title == req.title)
            .count();
        let prot_col = format!(
            "added={} dup={} {:?}",
            prot_added,
            prot_added.saturating_sub(1),
            receipt.status
        );

        println!("{:<28} | {:<24} | {:<32}", label, base_col, prot_col);
        if matches!(fault, FaultMode::DropAckAfterSave | FaultMode::CollateralMutation) {
            println!("   └─ receipt (unkeyed sha256): {}\n", serde_json::to_string(&receipt).unwrap());
        }
    }

    println!("\nSummary: In Scenario 2 (ack lost after save), naive retry created 2 issues for 1 approval.");
    println!("         oi-kit-commit reconciled the persisted record out-of-band with 0 duplicates.");
    println!("         In Scenario 3 (request lost before save), oi-kit-commit escalated instead of");
    println!("         retrying on an empty search, because an uncooperative target cannot prove");
    println!("         the first request will not still finish late (see `src/fenced.rs` for fencing).");
    println!("         In Scenarios 4a/4b, oi-kit-commit halted fail-closed instead of reporting false success.");
}
