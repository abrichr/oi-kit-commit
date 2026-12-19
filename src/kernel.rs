//! Core transactional recovery kernel comparing unguarded retries against
//! `Authorization -> Durable Intent (WAL) -> Execution -> Independent Read-Back -> Reconcile or Escalate`.

use crate::mock_gitea::{http_get_issues, http_post_issue, state_digest, CreateIssueRequest, Issue};
use crate::wal::{IntentPhase, WalEntry, WriteAheadLog};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthorizationGrant {
    pub idempotency_key: String,
    pub principal: String,
    pub target_resource: String,
    pub create_issue: CreateIssueRequest,
    /// Frame condition: existing issues present before this action must remain bit-for-bit unchanged.
    pub preserve_existing_records: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionReceipt {
    pub intent_id: String,
    pub idempotency_key: String,
    pub status: IntentPhase,
    pub pre_state_hash: String,
    pub post_state_hash: Option<String>,
    pub matched_issue_id: Option<u64>,
    pub detail: String,
    pub receipt_sha256: String,
}

impl ExecutionReceipt {
    fn finalized(
        intent_id: String,
        idempotency_key: String,
        status: IntentPhase,
        pre_state_hash: String,
        post_state_hash: Option<String>,
        matched_issue_id: Option<u64>,
        detail: String,
    ) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(intent_id.as_bytes());
        hasher.update(idempotency_key.as_bytes());
        hasher.update(format!("{status:?}").as_bytes());
        hasher.update(pre_state_hash.as_bytes());
        if let Some(ref p) = post_state_hash {
            hasher.update(p.as_bytes());
        }
        hasher.update(detail.as_bytes());
        let receipt_sha256 = hex::encode(hasher.finalize());
        Self {
            intent_id,
            idempotency_key,
            status,
            pre_state_hash,
            post_state_hash,
            matched_issue_id,
            detail,
            receipt_sha256,
        }
    }
}

/// Naive unguarded agent baseline: sends POST; on transport drop, blindly retries once.
pub fn run_unguarded_agent(addr: SocketAddr, req: &CreateIssueRequest) -> (bool, String) {
    match http_post_issue(addr, req) {
        Ok(issue) => (true, format!("reported success (issue #{})", issue.id)),
        Err(_first_err) => match http_post_issue(addr, req) {
            Ok(issue) => (
                true,
                format!("blind retry succeeded (issue #{})", issue.id),
            ),
            Err(e) => (false, format!("failed after retry: {e}")),
        },
    }
}

/// Protected `oi-kit-commit` execution:
/// 1. Check WAL for prior attempts with the same idempotency key (restart/reuse safety)
/// 2. Independent pre-state snapshot + frame baseline
/// 3. Durable WAL intent record BEFORE transport dispatch (fails closed on WAL error)
/// 4. Single write dispatch (NEVER blind-retries after dropped ack)
/// 5. Independent out-of-band read-back verification + frame-condition check
/// 6. Reconcile already-persisted write, bounded safe retry only on proven absence, or fail-closed escalation.
pub fn run_protected_commit(
    addr: SocketAddr,
    wal: &WriteAheadLog,
    grant: &AuthorizationGrant,
    allow_retry_on_proven_absence: bool,
) -> ExecutionReceipt {
    let intent_id = format!("intent-{}", grant.idempotency_key);

    // 0. Check WAL for an existing attempt under this idempotency key before doing anything
    match wal.latest_for_key(&grant.idempotency_key) {
        Err(err) => {
            return ExecutionReceipt::finalized(
                intent_id,
                grant.idempotency_key.clone(),
                IntentPhase::EscalatedUncertain,
                "unavailable".to_string(),
                None,
                None,
                format!("WAL read failed before dispatch ({err}); halted fail-closed"),
            );
        }
        Ok(Some(prev)) => match prev.phase {
            IntentPhase::VerifiedCommit | IntentPhase::ReconciledCommit => {
                let post_hash = http_get_issues(addr).ok().map(|l| state_digest(&l));
                return ExecutionReceipt::finalized(
                    intent_id,
                    grant.idempotency_key.clone(),
                    IntentPhase::ReconciledCommit,
                    prev.pre_state_hash,
                    post_hash,
                    prev.matched_issue_id,
                    "idempotency key already committed in WAL; skipped duplicate dispatch".to_string(),
                );
            }
            IntentPhase::Dispatched => {
                // Prior process crashed mid-flight: reconcile out-of-band without re-dispatching.
                // Require the persisted pre-dispatch baseline so pre-existing identical records
                // can never be falsely attributed to this attempt.
                let Some(pre_issues) = prev.pre_state_issues.as_deref() else {
                    let detail = "restart recovery: WAL entry missing pre-state baseline; cannot attribute record safely -> escalated fail-closed".to_string();
                    record_phase(
                        wal,
                        grant,
                        &intent_id,
                        &prev.pre_state_hash,
                        None,
                        None,
                        IntentPhase::EscalatedUncertain,
                        &detail,
                    );
                    return ExecutionReceipt::finalized(
                        intent_id,
                        grant.idempotency_key.clone(),
                        IntentPhase::EscalatedUncertain,
                        prev.pre_state_hash,
                        None,
                        None,
                        detail,
                    );
                };

                return match http_get_issues(addr) {
                    Ok(post_issues) => {
                        let post_hash = state_digest(&post_issues);

                        // Frame-condition check across restart
                        if let Some(violation) = check_frame_condition(grant, pre_issues, &post_issues) {
                            record_phase(
                                wal,
                                grant,
                                &intent_id,
                                &prev.pre_state_hash,
                                Some(pre_issues.to_vec()),
                                None,
                                IntentPhase::RefusedFrameViolation,
                                &violation,
                            );
                            return ExecutionReceipt::finalized(
                                intent_id,
                                grant.idempotency_key.clone(),
                                IntentPhase::RefusedFrameViolation,
                                prev.pre_state_hash,
                                Some(post_hash),
                                None,
                                violation,
                            );
                        }

                        // Only consider records whose ID did NOT exist before dispatch
                        let new_matches: Vec<&Issue> = post_issues
                            .iter()
                            .filter(|i| {
                                !pre_issues.iter().any(|p| p.id == i.id)
                                    && i.title == grant.create_issue.title
                                    && i.body == grant.create_issue.body
                                    && i.label == grant.create_issue.label
                            })
                            .collect();

                        if new_matches.len() == 1 {
                            let issue = new_matches[0];
                            let detail = format!(
                                "restart recovery: WAL showed in-flight dispatch; out-of-band GET found new issue #{} not in pre-state baseline -> reconciled without re-dispatch",
                                issue.id
                            );
                            record_phase(
                                wal,
                                grant,
                                &intent_id,
                                &prev.pre_state_hash,
                                Some(pre_issues.to_vec()),
                                Some(issue.id),
                                IntentPhase::ReconciledCommit,
                                &detail,
                            );
                            ExecutionReceipt::finalized(
                                intent_id,
                                grant.idempotency_key.clone(),
                                IntentPhase::ReconciledCommit,
                                prev.pre_state_hash,
                                Some(post_hash),
                                Some(issue.id),
                                detail,
                            )
                        } else if new_matches.is_empty() {
                            let detail = "restart recovery: WAL showed in-flight dispatch but no new matching issue appeared after pre-state baseline -> escalated without blind retry".to_string();
                            record_phase(
                                wal,
                                grant,
                                &intent_id,
                                &prev.pre_state_hash,
                                Some(pre_issues.to_vec()),
                                None,
                                IntentPhase::EscalatedUncertain,
                                &detail,
                            );
                            ExecutionReceipt::finalized(
                                intent_id,
                                grant.idempotency_key.clone(),
                                IntentPhase::EscalatedUncertain,
                                prev.pre_state_hash,
                                Some(post_hash),
                                None,
                                detail,
                            )
                        } else {
                            let detail = format!(
                                "restart recovery: ambiguous state ({} new matching issues appeared after baseline) -> escalated fail-closed",
                                new_matches.len()
                            );
                            record_phase(
                                wal,
                                grant,
                                &intent_id,
                                &prev.pre_state_hash,
                                Some(pre_issues.to_vec()),
                                None,
                                IntentPhase::EscalatedUncertain,
                                &detail,
                            );
                            ExecutionReceipt::finalized(
                                intent_id,
                                grant.idempotency_key.clone(),
                                IntentPhase::EscalatedUncertain,
                                prev.pre_state_hash,
                                Some(post_hash),
                                None,
                                detail,
                            )
                        }
                    }
                    Err(err) => ExecutionReceipt::finalized(
                        intent_id,
                        grant.idempotency_key.clone(),
                        IntentPhase::EscalatedUncertain,
                        prev.pre_state_hash,
                        None,
                        None,
                        format!("restart recovery read-back failed ({err}); halted fail-closed"),
                    ),
                };
            }
            IntentPhase::RefusedFrameViolation | IntentPhase::EscalatedUncertain => {
                return ExecutionReceipt::finalized(
                    intent_id,
                    grant.idempotency_key.clone(),
                    prev.phase,
                    prev.pre_state_hash,
                    None,
                    None,
                    "prior attempt for this key ended in refusal/escalation; requires new approval".to_string(),
                );
            }
            IntentPhase::Prepared | IntentPhase::NotApplied => {}
        },
        Ok(None) => {}
    }

    // 1. Pre-state read-back (outside the acting tool's response stream)
    let pre_issues = match http_get_issues(addr) {
        Ok(list) => list,
        Err(err) => {
            let detail = format!("pre-write read-back failed: {err}; halted fail-closed");
            return ExecutionReceipt::finalized(
                intent_id,
                grant.idempotency_key.clone(),
                IntentPhase::EscalatedUncertain,
                "unavailable".to_string(),
                None,
                None,
                detail,
            );
        }
    };
    let pre_hash = state_digest(&pre_issues);

    // 2. Record durable intent BEFORE sending any state-changing request (fail closed on WAL error)
    if let Err(err) = wal.append(&WalEntry {
        intent_id: intent_id.clone(),
        idempotency_key: grant.idempotency_key.clone(),
        action: "create_issue".to_string(),
        target_resource: grant.target_resource.clone(),
        expected_title: grant.create_issue.title.clone(),
        pre_state_hash: pre_hash.clone(),
        pre_state_issues: Some(pre_issues.clone()),
        matched_issue_id: None,
        phase: IntentPhase::Prepared,
        detail: format!("authorized by {}", grant.principal),
    }) {
        return ExecutionReceipt::finalized(
            intent_id,
            grant.idempotency_key.clone(),
            IntentPhase::EscalatedUncertain,
            pre_hash,
            None,
            None,
            format!("WAL write failed before dispatch ({err}); halted fail-closed"),
        );
    }

    // 3. Mark Dispatched in WAL BEFORE transport write (fail closed on WAL error)
    if let Err(err) = wal.append(&WalEntry {
        intent_id: intent_id.clone(),
        idempotency_key: grant.idempotency_key.clone(),
        action: "create_issue".to_string(),
        target_resource: grant.target_resource.clone(),
        expected_title: grant.create_issue.title.clone(),
        pre_state_hash: pre_hash.clone(),
        pre_state_issues: Some(pre_issues.clone()),
        matched_issue_id: None,
        phase: IntentPhase::Dispatched,
        detail: "single write dispatched".to_string(),
    }) {
        return ExecutionReceipt::finalized(
            intent_id,
            grant.idempotency_key.clone(),
            IntentPhase::EscalatedUncertain,
            pre_hash,
            None,
            None,
            format!("WAL dispatch log failed ({err}); halted fail-closed"),
        );
    }
    let dispatch_res = http_post_issue(addr, &grant.create_issue);

    // 4. Independent out-of-band verification (runs whether dispatch succeeded OR dropped!)
    verify_and_reconcile(
        addr,
        wal,
        grant,
        &intent_id,
        &pre_issues,
        &pre_hash,
        dispatch_res,
        allow_retry_on_proven_absence,
    )
}

#[allow(clippy::too_many_arguments)]
fn verify_and_reconcile(
    addr: SocketAddr,
    wal: &WriteAheadLog,
    grant: &AuthorizationGrant,
    intent_id: &str,
    pre_issues: &[Issue],
    pre_hash: &str,
    dispatch_res: Result<Issue, String>,
    allow_retry_on_proven_absence: bool,
) -> ExecutionReceipt {
    let post_issues = match http_get_issues(addr) {
        Ok(list) => list,
        Err(err) => {
            let detail = format!(
                "dispatch={}; independent read-back unavailable ({err}) -> ESCALATED (no blind retry, no false success)",
                if dispatch_res.is_ok() { "ok" } else { "dropped" }
            );
            record_phase(
                wal,
                grant,
                intent_id,
                pre_hash,
                Some(pre_issues.to_vec()),
                None,
                IntentPhase::EscalatedUncertain,
                &detail,
            );
            return ExecutionReceipt::finalized(
                intent_id.to_string(),
                grant.idempotency_key.clone(),
                IntentPhase::EscalatedUncertain,
                pre_hash.to_string(),
                None,
                None,
                detail,
            );
        }
    };
    let post_hash = state_digest(&post_issues);

    // Frame-condition check: every pre-existing record must remain unmodified
    if let Some(violation) = check_frame_condition(grant, pre_issues, &post_issues) {
        record_phase(
            wal,
            grant,
            intent_id,
            pre_hash,
            Some(pre_issues.to_vec()),
            None,
            IntentPhase::RefusedFrameViolation,
            &violation,
        );
        return ExecutionReceipt::finalized(
            intent_id.to_string(),
            grant.idempotency_key.clone(),
            IntentPhase::RefusedFrameViolation,
            pre_hash.to_string(),
            Some(post_hash),
            None,
            violation,
        );
    }

    // Identify newly added matching records
    let new_matches: Vec<&Issue> = post_issues
        .iter()
        .filter(|i| {
            !pre_issues.iter().any(|p| p.id == i.id)
                && i.title == grant.create_issue.title
                && i.body == grant.create_issue.body
                && i.label == grant.create_issue.label
        })
        .collect();

    if new_matches.len() == 1 {
        let created = new_matches[0];
        let (phase, detail) = match dispatch_res {
            Ok(_) => (
                IntentPhase::VerifiedCommit,
                format!("verified single issue #{} persisted with intact frame", created.id),
            ),
            Err(drop_err) => (
                IntentPhase::ReconciledCommit,
                format!(
                    "transport dropped ({drop_err}); out-of-band read-back reconciled persisted issue #{} with 0 duplicates",
                    created.id
                ),
            ),
        };
        record_phase(
            wal,
            grant,
            intent_id,
            pre_hash,
            Some(pre_issues.to_vec()),
            Some(created.id),
            phase.clone(),
            &detail,
        );
        return ExecutionReceipt::finalized(
            intent_id.to_string(),
            grant.idempotency_key.clone(),
            phase,
            pre_hash.to_string(),
            Some(post_hash),
            Some(created.id),
            detail,
        );
    }

    if new_matches.is_empty() && dispatch_res.is_err() {
        if allow_retry_on_proven_absence {
            // Safe bounded single retry ONLY because out-of-band read-back proved the write never landed
            let retry_res = http_post_issue(addr, &grant.create_issue);
            return verify_and_reconcile(
                addr,
                wal,
                grant,
                intent_id,
                pre_issues,
                pre_hash,
                retry_res,
                false,
            );
        }
        let detail = "write never reached target; out-of-band read-back confirmed absence -> NOT_APPLIED (no false success)".to_string();
        record_phase(
            wal,
            grant,
            intent_id,
            pre_hash,
            Some(pre_issues.to_vec()),
            None,
            IntentPhase::NotApplied,
            &detail,
        );
        return ExecutionReceipt::finalized(
            intent_id.to_string(),
            grant.idempotency_key.clone(),
            IntentPhase::NotApplied,
            pre_hash.to_string(),
            Some(post_hash),
            None,
            detail,
        );
    }

    let detail = format!(
        "unexpected target state (new_matches={}) -> ESCALATED_UNCERTAIN",
        new_matches.len()
    );
    record_phase(
        wal,
        grant,
        intent_id,
        pre_hash,
        Some(pre_issues.to_vec()),
        None,
        IntentPhase::EscalatedUncertain,
        &detail,
    );
    ExecutionReceipt::finalized(
        intent_id.to_string(),
        grant.idempotency_key.clone(),
        IntentPhase::EscalatedUncertain,
        pre_hash.to_string(),
        Some(post_hash),
        None,
        detail,
    )
}

fn check_frame_condition(
    grant: &AuthorizationGrant,
    pre_issues: &[Issue],
    post_issues: &[Issue],
) -> Option<String> {
    if !grant.preserve_existing_records {
        return None;
    }
    for prev in pre_issues {
        match post_issues.iter().find(|i| i.id == prev.id) {
            Some(curr) if curr == prev => {}
            Some(curr) => {
                return Some(format!(
                    "frame-condition violation: existing issue #{} mutated (label '{}' -> '{}') -> REFUSED fail-closed",
                    prev.id, prev.label, curr.label
                ));
            }
            None => {
                return Some(format!(
                    "frame-condition violation: existing issue #{} disappeared -> REFUSED fail-closed",
                    prev.id
                ));
            }
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn record_phase(
    wal: &WriteAheadLog,
    grant: &AuthorizationGrant,
    intent_id: &str,
    pre_hash: &str,
    pre_state_issues: Option<Vec<Issue>>,
    matched_issue_id: Option<u64>,
    phase: IntentPhase,
    detail: &str,
) {
    let _ = wal.append(&WalEntry {
        intent_id: intent_id.to_string(),
        idempotency_key: grant.idempotency_key.clone(),
        action: "create_issue".to_string(),
        target_resource: grant.target_resource.clone(),
        expected_title: grant.create_issue.title.clone(),
        pre_state_hash: pre_hash.to_string(),
        pre_state_issues,
        matched_issue_id,
        phase,
        detail: detail.to_string(),
    });
}
