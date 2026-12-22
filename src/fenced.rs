//! Cooperating tool interface (`submit`, `lookup`, `close`) and thread-safe local mock tracker.
//!
//! An empty read-back on an uncooperative target cannot prove that an interrupted request will
//! not still finish late. A cooperating tool solves this by serializing `submit` and `close`
//! against a single `ActionId`:
//!
//! - `submit(action)` atomically inserts the issue and binds `ActionId` to the request payload.
//!   Replaying the same `ActionId` with identical arguments returns the original issue.
//!   Reusing the same `ActionId` with different arguments returns `FencedError::PayloadConflict`.
//!   Arriving after `close` returns `FencedError::ActionClosed` and creates 0 issues.
//! - `lookup(action_id)` returns correlated evidence (`Committed(Issue)`, `Closed`, or `Unknown`).
//! - `close(action_id)` atomically returns `Committed(Issue)` if `submit` already won the race,
//!   or permanently marks `ActionId` as `Closed` so any delayed `submit` is rejected.

use crate::mock_gitea::{CreateIssueRequest, Issue};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};

/// Unique identifier binding one user-approved action across retries, crashes, and fences.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ActionId(pub String);

impl ActionId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ActionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Request payload bound to a single `ActionId`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FencedAction {
    pub action_id: ActionId,
    pub issue: CreateIssueRequest,
}

/// Correlated outcome returned by `lookup` and `close`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActionOutcome {
    Committed(Issue),
    Closed,
    Unknown,
}

/// Error returned when a `submit` violates an `ActionId` invariant or arrives after closure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FencedError {
    /// The same `ActionId` was submitted with a different payload than originally committed.
    PayloadConflict { action_id: ActionId },
    /// The `ActionId` was already closed; this late `submit` was fenced out.
    ActionClosed { action_id: ActionId },
}

impl fmt::Display for FencedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FencedError::PayloadConflict { action_id } => {
                write!(f, "action '{action_id}' already committed with different arguments")
            }
            FencedError::ActionClosed { action_id } => {
                write!(f, "action '{action_id}' was already closed; delayed submit rejected")
            }
        }
    }
}

impl std::error::Error for FencedError {}

/// Three-operation cooperating tool interface for crash-safe action recovery.
pub trait CooperatingIssueTool {
    fn submit(&self, action: &FencedAction) -> Result<Issue, FencedError>;
    fn lookup(&self, action_id: &ActionId) -> ActionOutcome;
    fn close(&self, action_id: &ActionId) -> ActionOutcome;
}

#[derive(Debug, Clone)]
enum DecisionRecord {
    Committed {
        payload: CreateIssueRequest,
        issue: Issue,
    },
    Closed,
}

#[derive(Debug)]
struct TrackerState {
    issues: Vec<Issue>,
    next_id: u64,
    decisions: HashMap<ActionId, DecisionRecord>,
}

/// Thread-safe in-memory mock tracker implementing `submit`, `lookup`, and `close`
/// with atomic serialization per `ActionId`.
#[derive(Debug, Clone)]
pub struct FencedIssueTracker {
    state: Arc<Mutex<TrackerState>>,
}

impl FencedIssueTracker {
    pub fn new(seed_issues: Vec<Issue>) -> Self {
        let next_id = seed_issues.iter().map(|i| i.id).max().unwrap_or(0) + 1;
        Self {
            state: Arc::new(Mutex::new(TrackerState {
                issues: seed_issues,
                next_id,
                decisions: HashMap::new(),
            })),
        }
    }

    pub fn snapshot_issues(&self) -> Vec<Issue> {
        self.state.lock().unwrap().issues.clone()
    }

    /// Atomically records the issue and `ActionId` if unseen, replays the original issue if
    /// already committed with identical arguments, rejects mismatched arguments, and rejects
    /// delayed submissions for an already-closed `ActionId`.
    pub fn submit(&self, action: &FencedAction) -> Result<Issue, FencedError> {
        let mut st = self.state.lock().unwrap();
        match st.decisions.get(&action.action_id) {
            Some(DecisionRecord::Committed { payload, issue }) => {
                if payload == &action.issue {
                    Ok(issue.clone())
                } else {
                    Err(FencedError::PayloadConflict {
                        action_id: action.action_id.clone(),
                    })
                }
            }
            Some(DecisionRecord::Closed) => Err(FencedError::ActionClosed {
                action_id: action.action_id.clone(),
            }),
            None => {
                let id = st.next_id;
                st.next_id += 1;
                let created = Issue {
                    id,
                    title: action.issue.title.clone(),
                    body: action.issue.body.clone(),
                    label: action.issue.label.clone(),
                };
                st.issues.push(created.clone());
                st.decisions.insert(
                    action.action_id.clone(),
                    DecisionRecord::Committed {
                        payload: action.issue.clone(),
                        issue: created.clone(),
                    },
                );
                Ok(created)
            }
        }
    }

    /// Returns correlated evidence for `action_id`: `Committed(Issue)`, `Closed`, or `Unknown`.
    pub fn lookup(&self, action_id: &ActionId) -> ActionOutcome {
        let st = self.state.lock().unwrap();
        match st.decisions.get(action_id) {
            Some(DecisionRecord::Committed { issue, .. }) => {
                ActionOutcome::Committed(issue.clone())
            }
            Some(DecisionRecord::Closed) => ActionOutcome::Closed,
            None => ActionOutcome::Unknown,
        }
    }

    /// Atomically returns `Committed(Issue)` if `submit` already won the race, or permanently
    /// marks `action_id` as `Closed` so any delayed `submit` arriving later is rejected.
    pub fn close(&self, action_id: &ActionId) -> ActionOutcome {
        let mut st = self.state.lock().unwrap();
        match st.decisions.get(action_id) {
            Some(DecisionRecord::Committed { issue, .. }) => {
                ActionOutcome::Committed(issue.clone())
            }
            Some(DecisionRecord::Closed) => ActionOutcome::Closed,
            None => {
                st.decisions
                    .insert(action_id.clone(), DecisionRecord::Closed);
                ActionOutcome::Closed
            }
        }
    }
}

impl CooperatingIssueTool for FencedIssueTracker {
    fn submit(&self, action: &FencedAction) -> Result<Issue, FencedError> {
        FencedIssueTracker::submit(self, action)
    }

    fn lookup(&self, action_id: &ActionId) -> ActionOutcome {
        FencedIssueTracker::lookup(self, action_id)
    }

    fn close(&self, action_id: &ActionId) -> ActionOutcome {
        FencedIssueTracker::close(self, action_id)
    }
}
