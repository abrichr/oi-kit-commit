//! Append-only JSONL Write-Ahead Log (WAL) for durable action intent across crashes/restarts.

use crate::mock_gitea::Issue;
use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum IntentPhase {
    Prepared,
    Dispatched,
    VerifiedCommit,
    ReconciledCommit,
    /// Reserved for cooperating tools that prove non-execution (e.g. fenced close).
    /// An empty read-back alone never produces `NotApplied`.
    NotApplied,
    RefusedFrameViolation,
    EscalatedUncertain,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalEntry {
    pub intent_id: String,
    pub idempotency_key: String,
    pub action: String,
    pub target_resource: String,
    pub expected_title: String,
    pub pre_state_hash: String,
    /// Pre-dispatch snapshot persisted in the WAL so crash recovery only attributes
    /// newly created records and can enforce frame conditions across process restarts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_state_issues: Option<Vec<Issue>>,
    /// Attributed record ID once a commit is verified or reconciled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_issue_id: Option<u64>,
    pub phase: IntentPhase,
    pub detail: String,
}

pub struct WriteAheadLog {
    path: PathBuf,
}

impl WriteAheadLog {
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self { path })
    }

    pub fn append(&self, entry: &WalEntry) -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        let line = serde_json::to_string(entry)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        writeln!(file, "{line}")?;
        file.sync_all()
    }

    pub fn read_all(&self) -> std::io::Result<Vec<WalEntry>> {
        let file = OpenOptions::new().read(true).open(&self.path)?;
        let reader = BufReader::new(file);
        let mut entries = Vec::new();
        for line in reader.lines() {
            let line = line?;
            if !line.trim().is_empty() {
                let entry: WalEntry = serde_json::from_str(&line)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
                entries.push(entry);
            }
        }
        Ok(entries)
    }

    pub fn latest_for_key(&self, idempotency_key: &str) -> std::io::Result<Option<WalEntry>> {
        let all = self.read_all()?;
        Ok(all
            .into_iter()
            .rev()
            .find(|e| e.idempotency_key == idempotency_key))
    }
}
