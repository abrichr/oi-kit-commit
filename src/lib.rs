//! `oi-kit-commit` — One Approval, One Action.
//!
//! Reference implementation of an open, runtime-neutral recovery contract for AI agents
//! performing state-changing actions:
//!
//!   Authorization -> Durable Intent (WAL) -> Execution -> Independent Read-Back -> Reconcile or Escalate
//!
//! Designed to plug cleanly into `oi-kit-agent`'s `Operation` / `set_message_meta` persistence model
//! without adding external runtime dependencies or cloud credentials.

pub mod fenced;
pub mod kernel;
pub mod mock_gitea;
pub mod wal;
