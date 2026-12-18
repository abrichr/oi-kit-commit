# `oi-kit-commit` — One Approval, One Action

Standalone Apache-2.0 / MIT Rust proof-of-concept demonstrating an open transactional recovery contract for local AI agents performing state-changing actions:

```text
Authorization -> Durable Intent (WAL) -> Single Execution -> Independent Out-of-Band Read-Back -> Reconcile or Escalate
```

Designed to plug into `oi-kit-agent`'s persisted `Operation` / `set_message_meta` model without cloud credentials or proprietary infrastructure.

## One-Command Demo (Zero Credentials, Offline Synthetic Server)

```bash
cargo run
```

Runs an offline synthetic Gitea-style HTTP issue tracker (`127.0.0.1:0`) with deterministic fault injection and compares an unguarded retry baseline against `oi-kit-commit` across four interruption classes:
1. **Normal save:** Single authorized write verified out-of-band (`VerifiedCommit`).
2. **Save succeeds, acknowledgement lost:** Unguarded retry creates **2 duplicate issues** for 1 approval; `oi-kit-commit` blocks blind retry, verifies persisted state out-of-band, and reconciles with **0 duplicates** (`ReconciledCommit`).
3. **Request lost before reaching target:** Out-of-band check proves absence (`NotApplied` or single bounded safe retry—never false success).
4. **Collateral edit or unavailable read-back:** Halts fail-closed (`RefusedFrameViolation` / `EscalatedUncertain`) with a tamper-evident JSON receipt.

## Automated Tests

```bash
cargo test
```
