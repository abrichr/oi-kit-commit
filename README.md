# oi-kit-commit

This Rust demo starts a local issue tracker that can close the connection after creating an issue, before sending the HTTP response. On error, one client retries the POST immediately. The other logs intent to a local JSON Lines file first and reads the issue list before deciding whether to retry.

## Run

```sh
cargo run
cargo test
```

Cargo may need network access on the first build to fetch dependencies. The demo and tests use loopback TCP only. Each client gets a fresh in-memory tracker on an OS-assigned port at `127.0.0.1`. No credentials or model are required.

At startup the demo clears `oi-kit-commit-demo` under `std::env::temp_dir()` and writes one JSON Lines log per scenario there.

Excerpt from `cargo run` stdout:

```text
Scenario                     | Unguarded Agent          | oi-kit-commit (Protected)       
------------------------------------------------------------------------------------------
1. Normal save               | added=1 dup=0 clean ok=true | added=1 dup=0 VerifiedCommit    
2. Ack lost after save       | added=2 dup=1 clean ok=true | added=1 dup=0 ReconciledCommit  
```

In row 2 both trackers created the issue on the first POST. The unguarded client sent another POST. The protected client found the new issue with a GET and returned `ReconciledCommit`.

`added` counts issues with the requested title. `dup` counts matches beyond the first. `clean` means the seed issue still has its original label. `ok=true` means the unguarded client received a response it could parse as a successful create, possibly on its second attempt.

## What the client checks

`run_protected_commit` first checks the JSON Lines log for an earlier attempt under the same `idempotency_key`. If the key was already committed, it returns `ReconciledCommit` (preserving `matched_issue_id`) without sending another POST. If a prior entry was left in `Dispatched` (after a crash mid-flight), it reads the issue list and compares against the pre-dispatch baseline snapshot persisted in the WAL: it enforces the frame condition, filters strictly to record IDs that did not exist before dispatch, reconciles only if exactly one new matching record appeared, and escalates fail-closed (`EscalatedUncertain`) if zero or multiple new matches appear or if the WAL lacks a baseline.

For a new key, it reads the issue list before sending the POST and appends `Prepared` and `Dispatched` entries (including the pre-dispatch snapshot) to the log with `sync_all()`. If a log write fails before dispatch, it stops and returns `EscalatedUncertain` without sending a POST. After dispatch, it reads the issue list again. With `preserve_existing_records: true`, each existing issue must still be present and unchanged, and a match requires a new ID with the requested title, body and label.

## Crash and attribution tests

`cargo test` runs 11 tests across three suites:

- `tests/recovery_scenarios.rs` (6 tests): normal save, dropped acknowledgement after save, dropped request before save, collateral mutation and unavailable read-back, reused idempotency key, and read-only WAL failure.
- `tests/reviewer_recovery.rs` (3 tests): verifies that restart recovery never credits an identical pre-existing issue when a request dropped before save or saved a second copy, and escalates fail-closed when two new identical issues appear concurrently.
- `tests/process_crash_recovery.rs` (2 tests): spawns the compiled binary in `--worker` mode against a surviving loopback server, kills the first OS process with `SIGKILL` mid-flight (both after save and before save, with an identical pre-existing issue present), and verifies that a fresh OS process reconciles only the new record or escalates without re-submitting.

In row 3 the server reads the first request and closes the socket before changing the list. The client sees no new match, retries once and returns `VerifiedCommit`. This is the only demo row that enables a retry for the protected client. The tests also run it with retries disabled and expect `NotApplied`.

In row 4a the server creates the issue and mutates the seed issue's label. `RefusedFrameViolation` reports the change after it happened; both changes remain on the server.

In row 4b every GET returns HTTP 503. The pre-write GET fails, so the protected client returns `EscalatedUncertain` before sending a POST.

## Limits

The approval is a Rust struct constructed in `main`. The binary calls two client functions directly. It uses no model or scripted provider. MCP, `oi-kit-agent` and OpenAdapt are outside this prototype.

The tracker handles requests serially. On a real service a write could finish after the GET, or another writer could create an identical issue. The client sends no idempotency key header to the server.

`receipt_sha256` in the JSON output is an unkeyed SHA-256 digest of selected fields, not a cryptographic signature. Anyone who edits the receipt can recompute it.

## License

Dual-licensed under `Apache-2.0 OR MIT` (see `LICENSE` and `LICENSE-MIT`).
