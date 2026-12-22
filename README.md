# oi-kit-commit

This Rust prototype starts a local issue tracker that can drop the connection after saving an issue, drop before saving, or delay a save until after a read-back. On error, an unguarded client retries the POST immediately. The protected client logs intent to a local JSON Lines file first, reads the issue list back against a pre-dispatch baseline, reconciles a persisted write, and escalates fail-closed whenever absence cannot be proven.

Because an empty search on an uncooperative target cannot prove that an in-flight request will not still finish late, the crate also includes a three-operation cooperating tool interface (`submit`, `lookup`, `close`) in `src/fenced.rs` that serializes submission and closure against a single `ActionId`.

## Run

```sh
cargo run
cargo test
```

Cargo may need network access on the first build to fetch dependencies. The demo and tests use loopback TCP or in-memory state only. Each HTTP test gets a fresh in-memory tracker on an OS-assigned port at `127.0.0.1`. No credentials or model are required.

At startup `cargo run` clears `oi-kit-commit-demo` under `std::env::temp_dir()` and writes one JSON Lines log per scenario there.

Excerpt from `cargo run` stdout:

```text
Scenario                     | Unguarded Agent          | oi-kit-commit (Protected)
------------------------------------------------------------------------------------------
1. Normal save               | added=1 dup=0 clean ok=true | added=1 dup=0 VerifiedCommit
2. Ack lost after save       | added=2 dup=1 clean ok=true | added=1 dup=0 ReconciledCommit
3. Request lost before save  | added=1 dup=0 clean ok=true | added=0 dup=0 EscalatedUncertain
```

In row 2 both trackers created the issue on the first POST. The unguarded client sent another POST. The protected client found the new issue with a GET and returned `ReconciledCommit`.

In row 3 the server reads the first request and closes the socket before saving. An empty GET cannot prove the first request will not still finish late on a real service, so the protected client does not auto-retry; it records `EscalatedUncertain` and waits for user intervention or a cooperating tool's `close` fence.

In row 4a the server creates the issue and mutates the seed issue's label. `RefusedFrameViolation` reports the change after it happened; both changes remain on the server.

In row 4b every GET returns HTTP 503. The pre-write GET fails, so the protected client returns `EscalatedUncertain` before sending a POST.

`added` counts issues with the requested title. `dup` counts matches beyond the first. `clean` means the seed issue still has its original label. `ok=true` means the unguarded client received a response it could parse as a successful create, possibly on its second attempt.

## Why read-back alone is not enough (fenced recovery outcomes)

When a write is delayed in transit rather than dropped outright, searching the tracker and retrying on an empty result creates duplicates. Serializing `submit` and `close` on a single `ActionId` resolves both orderings deterministically:

| Case | Outcome | Reports created |
| :--- | :--- | :--- |
| Empty search + retry + delayed save | Naive retry runs before the delayed write finishes | 2 reports |
| Fenced `submit` before `close` | `close` returns `Committed(issue)` with original ID | 1 report |
| Fenced `close` before delayed `submit` | Delayed `submit` is rejected (`ActionClosed`), `lookup` confirms `Closed` | 0 reports |

## What the client checks

`run_protected_commit` first checks the JSON Lines log for an earlier attempt under the same `idempotency_key`. If the key was already committed, it returns `ReconciledCommit` (preserving `matched_issue_id`) without sending another POST. If a prior entry ended in `RefusedFrameViolation` or `EscalatedUncertain`, it stays halted and requires a new approval. If a prior entry was left in `Dispatched` (after a crash mid-flight), it reads the issue list and compares against the pre-dispatch baseline snapshot persisted in the WAL: it enforces the frame condition, filters strictly to record IDs that did not exist before dispatch, reconciles only if exactly one new matching record appeared, and escalates fail-closed (`EscalatedUncertain`) if zero or multiple new matches appear or if the WAL lacks a baseline.

For a new key, it reads the issue list before sending the POST and appends `Prepared` and `Dispatched` entries (including the pre-dispatch snapshot) to the log with `sync_all()`. If a log write fails before dispatch, it stops and returns `EscalatedUncertain` without sending a POST. After dispatch, it reads the issue list again. With `preserve_existing_records: true`, each existing issue must still be present and unchanged, and a match requires a new ID with the requested title, body and label. If dispatch fails and no new match appears, it records `EscalatedUncertain` rather than auto-retrying on an empty lookup.

## Test suites

`cargo test` runs 16 tests across four suites:

- `tests/recovery_scenarios.rs` (6 tests): normal save, dropped acknowledgement after save, dropped request before save (escalates fail-closed with 0 duplicates), collateral mutation and unavailable read-back, reused idempotency key, and read-only WAL failure.
- `tests/reviewer_recovery.rs` (3 tests): verifies that restart recovery never credits an identical pre-existing issue when a request dropped before save or saved a second copy, and escalates fail-closed when two new identical issues appear concurrently.
- `tests/process_crash_recovery.rs` (2 tests): spawns the compiled binary in `--worker` mode against a surviving loopback server, kills the first OS process with `SIGKILL` mid-flight (both after save and before save, with an identical pre-existing issue present), and verifies that a fresh OS process reconciles only the new record or escalates without re-submitting.
- `tests/fenced_recovery.rs` (5 tests): delayed-save regression (empty-search retry produces 2 reports while protected `oi-kit-commit` escalates with 1 report and 0 duplicates), fenced `submit` before `close` (1 report), fenced `close` before delayed `submit` (0 reports), changed arguments under the same `ActionId` rejected (`PayloadConflict`) plus fresh `ActionId` repeat, and 50 concurrent `submit` vs `close` thread races verifying zero disagreement.

## Limits

- The approval is a Rust struct constructed in `main` or tests. The binary calls client functions directly and uses no model or scripted provider. MCP, `oi-kit-agent`, `goose`, and OpenAdapt are outside this prototype.
- Multi-worker WAL locking (single-owner claim across concurrent processes) and SQLite persistence are Milestone 1 work; the current prototype uses an unlocked JSON Lines file.
- The fenced tracker in `src/fenced.rs` is a local thread-safe in-memory model of the `submit` / `lookup` / `close` contract, not a durable HTTP or MCP server yet.
- The HTTP mock tracker handles requests serially, and the HTTP client sends no idempotency key header. On an uncooperative real service without fencing, another writer could still create an identical issue during an interrupted call.
- `receipt_sha256` in the JSON output is an unkeyed SHA-256 digest of selected fields, not a cryptographic signature. Anyone who edits the receipt can recompute it.

## License

Dual-licensed under `Apache-2.0 OR MIT` (see `LICENSE` and `LICENSE-MIT`).
