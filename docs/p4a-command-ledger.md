# P4a — Engine command ledger

Isolated SQLite ledger in `veta_engine/ledger.py` (`SQLiteCommandLedger`) plus one
read-only listing route in `veta_engine/api.py`. No production migration, no
Postgres, no `vetaos` database, no deployment; tests use temp files only.

## Schema (shaped for `engine.runs` / `audit.events`)

- `engine_runs`: `run_id` PK, `command_id` UNIQUE NOT NULL, `workspace_id`,
  `protocol_id`, `task_key`, `state` (queued|running|succeeded|failed|cancelled),
  `started_at`, `ended_at`, `receipt_ref`, `receipt_json`, `error_text`,
  `lease_epoch`, `lease_owner`, `lease_expires_at`, `updated_at`.
- `audit_events`: `(run_id, sequence_no)` PK, `epoch`, `event_type`, `state`,
  `recorded_at`, `payload_json`, FK to `engine_runs`.
- `ledger_meta`: `schema_version`, `updated_at` (read snapshot timestamp).

## Semantics

- **Unique `command_id`**: POST `/engine/v1/tasks/submit` accepts optional
  `command_id`. `run_command` opens `BEGIN IMMEDIATE`, inserts with
  `ON CONFLICT(command_id) DO NOTHING`; one winner executes `MockExecutor`,
  concurrent identical submits read the committed run/receipt. Reusing a
  `command_id` for another workspace/command returns HTTP 409
  `CommandIdConflict`.
- **Lease fencing**: `acquire_lease(run_id, owner, expected_epoch)` does a
  conditional `UPDATE ... WHERE lease_epoch = ?`; a stale epoch raises
  `LedgerConflict("Superseded")` with `status_code == 409` and changes nothing
  (UI word `Superseded`).
- **Monotonic sequence**: `append_event(run_id, sequence_no, epoch, ...)` under
  the current lease epoch rejects repeated/stale `sequence_no`
  (`StaleSequence`) and stale epochs (`Superseded`) with `status_code == 409`,
  ledger unchanged. PK `(run_id, sequence_no)` backs it at the DB level.
- **Restore drill**: test backs up the temp SQLite file with `Connection.backup`,
  deletes the ledger, restores, and asserts identical canonical dump sha256.

## GET `/api/ledger/runs`

- Query: `limit` integer 1..200, default 50 (outside range -> 422).
- Auth: same `Depends(verify_session_auth)` as existing read routes (auth.py
  unchanged). A loopback client must send a valid session token header
  (`X-Session-Token: <token>`, `Authorization: Bearer <token>`, or legacy
  `X-Veta-Session: <token>`) **and** `X-Workspace-Id: <workspace>`; the token
  must be active, unexpired, and allowed for that workspace. Seeded tokens in
  `auth.py` are prototype fixtures, not a security boundary.
- Response (matches VetaOS P5a `ledgerContract.ts`):
  ```json
  {
    "state": "live",
    "source": "engine_ledger",
    "fetched_at": "2026-12-16T06:30:00.123Z",
    "runs": [
      {
        "run_id": "run-0123456789ab",
        "command_id": "cmd-...",
        "state": "succeeded",
        "started_at": "2026-12-16T06:30:00.100Z",
        "ended_at": "2026-12-16T06:30:00.120Z",
        "receipt_ref": "run-1a2b3c4d"
      }
    ]
  }
  ```
  Only runs for the authenticated workspace are listed, ordered by `started_at`,
  `run_id`. `fetched_at` is the ledger snapshot `updated_at`, so repeated reads
  are byte-identical until a ledger write occurs. `list_runs` opens file
  databases with `mode=ro` (SQLite rejects writes), so GET cannot change the
  ledger.
