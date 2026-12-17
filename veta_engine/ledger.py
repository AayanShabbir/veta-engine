import json
import math
import os
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.request import pathname2url

from veta_engine.protocol import PreExecutionValidationError, ProtocolValidationError


RUN_STATES = ("queued", "running", "succeeded", "failed", "cancelled")
MAX_LIST_LIMIT = 200


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def content_approval_key(workspace_id: str, content_sha256: str) -> str:
    """Approval-store key for a command-less content approval: workspace + digest."""
    return f"content:{workspace_id}:{content_sha256}"


def approval_ttl_from_env() -> float:
    """Parse VETA_APPROVAL_TTL_S: finite seconds > 0, else refuse configuration."""
    raw = os.getenv("VETA_APPROVAL_TTL_S", "900")
    try:
        ttl_s = float(raw)
    except ValueError as exc:
        raise ProtocolValidationError(
            f"VETA_APPROVAL_TTL_S must be a finite number > 0, got {raw!r}"
        ) from exc
    if not math.isfinite(ttl_s) or ttl_s <= 0:
        raise ProtocolValidationError(
            f"VETA_APPROVAL_TTL_S must be a finite number > 0, got {raw!r}"
        )
    return ttl_s


class LedgerConflict(Exception):
    """Fencing/sequence rejection. status_code is the HTTP status a route must return."""

    def __init__(self, code: str, detail: str, status_code: int = 409):
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail
        self.status_code = status_code


class SQLiteCommandLedger:
    """Isolated SQLite command ledger shaped for engine.runs / audit.events.

    Correctness under concurrency comes from the database: UNIQUE command_id,
    BEGIN IMMEDIATE transactions, and conditional UPDATE fencing on lease_epoch.
    """

    SCHEMA_VERSION = 1

    def __init__(self, db_path: str = ":memory:", clock: Optional[Callable[[], float]] = None):
        approval_ttl_from_env()  # fail closed at startup on invalid config
        self.db_path = db_path
        self.clock = clock or time.time
        self._lock = threading.RLock()
        self._shared_conn: Optional[sqlite3.Connection] = None
        self.write_count = 0
        if self.db_path == ":memory:" or "mode=memory" in self.db_path:
            self._shared_conn = self._connect(self.db_path)
        self._init_db()

    def _connect(self, path: str) -> sqlite3.Connection:
        conn = sqlite3.connect(path, timeout=30.0, check_same_thread=False, isolation_level=None)
        conn.execute("PRAGMA foreign_keys = ON;")
        if path != ":memory:" and "mode=memory" not in path:
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
        conn.row_factory = sqlite3.Row
        return conn

    def _get_connection(self) -> sqlite3.Connection:
        if self._shared_conn is not None:
            return self._shared_conn
        return self._connect(self.db_path)

    def _read_connection(self) -> sqlite3.Connection:
        if self._shared_conn is not None:
            return self._shared_conn
        uri = "file:" + pathname2url(os.path.abspath(self.db_path)) + "?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=30.0)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        lock = self._shared_conn is not None
        if lock:
            self._lock.acquire()
        conn = self._get_connection()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS engine_runs (
                    run_id TEXT PRIMARY KEY,
                    command_id TEXT NOT NULL UNIQUE,
                    workspace_id TEXT NOT NULL,
                    protocol_id TEXT,
                    task_key TEXT,
                    state TEXT NOT NULL CHECK (state IN ('queued','running','succeeded','failed','cancelled','unknown')),
                    started_at TEXT NOT NULL,
                    ended_at TEXT,
                    receipt_ref TEXT,
                    receipt_json TEXT,
                    error_text TEXT,
                    lease_epoch INTEGER NOT NULL DEFAULT 0,
                    lease_owner TEXT,
                    lease_expires_at TEXT,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS audit_events (
                    run_id TEXT NOT NULL,
                    sequence_no INTEGER NOT NULL,
                    epoch INTEGER NOT NULL,
                    event_type TEXT NOT NULL,
                    state TEXT,
                    recorded_at TEXT NOT NULL,
                    payload_json TEXT,
                    PRIMARY KEY (run_id, sequence_no),
                    FOREIGN KEY (run_id) REFERENCES engine_runs(run_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS ledger_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS command_approvals (
                    command_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    content_sha256 TEXT NOT NULL,
                    approved_by TEXT NOT NULL,
                    approved_at REAL NOT NULL,
                    expires_at REAL NOT NULL,
                    consumed_at REAL
                );

                CREATE INDEX IF NOT EXISTS idx_engine_runs_workspace_started
                    ON engine_runs(workspace_id, started_at);
                CREATE INDEX IF NOT EXISTS idx_audit_events_run_seq
                    ON audit_events(run_id, sequence_no);
                """
            )
            now = utc_now()
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "INSERT OR IGNORE INTO ledger_meta (key, value) VALUES ('schema_version', ?);",
                (str(self.SCHEMA_VERSION),),
            )
            conn.execute(
                "INSERT OR IGNORE INTO ledger_meta (key, value) VALUES ('updated_at', ?);",
                (now,),
            )
            conn.execute("COMMIT;")
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        finally:
            if self._shared_conn is None:
                conn.close()
            if lock:
                self._lock.release()

    @staticmethod
    def _touch(conn: sqlite3.Connection, ts: str):
        conn.execute(
            "INSERT INTO ledger_meta (key, value) VALUES ('updated_at', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value;",
            (ts,),
        )

    @staticmethod
    def _run_row(row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "run_id": row["run_id"],
            "command_id": row["command_id"],
            "workspace_id": row["workspace_id"],
            "protocol_id": row["protocol_id"],
            "task_key": row["task_key"],
            "state": row["state"],
            "started_at": row["started_at"],
            "ended_at": row["ended_at"],
            "receipt_ref": row["receipt_ref"],
            "error_text": row["error_text"],
            "lease_epoch": row["lease_epoch"],
        }

    def approve_command(
        self,
        command_id: str,
        content_sha256: str,
        approver: str,
        workspace_id: str,
        ttl_s: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Record a single-use approval binding command_id to exact content bytes."""
        if not isinstance(command_id, str) or not command_id.strip():
            raise ProtocolValidationError("command_id must be a non-blank string")
        if not isinstance(content_sha256, str) or not content_sha256.strip():
            raise ProtocolValidationError("content_sha256 must be a non-blank string")
        if not approver or not workspace_id:
            raise ProtocolValidationError("approver and workspace_id are required")
        if ttl_s is None:
            ttl_s = approval_ttl_from_env()
        if not math.isfinite(ttl_s) or ttl_s <= 0:
            raise ProtocolValidationError("approval TTL must be a finite number > 0")
        now = self.clock()
        expires_at = now + ttl_s
        use_lock = self._shared_conn is not None
        if use_lock:
            self._lock.acquire()
        conn = self._get_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            existing = conn.execute(
                "SELECT workspace_id FROM command_approvals WHERE command_id = ?;",
                (command_id,),
            ).fetchone()
            if existing is not None and existing["workspace_id"] != workspace_id:
                raise LedgerConflict(
                    "approval_not_found",
                    f"command_id '{command_id}' approval belongs to another workspace",
                    status_code=404,
                )
            conn.execute(
                """
                INSERT INTO command_approvals (
                    command_id, workspace_id, content_sha256, approved_by,
                    approved_at, expires_at, consumed_at
                ) VALUES (?, ?, ?, ?, ?, ?, NULL)
                ON CONFLICT(command_id) DO UPDATE SET
                    workspace_id = excluded.workspace_id,
                    content_sha256 = excluded.content_sha256,
                    approved_by = excluded.approved_by,
                    approved_at = excluded.approved_at,
                    expires_at = excluded.expires_at,
                    consumed_at = NULL;
                """,
                (command_id, workspace_id, content_sha256, approver, now, expires_at),
            )
            self._touch(conn, utc_now())
            conn.execute("COMMIT;")
            self.write_count += 1
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        finally:
            if self._shared_conn is None:
                conn.close()
            if use_lock:
                self._lock.release()
        return {
            "command_id": command_id,
            "content_sha256": content_sha256,
            "approved_by": approver,
            "approved_at": now,
            "expires_at": expires_at,
        }

    @staticmethod
    def _consume_approval(
        conn: sqlite3.Connection,
        command_id: str,
        workspace_id: str,
        content_sha256: str,
        now: float,
    ) -> None:
        row = conn.execute(
            "SELECT workspace_id, content_sha256, expires_at, consumed_at FROM command_approvals WHERE command_id = ?;",
            (command_id,),
        ).fetchone()
        if row is None or row["workspace_id"] != workspace_id or row["consumed_at"] is not None:
            raise LedgerConflict(
                "approval_missing",
                f"no live approval for command_id '{command_id}'",
                status_code=400,
            )
        if row["expires_at"] <= now:
            raise LedgerConflict(
                "approval_expired",
                f"approval for command_id '{command_id}' expired at {row['expires_at']}",
                status_code=400,
            )
        if row["content_sha256"] != content_sha256:
            raise LedgerConflict(
                "approval_content_mismatch",
                f"approved content digest differs from executed content for command_id '{command_id}'",
                status_code=400,
            )
        cur = conn.execute(
            "UPDATE command_approvals SET consumed_at = ? WHERE command_id = ? AND consumed_at IS NULL;",
            (now, command_id),
        )
        if cur.rowcount != 1:
            raise LedgerConflict(
                "approval_missing",
                f"approval for command_id '{command_id}' was already consumed",
                status_code=400,
            )

    @staticmethod
    def _restore_approval(conn: sqlite3.Connection, command_id: str, workspace_id: str) -> None:
        conn.execute(
            "UPDATE command_approvals SET consumed_at = NULL WHERE command_id = ? AND workspace_id = ? AND consumed_at IS NOT NULL;",
            (command_id, workspace_id),
        )

    def claim_content_approval(self, workspace_id: str, content_sha256: str) -> None:
        """Consume the single-use content approval keyed by workspace and digest."""
        key = content_approval_key(workspace_id, content_sha256)
        use_lock = self._shared_conn is not None
        if use_lock:
            self._lock.acquire()
        conn = self._get_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            self._consume_approval(conn, key, workspace_id, content_sha256, self.clock())
            self._touch(conn, utc_now())
            conn.execute("COMMIT;")
            self.write_count += 1
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        finally:
            if self._shared_conn is None:
                conn.close()
            if use_lock:
                self._lock.release()

    def restore_content_approval(self, workspace_id: str, content_sha256: str) -> None:
        """Return a consumed content approval after a pre-executor rejection."""
        key = content_approval_key(workspace_id, content_sha256)
        use_lock = self._shared_conn is not None
        if use_lock:
            self._lock.acquire()
        conn = self._get_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            self._restore_approval(conn, key, workspace_id)
            conn.execute("COMMIT;")
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        finally:
            if self._shared_conn is None:
                conn.close()
            if use_lock:
                self._lock.release()

    def run_command(
        self,
        command_id: str,
        workspace_id: str,
        execute_fn: Callable[[str], Dict[str, Any]],
        *,
        content_sha256: str,
        protocol_id: Optional[str] = None,
        task_key: Optional[str] = None,
    ) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]], bool]:
        """Idempotently record and execute one command.

        BEGIN IMMEDIATE serializes writers; UNIQUE(command_id) picks one winner and
        a loser reads the committed run. The 'running' claim is committed before
        execute_fn runs and the single-use approval is consumed in the claim
        transaction, so a crash or executor exception never releases the claim.
        """
        if not isinstance(command_id, str) or not command_id.strip():
            raise ValueError("command_id must be a non-blank string")
        if not isinstance(content_sha256, str) or not content_sha256.strip():
            raise ValueError("content_sha256 must be a non-blank string")
        use_lock = self._shared_conn is not None
        if use_lock:
            self._lock.acquire()
        try:
            conn = self._get_connection()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                now = utc_now()
                run_id = f"run-{uuid.uuid4().hex[:12]}"
                cur = conn.execute(
                    """
                    INSERT INTO engine_runs (
                        run_id, command_id, workspace_id, protocol_id, task_key,
                        state, started_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, 'running', ?, ?)
                    ON CONFLICT(command_id) DO NOTHING;
                    """,
                    (run_id, command_id, workspace_id, protocol_id, task_key, now, now),
                )
                if cur.rowcount != 1:
                    row = conn.execute(
                        "SELECT * FROM engine_runs WHERE command_id = ?;", (command_id,)
                    ).fetchone()
                    if row["workspace_id"] != workspace_id:
                        conn.execute("ROLLBACK;")
                        raise LedgerConflict(
                            "CommandIdConflict",
                            f"command_id '{command_id}' is already bound to another workspace",
                        )
                    if row["state"] == "cancelled":
                        conn.execute("COMMIT;")
                        return self._run_row(row), None, False
                    if row["protocol_id"] != protocol_id or row["task_key"] != task_key:
                        conn.execute("ROLLBACK;")
                        raise LedgerConflict(
                            "CommandIdConflict",
                            f"command_id '{command_id}' is already bound to a different command",
                        )
                    if row["state"] == "unknown":
                        conn.execute("COMMIT;")
                        return self._run_row(row), None, False
                    approval = conn.execute(
                        "SELECT content_sha256 FROM command_approvals WHERE command_id = ?;",
                        (command_id,),
                    ).fetchone()
                    if approval is not None and approval["content_sha256"] != content_sha256:
                        conn.execute("ROLLBACK;")
                        raise LedgerConflict(
                            "approval_content_mismatch",
                            f"approved content digest differs from executed content for command_id '{command_id}'",
                            status_code=400,
                        )
                    if row["state"] == "running" and row["receipt_json"] is None:
                        conn.execute("ROLLBACK;")
                        deadline = time.monotonic() + 5.0
                        while time.monotonic() < deadline:
                            time.sleep(0.01)
                            poll_conn = self._read_connection()
                            try:
                                row = poll_conn.execute(
                                    "SELECT * FROM engine_runs WHERE command_id = ?;", (command_id,)
                                ).fetchone()
                            finally:
                                if self._shared_conn is None:
                                    poll_conn.close()
                            if row is None or row["state"] != "running" or row["receipt_json"]:
                                break
                        if row is None:
                            raise LedgerConflict(
                                "RunNotFound",
                                f"command_id '{command_id}' was released before it recorded an outcome",
                                status_code=409,
                            )
                        receipt = json.loads(row["receipt_json"]) if row["receipt_json"] else None
                        return self._run_row(row), receipt, False
                    receipt = json.loads(row["receipt_json"]) if row["receipt_json"] else None
                    conn.execute("COMMIT;")
                    return self._run_row(row), receipt, False
                try:
                    self._consume_approval(
                        conn, command_id, workspace_id, content_sha256, self.clock()
                    )
                except Exception:
                    conn.execute("ROLLBACK;")
                    raise
                conn.execute("COMMIT;")
            except LedgerConflict:
                raise
            except Exception:
                try:
                    conn.execute("ROLLBACK;")
                except Exception:
                    pass
                raise
            finally:
                if self._shared_conn is None:
                    conn.close()

            try:
                receipt = execute_fn(run_id)
            except PreExecutionValidationError:
                # Pre-executor rejection: nothing ran, release the claim and the approval.
                conn = self._get_connection()
                try:
                    conn.execute("BEGIN IMMEDIATE;")
                    cur = conn.execute(
                        "DELETE FROM engine_runs WHERE run_id = ? AND lease_epoch = 0 AND state = 'running';",
                        (run_id,),
                    )
                    if cur.rowcount == 1:
                        self._restore_approval(conn, command_id, workspace_id)
                    conn.execute("COMMIT;")
                except Exception:
                    try:
                        conn.execute("ROLLBACK;")
                    except Exception:
                        pass
                    raise
                finally:
                    if self._shared_conn is None:
                        conn.close()
                raise
            except Exception as exc:
                ended = utc_now()
                conn = self._get_connection()
                try:
                    conn.execute("BEGIN IMMEDIATE;")
                    conn.execute(
                        "UPDATE engine_runs SET state='failed', ended_at=?, error_text=?, updated_at=? "
                        "WHERE run_id=? AND lease_epoch = 0 AND state = 'running';",
                        (ended, str(exc), ended, run_id),
                    )
                    self._touch(conn, ended)
                    conn.execute("COMMIT;")
                    self.write_count += 1
                except Exception:
                    try:
                        conn.execute("ROLLBACK;")
                    except Exception:
                        pass
                    raise
                finally:
                    if self._shared_conn is None:
                        conn.close()
                raise
            ended = utc_now()
            state = "succeeded" if receipt.get("status") == "succeeded" else "failed"
            receipt_ref = receipt.get("run_id") if isinstance(receipt.get("run_id"), str) else None
            conn = self._get_connection()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                cur = conn.execute(
                    "UPDATE engine_runs SET state=?, ended_at=?, receipt_ref=?, receipt_json=?, updated_at=? "
                    "WHERE run_id=? AND lease_epoch = 0 AND state = 'running';",
                    (state, ended, receipt_ref, json.dumps(receipt, sort_keys=True), ended, run_id),
                )
                if cur.rowcount == 1:
                    self._touch(conn, ended)
                    conn.execute("COMMIT;")
                    self.write_count += 1
                    row = conn.execute(
                        "SELECT * FROM engine_runs WHERE run_id = ?;", (run_id,)
                    ).fetchone()
                    return self._run_row(row), receipt, True
                conn.execute("ROLLBACK;")
                row = conn.execute(
                    "SELECT * FROM engine_runs WHERE run_id = ?;", (run_id,)
                ).fetchone()
                stored_receipt = json.loads(row["receipt_json"]) if row["receipt_json"] else None
                return self._run_row(row), stored_receipt, True
            except Exception:
                try:
                    conn.execute("ROLLBACK;")
                except Exception:
                    pass
                raise
            finally:
                if self._shared_conn is None:
                    conn.close()
        finally:
            if use_lock:
                self._lock.release()

    def cancel_command(self, command_id: str, workspace_id: str) -> Dict[str, Any]:
        """Cancel a command: record it cancelled before claim, or fence the live
        claim (lease_epoch + 1) so a stale outcome write is rejected."""
        if not isinstance(command_id, str) or not command_id.strip():
            raise ValueError("command_id must be a non-blank string")
        use_lock = self._shared_conn is not None
        if use_lock:
            self._lock.acquire()
        conn = self._get_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            now = utc_now()
            row = conn.execute(
                "SELECT * FROM engine_runs WHERE command_id = ?;", (command_id,)
            ).fetchone()
            if row is None:
                run_id = f"run-{uuid.uuid4().hex[:12]}"
                cur = conn.execute(
                    """
                    INSERT INTO engine_runs (
                        run_id, command_id, workspace_id, state, started_at, ended_at, updated_at
                    ) VALUES (?, ?, ?, 'cancelled', ?, ?, ?)
                    ON CONFLICT(command_id) DO NOTHING;
                    """,
                    (run_id, command_id, workspace_id, now, now, now),
                )
                if cur.rowcount == 1:
                    self._touch(conn, now)
                    conn.execute("COMMIT;")
                    self.write_count += 1
                    row = conn.execute(
                        "SELECT * FROM engine_runs WHERE run_id = ?;", (run_id,)
                    ).fetchone()
                    return self._run_row(row)
                row = conn.execute(
                    "SELECT * FROM engine_runs WHERE command_id = ?;", (command_id,)
                ).fetchone()
            if row["workspace_id"] != workspace_id:
                conn.execute("ROLLBACK;")
                raise LedgerConflict(
                    "CommandIdConflict",
                    f"command_id '{command_id}' is already bound to another workspace",
                )
            if row["state"] == "cancelled":
                conn.execute("COMMIT;")
                return self._run_row(row)
            if row["state"] not in ("queued", "running"):
                conn.execute("ROLLBACK;")
                raise LedgerConflict(
                    "CommandNotCancellable",
                    f"command '{command_id}' is already in terminal state '{row['state']}'",
                )
            cur = conn.execute(
                "UPDATE engine_runs SET state = 'cancelled', lease_epoch = lease_epoch + 1, "
                "ended_at = ?, updated_at = ? WHERE command_id = ? AND state IN ('queued','running');",
                (now, now, command_id),
            )
            if cur.rowcount == 0:
                conn.execute("ROLLBACK;")
                raise LedgerConflict(
                    "CommandNotCancellable",
                    f"command '{command_id}' could not be cancelled",
                )
            self._touch(conn, now)
            conn.execute("COMMIT;")
            self.write_count += 1
            row = conn.execute(
                "SELECT * FROM engine_runs WHERE command_id = ?;", (command_id,)
            ).fetchone()
            return self._run_row(row)
        except LedgerConflict:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        finally:
            if self._shared_conn is None:
                conn.close()
            if use_lock:
                self._lock.release()

    def rehydrate(self) -> Dict[str, int]:
        """Startup recovery: running runs without an outcome become unknown."""
        use_lock = self._shared_conn is not None
        if use_lock:
            self._lock.acquire()
        conn = self._get_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            now = utc_now()
            conn.execute(
                "UPDATE engine_runs SET state = 'unknown', lease_epoch = lease_epoch + 1, "
                "updated_at = ? WHERE state = 'running';",
                (now,),
            )
            rows = conn.execute(
                "SELECT state, COUNT(*) AS n FROM engine_runs GROUP BY state;"
            ).fetchall()
            conn.execute("COMMIT;")
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        finally:
            if self._shared_conn is None:
                conn.close()
            if use_lock:
                self._lock.release()
        counts = {row["state"]: row["n"] for row in rows}
        return {
            "pending": counts.get("queued", 0),
            "unknown": counts.get("unknown", 0),
            "terminal": counts.get("succeeded", 0) + counts.get("failed", 0) + counts.get("cancelled", 0),
        }

    def acquire_lease(
        self,
        run_id: str,
        owner: str,
        expected_epoch: int,
        lease_expires_at: Optional[str] = None,
    ) -> int:
        """Fence a lease on the run; a stale expected_epoch raises 409 Superseded."""
        use_lock = self._shared_conn is not None
        if use_lock:
            self._lock.acquire()
        conn = self._get_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            now = utc_now()
            cur = conn.execute(
                """
                UPDATE engine_runs
                   SET lease_epoch = lease_epoch + 1, lease_owner = ?, lease_expires_at = ?, updated_at = ?
                 WHERE run_id = ? AND lease_epoch = ?;
                """,
                (owner, lease_expires_at or now, now, run_id, expected_epoch),
            )
            if cur.rowcount == 0:
                row = conn.execute("SELECT lease_epoch FROM engine_runs WHERE run_id = ?;", (run_id,)).fetchone()
                conn.execute("ROLLBACK;")
                if row is None:
                    raise LedgerConflict("RunNotFound", f"run '{run_id}' not found", status_code=404)
                raise LedgerConflict(
                    "Superseded",
                    f"lease epoch {expected_epoch} is stale; current epoch is {row['lease_epoch']}",
                )
            self._touch(conn, now)
            conn.execute("COMMIT;")
            self.write_count += 1
            return expected_epoch + 1
        except LedgerConflict:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        finally:
            if self._shared_conn is None:
                conn.close()
            if use_lock:
                self._lock.release()

    def append_event(
        self,
        run_id: str,
        sequence_no: int,
        epoch: int,
        event_type: str,
        state: Optional[str] = None,
        payload: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Append a per-run monotonically sequenced event under the current lease epoch."""
        if not isinstance(sequence_no, int) or sequence_no < 1:
            raise ValueError("sequence_no must be a positive integer")
        if state is not None and state not in RUN_STATES:
            raise ValueError(f"invalid run state: {state}")
        use_lock = self._shared_conn is not None
        if use_lock:
            self._lock.acquire()
        conn = self._get_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            now = utc_now()
            row = conn.execute("SELECT lease_epoch FROM engine_runs WHERE run_id = ?;", (run_id,)).fetchone()
            if row is None:
                conn.execute("ROLLBACK;")
                raise LedgerConflict("RunNotFound", f"run '{run_id}' not found", status_code=404)
            if epoch != row["lease_epoch"]:
                conn.execute("ROLLBACK;")
                raise LedgerConflict(
                    "Superseded",
                    f"event epoch {epoch} is stale; current epoch is {row['lease_epoch']}",
                )
            last = conn.execute(
                "SELECT COALESCE(MAX(sequence_no), 0) AS last_seq FROM audit_events WHERE run_id = ?;",
                (run_id,),
            ).fetchone()["last_seq"]
            if sequence_no <= last:
                conn.execute("ROLLBACK;")
                raise LedgerConflict(
                    "StaleSequence",
                    f"sequence_no {sequence_no} is not greater than last sequence {last}",
                )
            try:
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        run_id, sequence_no, epoch, event_type, state, recorded_at, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        run_id,
                        sequence_no,
                        epoch,
                        event_type,
                        state,
                        now,
                        json.dumps(payload, sort_keys=True) if payload is not None else None,
                    ),
                )
            except sqlite3.IntegrityError:
                conn.execute("ROLLBACK;")
                raise LedgerConflict(
                    "StaleSequence",
                    f"sequence_no {sequence_no} already recorded for run '{run_id}'",
                )
            if state is not None:
                conn.execute(
                    "UPDATE engine_runs SET state = ?, updated_at = ? WHERE run_id = ?;",
                    (state, now, run_id),
                )
            self._touch(conn, now)
            conn.execute("COMMIT;")
            self.write_count += 1
            return {
                "run_id": run_id,
                "sequence_no": sequence_no,
                "epoch": epoch,
                "event_type": event_type,
                "state": state,
                "recorded_at": now,
            }
        except LedgerConflict:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        finally:
            if self._shared_conn is None:
                conn.close()
            if use_lock:
                self._lock.release()

    def list_runs(self, workspace_id: str, limit: int = 50) -> Tuple[List[Dict[str, Any]], str]:
        """Read-only projection for GET: opens the file database with mode=ro."""
        if not isinstance(limit, int) or limit < 1 or limit > MAX_LIST_LIMIT:
            raise ValueError(f"limit must be between 1 and {MAX_LIST_LIMIT}")
        conn = self._read_connection()
        try:
            rows = conn.execute(
                """
                SELECT run_id, command_id, state, started_at, ended_at, receipt_ref
                  FROM engine_runs
                 WHERE workspace_id = ?
                 ORDER BY started_at ASC, run_id ASC
                 LIMIT ?;
                """,
                (workspace_id, limit),
            ).fetchall()
            runs = [
                {
                    "run_id": row["run_id"],
                    "command_id": row["command_id"],
                    "state": row["state"],
                    "started_at": row["started_at"],
                    "ended_at": row["ended_at"],
                    "receipt_ref": row["receipt_ref"],
                }
                for row in rows
            ]
            meta = conn.execute("SELECT value FROM ledger_meta WHERE key = 'updated_at';").fetchone()
            fetched_at = meta["value"] if meta else utc_now()
            return runs, fetched_at
        finally:
            if self._shared_conn is None:
                conn.close()
