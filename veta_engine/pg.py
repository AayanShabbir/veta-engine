"""Postgres backend (schema engine) selected by VETA_ENGINE_DSN.

Mirrors SQLiteProtocolStore and SQLiteCommandLedger method contracts. Bootstrap is
idempotent CREATE ... IF NOT EXISTS with engine.schema_version = 1; no ALTERs.
"""
import json
import os
import time
import uuid
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import dict_row

from veta_engine.ledger import (
    MAX_LIST_LIMIT,
    RUN_STATES,
    LedgerConflict,
    content_approval_key,
    utc_now,
)
from veta_engine.protocol import (
    ProtocolRecord,
    ProtocolTask,
    ProtocolState,
    TaskStatus,
    ProtocolValidationError,
    PreExecutionValidationError,
)
from veta_engine.storage import validate_record


SCHEMA_VERSION = 1


_SCHEMA_STATEMENTS = [
    "CREATE SCHEMA IF NOT EXISTS engine",
    """
    CREATE TABLE IF NOT EXISTS engine.schema_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS engine.protocols (
        protocol_id TEXT PRIMARY KEY,
        protocol_version TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        workflow_version TEXT NOT NULL,
        project_id TEXT NOT NULL,
        title TEXT NOT NULL,
        principal_ref TEXT NOT NULL,
        workspace_id TEXT NOT NULL,
        declared_intent TEXT NOT NULL,
        repositories_json TEXT NOT NULL,
        acceptance_criteria_json TEXT NOT NULL,
        risk_class TEXT NOT NULL,
        protocol_digest TEXT NOT NULL,
        state TEXT NOT NULL,
        approved_by TEXT,
        approval_digest TEXT,
        created_at DOUBLE PRECISION DEFAULT EXTRACT(EPOCH FROM now()),
        updated_at DOUBLE PRECISION DEFAULT EXTRACT(EPOCH FROM now())
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS engine.idempotency_keys (
        project_id TEXT PRIMARY KEY,
        protocol_id TEXT NOT NULL,
        protocol_digest TEXT NOT NULL,
        created_at DOUBLE PRECISION DEFAULT EXTRACT(EPOCH FROM now()),
        FOREIGN KEY (protocol_id) REFERENCES engine.protocols(protocol_id) ON DELETE CASCADE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS engine.tasks (
        protocol_id TEXT NOT NULL,
        task_key TEXT NOT NULL,
        task_order INTEGER NOT NULL,
        title TEXT NOT NULL,
        accountable_role TEXT NOT NULL,
        steps_json TEXT NOT NULL,
        status TEXT NOT NULL,
        requires_approval INTEGER NOT NULL DEFAULT 0,
        result_json TEXT,
        PRIMARY KEY (protocol_id, task_key),
        FOREIGN KEY (protocol_id) REFERENCES engine.protocols(protocol_id) ON DELETE CASCADE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS engine.task_predecessors (
        protocol_id TEXT NOT NULL,
        task_key TEXT NOT NULL,
        predecessor_key TEXT NOT NULL,
        PRIMARY KEY (protocol_id, task_key, predecessor_key),
        FOREIGN KEY (protocol_id, task_key) REFERENCES engine.tasks(protocol_id, task_key) ON DELETE CASCADE,
        FOREIGN KEY (protocol_id, predecessor_key) REFERENCES engine.tasks(protocol_id, task_key) ON DELETE CASCADE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS engine.engine_runs (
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
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS engine.audit_events (
        run_id TEXT NOT NULL,
        sequence_no INTEGER NOT NULL,
        epoch INTEGER NOT NULL,
        event_type TEXT NOT NULL,
        state TEXT,
        recorded_at TEXT NOT NULL,
        payload_json TEXT,
        PRIMARY KEY (run_id, sequence_no),
        FOREIGN KEY (run_id) REFERENCES engine.engine_runs(run_id) ON DELETE CASCADE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS engine.ledger_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS engine.command_approvals (
        command_id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        content_sha256 TEXT NOT NULL,
        approved_by TEXT NOT NULL,
        approved_at DOUBLE PRECISION NOT NULL,
        expires_at DOUBLE PRECISION NOT NULL,
        consumed_at DOUBLE PRECISION
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_protocols_project_id ON engine.protocols(project_id)",
    "CREATE INDEX IF NOT EXISTS idx_tasks_protocol_order ON engine.tasks(protocol_id, task_order)",
    "CREATE INDEX IF NOT EXISTS idx_engine_runs_workspace_started ON engine.engine_runs(workspace_id, started_at)",
    "CREATE INDEX IF NOT EXISTS idx_audit_events_run_seq ON engine.audit_events(run_id, sequence_no)",
    """
    INSERT INTO engine.schema_meta (key, value) VALUES ('schema_version', '1')
    ON CONFLICT (key) DO NOTHING
    """,
    """
    INSERT INTO engine.ledger_meta (key, value) VALUES ('schema_version', '1')
    ON CONFLICT (key) DO NOTHING
    """,
    """
    INSERT INTO engine.ledger_meta (key, value) VALUES ('updated_at', %s)
    ON CONFLICT (key) DO NOTHING
    """,
]


class _PgBase:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self._init_db()

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(
            self.dsn, row_factory=dict_row, connect_timeout=10, application_name="veta-engine"
        )

    def _init_db(self):
        with self._connect() as conn:
            for statement in _SCHEMA_STATEMENTS:
                if "%s" in statement:
                    conn.execute(statement, (utc_now(),))
                else:
                    conn.execute(statement)


class PgProtocolStore(_PgBase):
    """Protocol store in schema engine of the DSN database."""

    SCHEMA_VERSION = SCHEMA_VERSION

    def _validate_record(self, record: ProtocolRecord):
        validate_record(record)

    def save(self, record: ProtocolRecord):
        self._validate_record(record)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT protocol_id FROM engine.idempotency_keys WHERE project_id = %s",
                (record.project_id,),
            ).fetchone()
            if row and row["protocol_id"] != record.protocol_id:
                raise ProtocolValidationError(
                    f"Idempotency conflict: project_id '{record.project_id}' already assigned to protocol '{row['protocol_id']}'"
                )

            conn.execute(
                """
                INSERT INTO engine.protocols (
                    protocol_id, protocol_version, workflow_id, workflow_version,
                    project_id, title, principal_ref, workspace_id, declared_intent,
                    repositories_json, acceptance_criteria_json, risk_class,
                    protocol_digest, state, approved_by, approval_digest
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT(protocol_id) DO UPDATE SET
                    protocol_version = excluded.protocol_version,
                    workflow_id = excluded.workflow_id,
                    workflow_version = excluded.workflow_version,
                    project_id = excluded.project_id,
                    title = excluded.title,
                    principal_ref = excluded.principal_ref,
                    workspace_id = excluded.workspace_id,
                    declared_intent = excluded.declared_intent,
                    repositories_json = excluded.repositories_json,
                    acceptance_criteria_json = excluded.acceptance_criteria_json,
                    risk_class = excluded.risk_class,
                    protocol_digest = excluded.protocol_digest,
                    state = excluded.state,
                    approved_by = excluded.approved_by,
                    approval_digest = excluded.approval_digest,
                    updated_at = EXTRACT(EPOCH FROM now())
                """,
                (
                    record.protocol_id,
                    record.protocol_version,
                    record.workflow_id,
                    record.workflow_version,
                    record.project_id,
                    record.title,
                    record.principal_ref,
                    record.workspace_id,
                    record.declared_intent,
                    json.dumps(record.repositories),
                    json.dumps(record.acceptance_criteria),
                    record.risk_class,
                    record.protocol_digest,
                    record.state.value,
                    record.approved_by,
                    record.approval_digest,
                ),
            )

            conn.execute(
                """
                INSERT INTO engine.idempotency_keys (project_id, protocol_id, protocol_digest)
                VALUES (%s, %s, %s)
                ON CONFLICT(project_id) DO UPDATE SET
                    protocol_id = excluded.protocol_id,
                    protocol_digest = excluded.protocol_digest
                """,
                (record.project_id, record.protocol_id, record.protocol_digest),
            )

            conn.execute(
                "DELETE FROM engine.task_predecessors WHERE protocol_id = %s",
                (record.protocol_id,),
            )
            incoming_keys = [t.task_key for t in record.tasks]
            if incoming_keys:
                conn.execute(
                    "DELETE FROM engine.tasks WHERE protocol_id = %s AND task_key <> ALL(%s)",
                    (record.protocol_id, incoming_keys),
                )
            else:
                conn.execute(
                    "DELETE FROM engine.tasks WHERE protocol_id = %s", (record.protocol_id,)
                )

            for order, t in enumerate(record.tasks):
                conn.execute(
                    """
                    INSERT INTO engine.tasks (
                        protocol_id, task_key, task_order, title, accountable_role,
                        steps_json, status, requires_approval, result_json
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT(protocol_id, task_key) DO UPDATE SET
                        task_order = excluded.task_order,
                        title = excluded.title,
                        accountable_role = excluded.accountable_role,
                        steps_json = excluded.steps_json,
                        status = excluded.status,
                        requires_approval = excluded.requires_approval,
                        result_json = excluded.result_json
                    """,
                    (
                        record.protocol_id,
                        t.task_key,
                        order,
                        t.title,
                        t.accountable_role,
                        json.dumps(t.steps),
                        t.status.value,
                        1 if t.requires_approval else 0,
                        json.dumps(t.result) if t.result is not None else None,
                    ),
                )

            for t in record.tasks:
                for pred in t.predecessors:
                    conn.execute(
                        """
                        INSERT INTO engine.task_predecessors (protocol_id, task_key, predecessor_key)
                        VALUES (%s, %s, %s)
                        """,
                        (record.protocol_id, t.task_key, pred),
                    )

    def get(self, protocol_id: str) -> Optional[ProtocolRecord]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM engine.protocols WHERE protocol_id = %s", (protocol_id,)
            ).fetchone()
            if not row:
                return None
            return self._hydrate_record(conn, row)

    def get_by_project_id(self, project_id: str) -> Optional[ProtocolRecord]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT protocol_id FROM engine.idempotency_keys WHERE project_id = %s",
                (project_id,),
            ).fetchone()
            if not row:
                return None
            return self.get(row["protocol_id"])

    def _hydrate_record(self, conn: psycopg.Connection, row: Dict[str, Any]) -> ProtocolRecord:
        protocol_id = row["protocol_id"]
        task_rows = conn.execute(
            "SELECT * FROM engine.tasks WHERE protocol_id = %s ORDER BY task_order ASC",
            (protocol_id,),
        ).fetchall()
        pred_rows = conn.execute(
            "SELECT task_key, predecessor_key FROM engine.task_predecessors WHERE protocol_id = %s",
            (protocol_id,),
        ).fetchall()

        preds_by_task: Dict[str, List[str]] = {}
        for pr in pred_rows:
            preds_by_task.setdefault(pr["task_key"], []).append(pr["predecessor_key"])

        tasks = []
        for tr in task_rows:
            t_key = tr["task_key"]
            tasks.append(
                ProtocolTask(
                    task_key=t_key,
                    title=tr["title"],
                    accountable_role=tr["accountable_role"],
                    steps=json.loads(tr["steps_json"]),
                    predecessors=preds_by_task.get(t_key, []),
                    status=TaskStatus(tr["status"]),
                    requires_approval=bool(tr["requires_approval"]),
                    result=json.loads(tr["result_json"]) if tr["result_json"] else None,
                )
            )

        return ProtocolRecord(
            protocol_id=row["protocol_id"],
            protocol_version=row["protocol_version"],
            workflow_id=row["workflow_id"],
            workflow_version=row["workflow_version"],
            project_id=row["project_id"],
            title=row["title"],
            principal_ref=row["principal_ref"],
            workspace_id=row["workspace_id"],
            declared_intent=row["declared_intent"],
            repositories=json.loads(row["repositories_json"]),
            acceptance_criteria=json.loads(row["acceptance_criteria_json"]),
            risk_class=row["risk_class"],
            protocol_digest=row["protocol_digest"],
            state=ProtocolState(row["state"]),
            tasks=tasks,
            approved_by=row["approved_by"],
            approval_digest=row["approval_digest"],
        )


class PgCommandLedger(_PgBase):
    """Command ledger in schema engine of the DSN database."""

    SCHEMA_VERSION = SCHEMA_VERSION

    def __init__(self, dsn: str, clock: Optional[Callable[[], float]] = None):
        self.write_count = 0
        self.clock = clock or time.time
        super().__init__(dsn)

    @property
    def db_path(self) -> str:
        if self.dsn.startswith(("postgresql://", "postgres://")):
            parts = urlsplit(self.dsn)
            userinfo, sep, host = parts.netloc.rpartition("@")
            netloc = f"{userinfo.split(':', 1)[0]}@{host}" if sep else parts.netloc
            query = urlencode([(k, v) for k, v in parse_qsl(parts.query) if k != "password"])
            return urlunsplit((parts.scheme, netloc, parts.path, query, parts.fragment))
        params = conninfo_to_dict(self.dsn)
        params.pop("password", None)
        return make_conninfo(**params)

    @staticmethod
    def _touch(conn: psycopg.Connection, ts: str):
        conn.execute(
            "INSERT INTO engine.ledger_meta (key, value) VALUES ('updated_at', %s) "
            "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            (ts,),
        )

    @staticmethod
    def _run_row(row: Dict[str, Any]) -> Dict[str, Any]:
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
            raw_ttl = os.getenv("VETA_APPROVAL_TTL_S", "900")
            try:
                ttl_s = float(raw_ttl)
            except ValueError as exc:
                raise ProtocolValidationError(
                    f"VETA_APPROVAL_TTL_S must be a number, got {raw_ttl!r}"
                ) from exc
        if ttl_s <= 0:
            raise ProtocolValidationError("approval TTL must be positive")
        now = self.clock()
        expires_at = now + ttl_s
        with self._connect() as conn:
            existing = conn.execute(
                "SELECT workspace_id FROM engine.command_approvals WHERE command_id = %s",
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
                INSERT INTO engine.command_approvals (
                    command_id, workspace_id, content_sha256, approved_by,
                    approved_at, expires_at, consumed_at
                ) VALUES (%s, %s, %s, %s, %s, %s, NULL)
                ON CONFLICT (command_id) DO UPDATE SET
                    workspace_id = excluded.workspace_id,
                    content_sha256 = excluded.content_sha256,
                    approved_by = excluded.approved_by,
                    approved_at = excluded.approved_at,
                    expires_at = excluded.expires_at,
                    consumed_at = NULL
                """,
                (command_id, workspace_id, content_sha256, approver, now, expires_at),
            )
            self._touch(conn, utc_now())
            conn.commit()
        self.write_count += 1
        return {
            "command_id": command_id,
            "content_sha256": content_sha256,
            "approved_by": approver,
            "approved_at": now,
            "expires_at": expires_at,
        }

    @staticmethod
    def _consume_approval(
        conn: psycopg.Connection,
        command_id: str,
        workspace_id: str,
        content_sha256: str,
        now: float,
    ) -> None:
        row = conn.execute(
            "SELECT workspace_id, content_sha256, expires_at, consumed_at "
            "FROM engine.command_approvals WHERE command_id = %s FOR UPDATE",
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
            "UPDATE engine.command_approvals SET consumed_at = %s "
            "WHERE command_id = %s AND consumed_at IS NULL",
            (now, command_id),
        )
        if cur.rowcount != 1:
            raise LedgerConflict(
                "approval_missing",
                f"approval for command_id '{command_id}' was already consumed",
                status_code=400,
            )

    @staticmethod
    def _restore_approval(conn: psycopg.Connection, command_id: str, workspace_id: str) -> None:
        conn.execute(
            "UPDATE engine.command_approvals SET consumed_at = NULL "
            "WHERE command_id = %s AND workspace_id = %s AND consumed_at IS NOT NULL",
            (command_id, workspace_id),
        )

    def claim_content_approval(self, workspace_id: str, content_sha256: str) -> None:
        """Consume the single-use content approval keyed by workspace and digest."""
        key = content_approval_key(workspace_id, content_sha256)
        with self._connect() as conn:
            self._consume_approval(conn, key, workspace_id, content_sha256, self.clock())
            self._touch(conn, utc_now())
            conn.commit()
        self.write_count += 1

    def restore_content_approval(self, workspace_id: str, content_sha256: str) -> None:
        """Return a consumed content approval after a pre-executor rejection."""
        key = content_approval_key(workspace_id, content_sha256)
        with self._connect() as conn:
            self._restore_approval(conn, key, workspace_id)
            self._touch(conn, utc_now())
            conn.commit()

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

        UNIQUE(command_id) with ON CONFLICT DO NOTHING picks one winner; a loser
        blocks on the index until the winner commits, then reads the committed run.
        The running claim and the single-use approval consumption commit together
        before execute_fn runs, so a crash after any side effect leaves a durable
        row that rehydrate() turns into 'unknown'. The outcome commits only while
        the claimed lease_epoch still holds.
        """
        if not isinstance(command_id, str) or not command_id.strip():
            raise ValueError("command_id must be a non-blank string")
        if not isinstance(content_sha256, str) or not content_sha256.strip():
            raise ValueError("content_sha256 must be a non-blank string")
        with self._connect() as conn:
            now = utc_now()
            run_id = f"run-{uuid.uuid4().hex[:12]}"
            cur = conn.execute(
                """
                INSERT INTO engine.engine_runs (
                    run_id, command_id, workspace_id, protocol_id, task_key,
                    state, started_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, 'running', %s, %s)
                ON CONFLICT (command_id) DO NOTHING
                """,
                (run_id, command_id, workspace_id, protocol_id, task_key, now, now),
            )
            if cur.rowcount == 1:
                try:
                    self._consume_approval(
                        conn, command_id, workspace_id, content_sha256, self.clock()
                    )
                except Exception:
                    conn.rollback()
                    raise
                # Never touch ledger_meta before the claim is kept; a rejected claim
                # rolls back both the claim and the approval consumption.
                conn.commit()
            else:
                row = conn.execute(
                    "SELECT * FROM engine.engine_runs WHERE command_id = %s", (command_id,)
                ).fetchone()
                if row["workspace_id"] != workspace_id:
                    conn.rollback()
                    raise LedgerConflict(
                        "CommandIdConflict",
                        f"command_id '{command_id}' is already bound to another workspace",
                    )
                if row["state"] == "cancelled":
                    conn.commit()
                    return self._run_row(row), None, False
                if row["protocol_id"] != protocol_id or row["task_key"] != task_key:
                    conn.rollback()
                    raise LedgerConflict(
                        "CommandIdConflict",
                        f"command_id '{command_id}' is already bound to a different command",
                    )
                if row["state"] == "unknown":
                    conn.commit()
                    return self._run_row(row), None, False
                approval = conn.execute(
                    "SELECT content_sha256 FROM engine.command_approvals WHERE command_id = %s",
                    (command_id,),
                ).fetchone()
                if approval is not None and approval["content_sha256"] != content_sha256:
                    conn.rollback()
                    raise LedgerConflict(
                        "approval_content_mismatch",
                        f"approved content digest differs from executed content for command_id '{command_id}'",
                        status_code=400,
                    )
                if row["state"] == "running" and row["receipt_json"] is None:
                    # Winner committed its claim before executing; wait for its outcome so
                    # an identical concurrent submit returns the same receipt as SQLite.
                    conn.rollback()
                    deadline = time.monotonic() + 5.0
                    while time.monotonic() < deadline:
                        time.sleep(0.01)
                        with self._connect() as poll_conn:
                            row = poll_conn.execute(
                                "SELECT * FROM engine.engine_runs WHERE command_id = %s", (command_id,)
                            ).fetchone()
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
                conn.commit()
                return self._run_row(row), receipt, False

        try:
            receipt = execute_fn(run_id)
        except PreExecutionValidationError:
            # Pre-execution validation rejection must not consume the command_id.
            with self._connect() as conn:
                cur = conn.execute(
                    "DELETE FROM engine.engine_runs WHERE run_id = %s AND lease_epoch = 0 AND state = 'running'",
                    (run_id,),
                )
                if cur.rowcount == 1:
                    self._restore_approval(conn, command_id, workspace_id)
                conn.commit()
            raise
        except Exception as exc:
            ended = utc_now()
            with self._connect() as conn:
                conn.execute(
                    "UPDATE engine.engine_runs SET state='failed', ended_at=%s, error_text=%s, updated_at=%s "
                    "WHERE run_id=%s AND lease_epoch = 0 AND state = 'running'",
                    (ended, str(exc), ended, run_id),
                )
                self._touch(conn, ended)
                conn.commit()
            self.write_count += 1
            raise
        ended = utc_now()
        state = "succeeded" if receipt.get("status") == "succeeded" else "failed"
        receipt_ref = receipt.get("run_id") if isinstance(receipt.get("run_id"), str) else None
        with self._connect() as conn:
            cur = conn.execute(
                "UPDATE engine.engine_runs SET state=%s, ended_at=%s, receipt_ref=%s, receipt_json=%s, updated_at=%s "
                "WHERE run_id=%s AND lease_epoch = 0 AND state = 'running'",
                (state, ended, receipt_ref, json.dumps(receipt, sort_keys=True), ended, run_id),
            )
            if cur.rowcount == 1:
                self._touch(conn, ended)
                conn.commit()
                self.write_count += 1
                row = conn.execute(
                    "SELECT * FROM engine.engine_runs WHERE run_id = %s", (run_id,)
                ).fetchone()
                return self._run_row(row), receipt, True
            # Fenced (superseded/cancelled): the outcome was not persisted; report stored state.
            conn.rollback()
            row = conn.execute(
                "SELECT * FROM engine.engine_runs WHERE run_id = %s", (run_id,)
            ).fetchone()
            stored_receipt = json.loads(row["receipt_json"]) if row["receipt_json"] else None
            return self._run_row(row), stored_receipt, True

    def cancel_command(self, command_id: str, workspace_id: str) -> Dict[str, Any]:
        """Cancel a command: record it cancelled before claim, or fence the live
        claim (lease_epoch + 1) so a stale outcome write is rejected."""
        if not isinstance(command_id, str) or not command_id.strip():
            raise ValueError("command_id must be a non-blank string")
        with self._connect() as conn:
            now = utc_now()
            row = conn.execute(
                "SELECT * FROM engine.engine_runs WHERE command_id = %s", (command_id,)
            ).fetchone()
            if row is None:
                run_id = f"run-{uuid.uuid4().hex[:12]}"
                cur = conn.execute(
                    """
                    INSERT INTO engine.engine_runs (
                        run_id, command_id, workspace_id, state, started_at, ended_at, updated_at
                    ) VALUES (%s, %s, %s, 'cancelled', %s, %s, %s)
                    ON CONFLICT (command_id) DO NOTHING
                    """,
                    (run_id, command_id, workspace_id, now, now, now),
                )
                if cur.rowcount == 1:
                    self._touch(conn, now)
                    conn.commit()
                    self.write_count += 1
                    row = conn.execute(
                        "SELECT * FROM engine.engine_runs WHERE run_id = %s", (run_id,)
                    ).fetchone()
                    return self._run_row(row)
                row = conn.execute(
                    "SELECT * FROM engine.engine_runs WHERE command_id = %s", (command_id,)
                ).fetchone()
            if row["workspace_id"] != workspace_id:
                conn.rollback()
                raise LedgerConflict(
                    "CommandIdConflict",
                    f"command_id '{command_id}' is already bound to another workspace",
                )
            if row["state"] == "cancelled":
                conn.commit()
                return self._run_row(row)
            if row["state"] not in ("queued", "running"):
                conn.rollback()
                raise LedgerConflict(
                    "CommandNotCancellable",
                    f"command '{command_id}' is already in terminal state '{row['state']}'",
                )
            cur = conn.execute(
                "UPDATE engine.engine_runs SET state = 'cancelled', lease_epoch = lease_epoch + 1, "
                "ended_at = %s, updated_at = %s WHERE command_id = %s AND state IN ('queued','running')",
                (now, now, command_id),
            )
            if cur.rowcount == 0:
                conn.rollback()
                raise LedgerConflict(
                    "CommandNotCancellable",
                    f"command '{command_id}' could not be cancelled",
                )
            self._touch(conn, now)
            conn.commit()
            self.write_count += 1
            row = conn.execute(
                "SELECT * FROM engine.engine_runs WHERE command_id = %s", (command_id,)
            ).fetchone()
            return self._run_row(row)

    def acquire_lease(
        self,
        run_id: str,
        owner: str,
        expected_epoch: int,
        lease_expires_at: Optional[str] = None,
    ) -> int:
        """Fence a lease on the run; a stale expected_epoch raises 409 Superseded."""
        with self._connect() as conn:
            now = utc_now()
            cur = conn.execute(
                """
                UPDATE engine.engine_runs
                   SET lease_epoch = lease_epoch + 1, lease_owner = %s, lease_expires_at = %s, updated_at = %s
                 WHERE run_id = %s AND lease_epoch = %s
                """,
                (owner, lease_expires_at or now, now, run_id, expected_epoch),
            )
            if cur.rowcount == 0:
                row = conn.execute(
                    "SELECT lease_epoch FROM engine.engine_runs WHERE run_id = %s", (run_id,)
                ).fetchone()
                conn.rollback()
                if row is None:
                    raise LedgerConflict("RunNotFound", f"run '{run_id}' not found", status_code=404)
                raise LedgerConflict(
                    "Superseded",
                    f"lease epoch {expected_epoch} is stale; current epoch is {row['lease_epoch']}",
                )
            self._touch(conn, now)
            conn.commit()
            self.write_count += 1
            return expected_epoch + 1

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
        with self._connect() as conn:
            now = utc_now()
            row = conn.execute(
                "SELECT lease_epoch FROM engine.engine_runs WHERE run_id = %s", (run_id,)
            ).fetchone()
            if row is None:
                conn.rollback()
                raise LedgerConflict("RunNotFound", f"run '{run_id}' not found", status_code=404)
            if epoch != row["lease_epoch"]:
                conn.rollback()
                raise LedgerConflict(
                    "Superseded",
                    f"event epoch {epoch} is stale; current epoch is {row['lease_epoch']}",
                )
            last = conn.execute(
                "SELECT COALESCE(MAX(sequence_no), 0) AS last_seq FROM engine.audit_events WHERE run_id = %s",
                (run_id,),
            ).fetchone()["last_seq"]
            if sequence_no <= last:
                conn.rollback()
                raise LedgerConflict(
                    "StaleSequence",
                    f"sequence_no {sequence_no} is not greater than last sequence {last}",
                )
            try:
                conn.execute(
                    """
                    INSERT INTO engine.audit_events (
                        run_id, sequence_no, epoch, event_type, state, recorded_at, payload_json
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s)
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
            except psycopg.errors.UniqueViolation:
                conn.rollback()
                raise LedgerConflict(
                    "StaleSequence",
                    f"sequence_no {sequence_no} already recorded for run '{run_id}'",
                )
            if state is not None:
                cur = conn.execute(
                    "UPDATE engine.engine_runs SET state = %s, updated_at = %s "
                    "WHERE run_id = %s AND lease_epoch = %s",
                    (state, now, run_id, epoch),
                )
                if cur.rowcount == 0:
                    conn.rollback()
                    raise LedgerConflict(
                        "Superseded",
                        f"event epoch {epoch} is stale; run state was not updated",
                    )
            self._touch(conn, now)
            conn.commit()
            self.write_count += 1
            return {
                "run_id": run_id,
                "sequence_no": sequence_no,
                "epoch": epoch,
                "event_type": event_type,
                "state": state,
                "recorded_at": now,
            }

    def list_runs(self, workspace_id: str, limit: int = 50) -> Tuple[List[Dict[str, Any]], str]:
        if not isinstance(limit, int) or limit < 1 or limit > MAX_LIST_LIMIT:
            raise ValueError(f"limit must be between 1 and {MAX_LIST_LIMIT}")
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT run_id, command_id, state, started_at, ended_at, receipt_ref
                  FROM engine.engine_runs
                 WHERE workspace_id = %s
                 ORDER BY started_at ASC, run_id ASC
                 LIMIT %s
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
            meta = conn.execute(
                "SELECT value FROM engine.ledger_meta WHERE key = 'updated_at'"
            ).fetchone()
            fetched_at = meta["value"] if meta else utc_now()
            return runs, fetched_at

    def rehydrate(self) -> Dict[str, int]:
        """Startup recovery: queued stays claimable, running without outcome becomes
        unknown (lease epoch bumped, never re-executed), terminal outcomes are kept."""
        with self._connect() as conn:
            now = utc_now()
            conn.execute(
                """
                UPDATE engine.engine_runs
                   SET state = 'unknown', lease_epoch = lease_epoch + 1, updated_at = %s
                 WHERE state = 'running'
                """,
                (now,),
            )
            rows = conn.execute(
                "SELECT state, COUNT(*) AS n FROM engine.engine_runs GROUP BY state"
            ).fetchall()
            conn.commit()
        counts = {row["state"]: row["n"] for row in rows}
        return {
            "pending": counts.get("queued", 0),
            "unknown": counts.get("unknown", 0),
            "terminal": counts.get("succeeded", 0) + counts.get("failed", 0) + counts.get("cancelled", 0),
        }
