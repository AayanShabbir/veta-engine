import json
import os
import sqlite3
import threading
from typing import Dict, List, Optional, Any
from veta_engine.protocol import (
    ProtocolRecord,
    ProtocolTask,
    ProtocolState,
    TaskStatus,
    ProtocolValidationError,
)

class SQLiteProtocolStore:
    """Persistent, ACID-compliant SQLite storage backend for Veta Engine.
    
    Ensures atomic transactions across ProtocolRecord, ProtocolTasks,
    DAG predecessor links, and idempotency mapping (project_id -> protocol_id).
    Single-writer concurrency protected by write lock and WAL journal mode.
    """

    SCHEMA_VERSION = 1

    def __init__(self, db_path: str = ":memory:"):
        self.db_path = db_path
        self._lock = threading.RLock()
        self._shared_conn: Optional[sqlite3.Connection] = None
        if self.db_path == ":memory:" or "mode=memory" in self.db_path:
            self._shared_conn = self._create_connection(self.db_path)
        self._init_db()

    def _create_connection(self, path: str) -> sqlite3.Connection:
        if path != ":memory:" and not path.startswith("file:"):
            import os
            dirname = os.path.dirname(os.path.abspath(path))
            if dirname:
                os.makedirs(dirname, exist_ok=True)
        conn = sqlite3.connect(
            path,
            timeout=30.0,
            check_same_thread=False,
            isolation_level=None,  # Autocommit mode; explicit BEGIN/COMMIT managed
        )
        conn.execute("PRAGMA foreign_keys = ON;")
        if path != ":memory:" and "mode=memory" not in path:
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
        conn.row_factory = sqlite3.Row
        return conn

    def _get_connection(self) -> sqlite3.Connection:
        if self._shared_conn is not None:
            return self._shared_conn
        return self._create_connection(self.db_path)

    def close(self):
        with self._lock:
            if self._shared_conn is not None:
                self._shared_conn.close()
                self._shared_conn = None

    def _init_db(self):
        with self._lock:
            conn = self._get_connection()
            try:
                conn.executescript("""
                    CREATE TABLE IF NOT EXISTS schema_meta (
                        key TEXT PRIMARY KEY,
                        value TEXT NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS protocols (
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
                        created_at REAL DEFAULT (strftime('%J', 'now')),
                        updated_at REAL DEFAULT (strftime('%J', 'now'))
                    );

                    CREATE TABLE IF NOT EXISTS idempotency_keys (
                        project_id TEXT PRIMARY KEY,
                        protocol_id TEXT NOT NULL,
                        protocol_digest TEXT NOT NULL,
                        created_at REAL DEFAULT (strftime('%J', 'now')),
                        FOREIGN KEY (protocol_id) REFERENCES protocols(protocol_id) ON DELETE CASCADE
                    );

                    CREATE TABLE IF NOT EXISTS tasks (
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
                        FOREIGN KEY (protocol_id) REFERENCES protocols(protocol_id) ON DELETE CASCADE
                    );

                    CREATE TABLE IF NOT EXISTS task_predecessors (
                        protocol_id TEXT NOT NULL,
                        task_key TEXT NOT NULL,
                        predecessor_key TEXT NOT NULL,
                        PRIMARY KEY (protocol_id, task_key, predecessor_key),
                        FOREIGN KEY (protocol_id, task_key) REFERENCES tasks(protocol_id, task_key) ON DELETE CASCADE,
                        FOREIGN KEY (protocol_id, predecessor_key) REFERENCES tasks(protocol_id, task_key) ON DELETE CASCADE
                    );

                    CREATE INDEX IF NOT EXISTS idx_protocols_project_id ON protocols(project_id);
                    CREATE INDEX IF NOT EXISTS idx_tasks_protocol_order ON tasks(protocol_id, task_order);
                """)
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    "INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('schema_version', ?);",
                    (str(self.SCHEMA_VERSION),)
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

    def _validate_record(self, record: ProtocolRecord):
        if not record.protocol_id or not record.project_id:
            raise ProtocolValidationError("protocol_id and project_id are required")
        if not isinstance(record.state, ProtocolState):
            if isinstance(record.state, str):
                try:
                    record.state = ProtocolState(record.state)
                except ValueError:
                    raise ProtocolValidationError(f"Invalid protocol state: {record.state}")
            else:
                raise ProtocolValidationError(f"Invalid protocol state type: {type(record.state)}")

        # Validate task states and DAG predecessor consistency
        task_keys = {t.task_key for t in record.tasks}
        for t in record.tasks:
            if not t.task_key:
                raise ProtocolValidationError("Task task_key is required")
            if not isinstance(t.status, TaskStatus):
                if isinstance(t.status, str):
                    try:
                        t.status = TaskStatus(t.status)
                    except ValueError:
                        raise ProtocolValidationError(f"Invalid task status: {t.status}")
                else:
                    raise ProtocolValidationError(f"Invalid task status type: {type(t.status)}")
            for pred in t.predecessors:
                if pred not in task_keys:
                    raise ProtocolValidationError(
                        f"Task '{t.task_key}' references non-existent predecessor '{pred}' in protocol '{record.protocol_id}'"
                    )

    def save(self, record: ProtocolRecord):
        """Atomically persist or update ProtocolRecord, tasks, predecessors, and idempotency key.
        
        Single-writer ACID transaction: any failure rolls back all mutations fail-closed.
        """
        self._validate_record(record)

        with self._lock:
            conn = self._get_connection()
            try:
                conn.execute("BEGIN IMMEDIATE;")

                # Check if idempotency key (project_id) is bound to another protocol_id
                row = conn.execute(
                    "SELECT protocol_id FROM idempotency_keys WHERE project_id = ?;",
                    (record.project_id,)
                ).fetchone()
                if row and row["protocol_id"] != record.protocol_id:
                    raise ProtocolValidationError(
                        f"Idempotency conflict: project_id '{record.project_id}' already assigned to protocol '{row['protocol_id']}'"
                    )

                # Upsert protocol record
                conn.execute("""
                    INSERT INTO protocols (
                        protocol_id, protocol_version, workflow_id, workflow_version,
                        project_id, title, principal_ref, workspace_id, declared_intent,
                        repositories_json, acceptance_criteria_json, risk_class,
                        protocol_digest, state, approved_by, approval_digest, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, strftime('%J', 'now'))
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
                        updated_at = strftime('%J', 'now');
                """, (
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
                ))

                # Upsert idempotency mapping
                conn.execute("""
                    INSERT INTO idempotency_keys (project_id, protocol_id, protocol_digest)
                    VALUES (?, ?, ?)
                    ON CONFLICT(project_id) DO UPDATE SET
                        protocol_id = excluded.protocol_id,
                        protocol_digest = excluded.protocol_digest;
                """, (record.project_id, record.protocol_id, record.protocol_digest))

                # Refresh tasks and DAG links:
                # To maintain referential integrity without wiping everything if updated:
                # 1. Delete predecessors for this protocol
                conn.execute("DELETE FROM task_predecessors WHERE protocol_id = ?;", (record.protocol_id,))
                # 2. Delete tasks no longer present in incoming record
                incoming_keys = [t.task_key for t in record.tasks]
                placeholders = ",".join("?" for _ in incoming_keys)
                if incoming_keys:
                    conn.execute(
                        f"DELETE FROM tasks WHERE protocol_id = ? AND task_key NOT IN ({placeholders});",
                        [record.protocol_id] + incoming_keys
                    )
                else:
                    conn.execute("DELETE FROM tasks WHERE protocol_id = ?;", (record.protocol_id,))

                # 3. Insert or update tasks in strict DAG order
                for order, t in enumerate(record.tasks):
                    conn.execute("""
                        INSERT INTO tasks (
                            protocol_id, task_key, task_order, title, accountable_role,
                            steps_json, status, requires_approval, result_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(protocol_id, task_key) DO UPDATE SET
                            task_order = excluded.task_order,
                            title = excluded.title,
                            accountable_role = excluded.accountable_role,
                            steps_json = excluded.steps_json,
                            status = excluded.status,
                            requires_approval = excluded.requires_approval,
                            result_json = excluded.result_json;
                    """, (
                        record.protocol_id,
                        t.task_key,
                        order,
                        t.title,
                        t.accountable_role,
                        json.dumps(t.steps),
                        t.status.value,
                        1 if t.requires_approval else 0,
                        json.dumps(t.result) if t.result is not None else None,
                    ))

                # 4. Insert predecessor DAG edges
                for t in record.tasks:
                    for pred in t.predecessors:
                        conn.execute("""
                            INSERT INTO task_predecessors (protocol_id, task_key, predecessor_key)
                            VALUES (?, ?, ?);
                        """, (record.protocol_id, t.task_key, pred))

                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                if self._shared_conn is None:
                    conn.close()

    def get(self, protocol_id: str) -> Optional[ProtocolRecord]:
        with self._lock:
            conn = self._get_connection()
            try:
                row = conn.execute(
                    "SELECT * FROM protocols WHERE protocol_id = ?;",
                    (protocol_id,)
                ).fetchone()
                if not row:
                    return None
                return self._hydrate_record(conn, row)
            finally:
                if self._shared_conn is None:
                    conn.close()

    def get_by_project_id(self, project_id: str) -> Optional[ProtocolRecord]:
        with self._lock:
            conn = self._get_connection()
            try:
                row = conn.execute(
                    "SELECT protocol_id FROM idempotency_keys WHERE project_id = ?;",
                    (project_id,)
                ).fetchone()
                if not row:
                    return None
                return self.get(row["protocol_id"])
            finally:
                if self._shared_conn is None:
                    conn.close()

    def _hydrate_record(self, conn: sqlite3.Connection, row: sqlite3.Row) -> ProtocolRecord:
        protocol_id = row["protocol_id"]

        # Fetch tasks in deterministic order
        task_rows = conn.execute(
            "SELECT * FROM tasks WHERE protocol_id = ? ORDER BY task_order ASC;",
            (protocol_id,)
        ).fetchall()

        # Fetch all predecessor DAG links for protocol
        pred_rows = conn.execute(
            "SELECT task_key, predecessor_key FROM task_predecessors WHERE protocol_id = ?;",
            (protocol_id,)
        ).fetchall()

        preds_by_task: Dict[str, List[str]] = {}
        for pr in pred_rows:
            preds_by_task.setdefault(pr["task_key"], []).append(pr["predecessor_key"])

        tasks = []
        for tr in task_rows:
            t_key = tr["task_key"]
            task = ProtocolTask(
                task_key=t_key,
                title=tr["title"],
                accountable_role=tr["accountable_role"],
                steps=json.loads(tr["steps_json"]),
                predecessors=preds_by_task.get(t_key, []),
                status=TaskStatus(tr["status"]),
                requires_approval=bool(tr["requires_approval"]),
                result=json.loads(tr["result_json"]) if tr["result_json"] else None,
            )
            tasks.append(task)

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

# Backward-compatible alias
InMemoryProtocolStore = SQLiteProtocolStore
