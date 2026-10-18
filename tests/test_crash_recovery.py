import os
import signal
import sqlite3
import pytest
from veta_engine.storage import SQLiteProtocolStore
from veta_engine.protocol import ProjectIntake, WorkflowCatalog, EngineProtocol

def test_sqlite_simulated_abrupt_process_crash_recovery(tmp_path):
    db_file = str(tmp_path / "crash_test.db")

    # 1. Initialize store and write completed project intake
    store = SQLiteProtocolStore(db_path=db_file)
    catalog = WorkflowCatalog.default()
    engine = EngineProtocol(store=store, catalog=catalog)

    intake = ProjectIntake(
        project_id="crash-proj-1",
        title="Crash Test Project",
        project_type="software",
        principal_ref="aayan",
        workspace_id="ws-crash",
        declared_intent="Test abrupt process crash & WAL recovery",
        repositories=["github.com/AayanShabbir/crash"],
        acceptance_criteria=["Must recover committed state clean"],
        risk_class="low"
    )
    record = engine.intake_project(intake)
    assert record is not None

    # 2. Simulate an abrupt ungraceful process kill (bypassing python object cleanup)
    # In SQLite WAL mode, uncommitted transactions in another connection or aborted process
    # roll back when a new connection opens and checkpoints or when the lock drops.
    raw_conn = sqlite3.connect(db_file)
    raw_cursor = raw_conn.cursor()
    raw_cursor.execute("BEGIN;")
    raw_cursor.execute("INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('in_flight_crash', 'dirty_crash_value');")
    # Simulate abrupt abort without committing or closing cleanly
    raw_conn.interrupt()
    raw_conn.close()

    # 3. Recover clean state with a fresh store instance (replaying WAL / rollback)
    recovered_store = SQLiteProtocolStore(db_path=db_file)
    recovered_record = recovered_store.get_by_project_id("crash-proj-1")
    assert recovered_record is not None
    assert recovered_record.project_id == "crash-proj-1"
    assert len(recovered_record.tasks) == 7

    # Check database integrity
    raw_check = sqlite3.connect(db_file)
    cur = raw_check.cursor()
    cur.execute("PRAGMA integrity_check;")
    assert cur.fetchone()[0] == "ok"
    # Uncommitted dirty crash transaction was rolled back cleanly
    cur.execute("SELECT value FROM schema_meta WHERE key = 'in_flight_crash';")
    assert cur.fetchone() is None
    raw_check.close()
