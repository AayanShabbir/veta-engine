import importlib
import logging
import re
import threading
import uuid

import psycopg
import pytest
from psycopg.rows import dict_row
from fastapi.testclient import TestClient

from approval_support import approve_run, approve_submit
from veta_engine.ledger import LedgerConflict, utc_now
from veta_engine.executor import MockExecutor
from veta_engine.pg import PgCommandLedger, PgProtocolStore
from veta_engine.protocol import (
    ProtocolRecord,
    ProtocolTask,
    ProtocolState,
    TaskStatus,
    ProtocolValidationError,
)

UTC_INSTANT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$")
WS = "ws-vetaos-2026"
AUTH_HEADERS = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": WS,
}


def _sample_record(protocol_id="proto-1", project_id="proj-1", digest="digest-123"):
    tasks = [
        ProtocolTask(
            task_key="task-a",
            title="Task A",
            accountable_role="architect",
            steps=["step1", "step2"],
            predecessors=[],
            status=TaskStatus.SUCCEEDED,
            requires_approval=False,
            result={"output": "ok"},
        ),
        ProtocolTask(
            task_key="task-b",
            title="Task B",
            accountable_role="engineer",
            steps=["step3"],
            predecessors=["task-a"],
            status=TaskStatus.PENDING,
            requires_approval=True,
            result=None,
        ),
    ]
    return ProtocolRecord(
        protocol_id=protocol_id,
        protocol_version="1.0.0",
        workflow_id="software-app-engineering",
        workflow_version="1.0.0",
        project_id=project_id,
        title="Sample Project",
        principal_ref="principal-1",
        workspace_id="ws-1",
        declared_intent="Build sample",
        repositories=["repo1", "repo2"],
        acceptance_criteria=["crit1"],
        risk_class="medium",
        protocol_digest=digest,
        state=ProtocolState.AWAITING_APPROVAL,
        tasks=tasks,
    )


def _insert_raw_run(dsn, run_id, command_id, state, lease_epoch=0, protocol_id=None, task_key=None, workspace_id=WS):
    """Simulate a worker-written ledger row (queued / claimed-without-outcome)."""
    now = utc_now()
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        conn.execute(
            """
            INSERT INTO engine.engine_runs (
                run_id, command_id, workspace_id, protocol_id, task_key,
                state, started_at, lease_epoch, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (run_id, command_id, workspace_id, protocol_id, task_key, state, now, lease_epoch, now),
        )


def _fetch_run(dsn, command_id):
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        return conn.execute(
            "SELECT * FROM engine.engine_runs WHERE command_id = %s", (command_id,)
        ).fetchone()


def _approve_protocol(client, project_id):
    intake = client.post(
        "/engine/v1/projects/intake",
        json={
            "project_id": project_id,
            "title": "Postgres backend project",
            "project_type": "software",
            "declared_intent": "Verify Postgres backend wiring",
        },
        headers=AUTH_HEADERS,
    )
    assert intake.status_code == 201, intake.text
    info = intake.json()
    approval = client.post(
        f"/engine/v1/protocols/{info['protocol_id']}/approval",
        json={"approved_digest": info["protocol_digest"]},
        headers=AUTH_HEADERS,
    )
    assert approval.status_code == 200, approval.text
    return info


def _submit_command(client, info, command_id, approve=True):
    payload = {
        "task_key": "context_repo_inventory",
        "protocol_id": info["protocol_id"],
        "protocol_digest": info["protocol_digest"],
        "command_id": command_id,
    }
    if approve:
        approve_submit(client, command_id, payload)
    return client.post(
        "/engine/v1/tasks/submit",
        json=payload,
        headers=AUTH_HEADERS,
    )


def test_schema_bootstrap_idempotent_and_schema_version(pg_dsn):
    PgProtocolStore(pg_dsn)
    PgCommandLedger(pg_dsn)
    PgProtocolStore(pg_dsn)
    with psycopg.connect(pg_dsn, row_factory=dict_row) as conn:
        version = conn.execute(
            "SELECT value FROM engine.schema_meta WHERE key = 'schema_version'"
        ).fetchone()["value"]
        tables = {
            row["table_name"]
            for row in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'engine'"
            ).fetchall()
        }
    assert version == "1"
    assert {
        "schema_meta",
        "protocols",
        "idempotency_keys",
        "tasks",
        "task_predecessors",
        "engine_runs",
        "audit_events",
        "ledger_meta",
    } <= tables


def test_pg_protocol_store_crud_dag_reconnect_and_conflicts(pg_dsn):
    store = PgProtocolStore(pg_dsn)
    record = _sample_record()
    store.save(record)

    fetched = store.get(record.protocol_id)
    assert fetched is not None
    assert fetched.project_id == record.project_id
    assert fetched.repositories == ["repo1", "repo2"]
    assert fetched.state == ProtocolState.AWAITING_APPROVAL
    assert [t.task_key for t in fetched.tasks] == ["task-a", "task-b"]
    assert fetched.tasks[0].result == {"output": "ok"}
    assert fetched.tasks[1].predecessors == ["task-a"]
    assert fetched.tasks[1].requires_approval is True

    by_project = store.get_by_project_id(record.project_id)
    assert by_project is not None and by_project.protocol_id == record.protocol_id

    fetched.state = ProtocolState.APPROVED
    fetched.approved_by = "approver-user"
    fetched.tasks[1].status = TaskStatus.RUNNING
    store.save(fetched)

    reconnected = PgProtocolStore(pg_dsn)
    updated = reconnected.get(record.protocol_id)
    assert updated.state == ProtocolState.APPROVED
    assert updated.approved_by == "approver-user"
    assert updated.tasks[1].status == TaskStatus.RUNNING
    assert updated.tasks[1].predecessors == ["task-a"]

    bad_task = ProtocolTask(
        task_key="bad-task",
        title="Broken Task",
        accountable_role="engineer",
        steps=[],
        predecessors=["ghost-task-not-in-dag"],
        status=TaskStatus.PENDING,
    )
    bad_record = _sample_record(protocol_id="proto-bad", project_id="proj-bad", digest="bad")
    bad_record.tasks = [bad_task]
    with pytest.raises(ProtocolValidationError) as exc:
        store.save(bad_record)
    assert "references non-existent predecessor" in str(exc.value)
    assert store.get("proto-bad") is None
    assert store.get_by_project_id("proj-bad") is None
    assert store.get("proto-1") is not None

    conflicting = _sample_record(protocol_id="proto-2", project_id="proj-1", digest="other")
    with pytest.raises(ProtocolValidationError) as exc:
        store.save(conflicting)
    assert "Idempotency conflict" in str(exc.value)
    assert store.get("proto-2") is None
    assert store.get_by_project_id("proj-1").protocol_id == "proto-1"


def test_pg_command_ledger_idempotency_conflict_lease_and_events(pg_dsn):
    ledger = PgCommandLedger(pg_dsn)
    calls = []

    def execute(_run_id):
        calls.append(_run_id)
        return {"run_id": "exec-a", "status": "succeeded"}

    approve_run(ledger, "cmd-a", "sha-a")
    run, receipt, created = ledger.run_command("cmd-a", WS, execute, content_sha256="sha-a")
    assert created is True and len(calls) == 1
    assert run["state"] == "succeeded" and run["receipt_ref"] == "exec-a"

    replay_run, replay_receipt, replay_created = ledger.run_command(
        "cmd-a", WS, execute, content_sha256="sha-a"
    )
    assert replay_created is False
    assert replay_run["run_id"] == run["run_id"]
    assert replay_receipt == receipt
    assert len(calls) == 1

    with pytest.raises(LedgerConflict) as exc:
        ledger.run_command("cmd-a", "ws-other", execute, content_sha256="sha-a")
    assert exc.value.code == "CommandIdConflict" and exc.value.status_code == 409

    def reject(_run_id):
        from veta_engine.pg import PreExecutionValidationError

        raise PreExecutionValidationError("unmet dependencies")

    approve_run(ledger, "cmd-rejected", "sha-rejected")
    with pytest.raises(ProtocolValidationError):
        ledger.run_command("cmd-rejected", WS, reject, content_sha256="sha-rejected")
    assert _fetch_run(pg_dsn, "cmd-rejected") is None

    assert ledger.acquire_lease(run["run_id"], "worker-a", 0) == 1
    with pytest.raises(LedgerConflict) as exc:
        ledger.acquire_lease(run["run_id"], "worker-b", 0)
    assert exc.value.code == "Superseded" and exc.value.status_code == 409

    ledger.append_event(run["run_id"], 1, 1, "task_started", state="running")
    ledger.append_event(run["run_id"], 2, 1, "task_progress")
    with pytest.raises(LedgerConflict) as exc:
        ledger.append_event(run["run_id"], 1, 1, "replay")
    assert exc.value.code == "StaleSequence" and exc.value.status_code == 409
    with pytest.raises(LedgerConflict) as exc:
        ledger.append_event(run["run_id"], 3, 0, "stale_epoch")
    assert exc.value.code == "Superseded" and exc.value.status_code == 409
    ledger.append_event(run["run_id"], 3, 1, "task_finished", state="succeeded")

    with psycopg.connect(pg_dsn) as conn:
        rows = conn.execute(
            "SELECT sequence_no, epoch, event_type FROM engine.audit_events WHERE run_id = %s ORDER BY sequence_no",
            (run["run_id"],),
        ).fetchall()
    assert rows == [(1, 1, "task_started"), (2, 1, "task_progress"), (3, 1, "task_finished")]

    runs, fetched_at = ledger.list_runs(WS, 200)
    assert [r["command_id"] for r in runs] == ["cmd-a"]
    assert runs[0]["state"] == "succeeded"
    assert runs[0]["receipt_ref"] == "exec-a"
    assert UTC_INSTANT_RE.match(fetched_at)
    assert UTC_INSTANT_RE.match(runs[0]["started_at"])


def test_pg_ledger_concurrent_identical_command_runs_once(pg_dsn):
    ledger = PgCommandLedger(pg_dsn)
    approve_run(ledger, "cmd-concurrent", "sha-concurrent")
    barrier = threading.Barrier(2)
    results = []
    calls = []

    def worker():
        barrier.wait()
        results.append(
            ledger.run_command(
                "cmd-concurrent",
                WS,
                lambda _run_id: (calls.append(_run_id), {"run_id": "exec-c", "status": "succeeded"})[1],
                content_sha256="sha-concurrent",
            )
        )

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert len(calls) == 1
    assert len({r[0]["run_id"] for r in results}) == 1
    assert sorted(r[2] for r in results) == [False, True]


def test_rehydrate_keeps_terminal_and_pending_and_fences_running(pg_dsn):
    ledger = PgCommandLedger(pg_dsn)
    approve_run(ledger, "cmd-terminal", "sha-terminal")
    run, _receipt, created = ledger.run_command(
        "cmd-terminal", WS, lambda _run_id: {"run_id": "exec-term", "status": "succeeded"},
        content_sha256="sha-terminal",
    )
    assert created is True
    _insert_raw_run(pg_dsn, "run-pending-1", "cmd-pending", "queued", lease_epoch=0)
    _insert_raw_run(pg_dsn, "run-inflight-1", "cmd-inflight", "running", lease_epoch=3)

    counts = ledger.rehydrate()
    assert counts == {"pending": 1, "unknown": 1, "terminal": 1}

    terminal = _fetch_run(pg_dsn, "cmd-terminal")
    assert terminal["state"] == "succeeded"
    assert terminal["receipt_ref"] == "exec-term"
    assert terminal["lease_epoch"] == 0
    pending = _fetch_run(pg_dsn, "cmd-pending")
    assert pending["state"] == "queued"
    assert pending["lease_epoch"] == 0
    inflight = _fetch_run(pg_dsn, "cmd-inflight")
    assert inflight["state"] == "unknown"
    assert inflight["lease_epoch"] == 4
    assert inflight["receipt_json"] is None and inflight["ended_at"] is None

    # Second startup is idempotent: already-unknown rows are not fenced again.
    assert ledger.rehydrate() == {"pending": 1, "unknown": 1, "terminal": 1}
    assert _fetch_run(pg_dsn, "cmd-inflight")["lease_epoch"] == 4
    assert _fetch_run(pg_dsn, "cmd-terminal") == terminal


def test_e2e_recreation_terminal_unchanged_claimed_unknown_executor_not_recalled(
    pg_dsn, monkeypatch, caplog
):
    import veta_engine.api as api

    command_terminal = f"cmd-term-{uuid.uuid4().hex[:8]}"
    command_inflight = f"cmd-inflight-{uuid.uuid4().hex[:8]}"
    executor_calls = []
    real_run_task = MockExecutor.run_task

    def counting_run_task(self, protocol_record, task):
        executor_calls.append(task.task_key)
        return real_run_task(self, protocol_record, task)

    monkeypatch.setattr(MockExecutor, "run_task", counting_run_task)
    try:
        with monkeypatch.context() as patch_env:
            patch_env.setenv("VETA_ENGINE_DSN", pg_dsn)
            patch_env.delenv("VETA_ENGINE_DB", raising=False)
            patch_env.delenv("VETA_ENGINE_LEDGER_DB", raising=False)
            importlib.reload(api)
            client = TestClient(api.app)
            info = _approve_protocol(client, f"proj-pg-{uuid.uuid4().hex[:8]}")

            submitted = _submit_command(client, info, command_terminal)
            assert submitted.status_code == 200, submitted.text
            receipt = submitted.json()["receipt"]
            assert len(api.engine_protocol.executor.executed_runs) == 1
            assert len(executor_calls) == 1
            terminal_before = _fetch_run(pg_dsn, command_terminal)
            assert terminal_before["state"] == "succeeded"

            # A second command claimed by a worker that died before recording an outcome.
            _insert_raw_run(
                pg_dsn,
                f"run-inflight-{uuid.uuid4().hex[:8]}",
                command_inflight,
                "running",
                lease_epoch=1,
                protocol_id=info["protocol_id"],
                task_key="context_repo_inventory",
            )

            caplog.clear()
            executor_calls.clear()
            with caplog.at_level(logging.INFO):
                importlib.reload(api)
            assert len(api.engine_protocol.executor.executed_runs) == 0
            assert executor_calls == []
            rehydrate_lines = [
                r.getMessage() for r in caplog.records if r.name == "veta_engine"
            ]
            assert "REHYDRATE pending=0 unknown=1 terminal=1" in rehydrate_lines

            assert _fetch_run(pg_dsn, command_terminal) == terminal_before
            inflight = _fetch_run(pg_dsn, command_inflight)
            assert inflight["state"] == "unknown"
            assert inflight["lease_epoch"] == 2

            recreated = TestClient(api.app)
            replay_inflight = _submit_command(recreated, info, command_inflight, approve=False)
            assert replay_inflight.status_code == 409, replay_inflight.text
            assert "unknown" in replay_inflight.json()["detail"]
            assert len(api.engine_protocol.executor.executed_runs) == 0

            replay_terminal = _submit_command(recreated, info, command_terminal, approve=False)
            assert replay_terminal.status_code == 200, replay_terminal.text
            assert replay_terminal.json()["receipt"] == receipt
            assert len(api.engine_protocol.executor.executed_runs) == 0
            assert executor_calls == []
            assert _fetch_run(pg_dsn, command_terminal) == terminal_before
    finally:
        importlib.reload(api)
