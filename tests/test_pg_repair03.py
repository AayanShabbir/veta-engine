"""Repair-03: a pre-executor protocol validation rejection must persist nothing
on both backends (E6/P4a F2), so a resubmit with the same command_id runs once."""
import importlib
import sqlite3
import uuid

import psycopg
from psycopg.rows import dict_row
from fastapi.testclient import TestClient

from approval_support import approve_content, approve_submit

AUTH_HEADERS = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": "ws-vetaos-2026",
}
UNMET_TASK = "architecture_spec_plan"
PREDECESSOR_TASK = "context_repo_inventory"


def _approve_protocol(client, project_id):
    intake = client.post(
        "/engine/v1/projects/intake",
        json={
            "project_id": project_id,
            "title": "Repair-03 validation rejection project",
            "project_type": "software",
            "declared_intent": "Verify pre-execution validation rejection persists nothing",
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


def _run_scenario(client, info, command_id, before_runs, observe_after_rejection):
    import veta_engine.api as api

    payload = {
        "task_key": UNMET_TASK,
        "protocol_id": info["protocol_id"],
        "protocol_digest": info["protocol_digest"],
        "command_id": command_id,
    }
    approve_submit(client, command_id, payload)
    rejected = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
    calls_after_rejection = len(api.engine_protocol.executor.executed_runs) - before_runs
    rejected_state = observe_after_rejection()
    approve_content(client, PREDECESSOR_TASK, None, info["protocol_id"], info["protocol_digest"])
    predecessor = client.post(
        "/engine/v1/tasks/submit",
        json={
            "task_key": PREDECESSOR_TASK,
            "protocol_id": info["protocol_id"],
            "protocol_digest": info["protocol_digest"],
        },
        headers=AUTH_HEADERS,
    )
    accepted = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
    replay = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
    calls_total = len(api.engine_protocol.executor.executed_runs) - before_runs
    return (
        rejected,
        calls_after_rejection,
        rejected_state,
        predecessor,
        accepted,
        replay,
        calls_total,
    )


def _fetch_pg_run(dsn, command_id):
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        return conn.execute(
            "SELECT * FROM engine.engine_runs WHERE command_id = %s", (command_id,)
        ).fetchone()


def test_pg_pre_execution_validation_rejection_persists_nothing_and_resubmit_runs_once(
    pg_dsn, monkeypatch
):
    import veta_engine.api as api

    command_id = f"cmd-pg-f2-{uuid.uuid4().hex[:8]}"
    try:
        with monkeypatch.context() as patch_env:
            patch_env.setenv("VETA_ENGINE_DSN", pg_dsn)
            patch_env.delenv("VETA_ENGINE_DB", raising=False)
            patch_env.delenv("VETA_ENGINE_LEDGER_DB", raising=False)
            importlib.reload(api)
            client = TestClient(api.app)
            info = _approve_protocol(client, f"proj-pg-f2-{uuid.uuid4().hex[:8]}")
            before_runs = len(api.engine_protocol.executor.executed_runs)
            (
                rejected,
                calls_after_rejection,
                row_after_rejection,
                predecessor,
                accepted,
                replay,
                calls_total,
            ) = _run_scenario(
                client,
                info,
                command_id,
                before_runs,
                lambda: _fetch_pg_run(pg_dsn, command_id),
            )
            final_row = _fetch_pg_run(pg_dsn, command_id)
            accepted_body = accepted.json() if accepted.status_code == 200 else accepted.text
            replay_body = replay.json() if replay.status_code == 200 else replay.text
    finally:
        importlib.reload(api)

    assert rejected.status_code == 400, rejected.text
    assert calls_after_rejection == 0, "executor ran on a validation-rejected submit"
    assert row_after_rejection is None, f"rejected submit persisted a row: {row_after_rejection}"
    assert predecessor.status_code == 200, predecessor.text
    assert accepted.status_code == 200, f"resubmit after dependency: {accepted.status_code} {accepted_body}"
    assert replay.status_code == 200, replay.text
    assert replay_body["receipt"] == accepted_body["receipt"]
    assert calls_total == 2, f"expected predecessor + task once, got {calls_total}"
    assert final_row is not None
    assert final_row["state"] == "succeeded"
    assert final_row["receipt_ref"] == accepted_body["receipt"]["run_id"]


def test_sqlite_pre_execution_validation_rejection_persists_nothing_and_resubmit_runs_once(
    tmp_path, monkeypatch
):
    import veta_engine.api as api

    engine_db = tmp_path / "engine.db"
    ledger_db = tmp_path / "ledger.db"
    command_id = f"cmd-sqlite-f2-{uuid.uuid4().hex[:8]}"
    try:
        with monkeypatch.context() as patch_env:
            patch_env.delenv("VETA_ENGINE_DSN", raising=False)
            patch_env.setenv("VETA_ENGINE_DB", str(engine_db))
            patch_env.setenv("VETA_ENGINE_LEDGER_DB", str(ledger_db))
            importlib.reload(api)
            client = TestClient(api.app)
            info = _approve_protocol(client, f"proj-sqlite-f2-{uuid.uuid4().hex[:8]}")
            before_runs = len(api.engine_protocol.executor.executed_runs)

            def _sqlite_rows():
                conn = sqlite3.connect(ledger_db)
                try:
                    return conn.execute(
                        "SELECT state, receipt_ref FROM engine_runs WHERE command_id = ?;",
                        (command_id,),
                    ).fetchall()
                finally:
                    conn.close()

            (
                rejected,
                calls_after_rejection,
                rows_after_rejection,
                predecessor,
                accepted,
                replay,
                calls_total,
            ) = _run_scenario(
                client, info, command_id, before_runs, _sqlite_rows
            )
            rows = _sqlite_rows()
            accepted_body = accepted.json() if accepted.status_code == 200 else accepted.text
            replay_body = replay.json() if replay.status_code == 200 else replay.text
    finally:
        importlib.reload(api)

    assert rejected.status_code == 400, rejected.text
    assert calls_after_rejection == 0, "executor ran on a validation-rejected submit"
    assert rows_after_rejection == [], f"rejected submit persisted rows: {rows_after_rejection}"
    assert predecessor.status_code == 200, predecessor.text
    assert accepted.status_code == 200, f"resubmit after dependency: {accepted.status_code} {accepted_body}"
    assert replay.status_code == 200, replay.text
    assert replay_body["receipt"] == accepted_body["receipt"]
    assert calls_total == 2, f"expected predecessor + task once, got {calls_total}"
    assert len(rows) == 1, f"expected exactly one ledger row, got {rows}"
    assert rows[0][0] == "succeeded"
    assert rows[0][1] == accepted_body["receipt"]["run_id"]
