"""Repair-04: a pre-run store.save validation and any pre-executor rejection must
reach the ledger as PreExecutionValidationError and leave every ledger table
(including ledger_meta) unchanged, on both backends."""
import json
import uuid

from fastapi.testclient import TestClient

from approval_support import approve_submit
from veta_engine.protocol import ProtocolValidationError

AUTH_HEADERS = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": "ws-vetaos-2026",
}
FREE_TASK = "context_repo_inventory"
UNMET_TASK = "architecture_spec_plan"
LEDGER_TABLES = ("audit_events", "engine_runs", "ledger_meta")


def _approve_protocol(client, project_id):
    intake = client.post(
        "/engine/v1/projects/intake",
        json={
            "project_id": project_id,
            "title": "Repair-04 pre-execution rejection project",
            "project_type": "software",
            "declared_intent": "Verify pre-execution rejection leaves no trace",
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


def _ledger_snapshot(backend):
    if backend.name == "postgres":
        import psycopg

        with psycopg.connect(backend.dsn) as conn:
            tables = [
                row[0]
                for row in conn.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'engine' AND table_name = ANY(%s) ORDER BY table_name",
                    (list(LEDGER_TABLES),),
                )
            ]
            snapshot = {}
            for table in tables:
                cur = conn.execute(f"SELECT * FROM engine.{table};")
                columns = [desc.name for desc in cur.description]
                rows = [list(row) for row in cur.fetchall()]
                rows.sort(key=lambda row: json.dumps(row, sort_keys=True, default=str))
                snapshot[table] = {"columns": columns, "rows": rows}
            return snapshot
    import sqlite3

    conn = sqlite3.connect(backend.ledger_db)
    try:
        snapshot = {}
        for table in LEDGER_TABLES:
            cur = conn.execute(f"SELECT * FROM {table};")
            columns = [desc[0] for desc in cur.description]
            rows = [list(row) for row in cur.fetchall()]
            rows.sort(key=lambda row: json.dumps(row, sort_keys=True, default=str))
            snapshot[table] = {"columns": columns, "rows": rows}
        return snapshot
    finally:
        conn.close()


def test_pre_run_store_validation_rejection_releases_claim_and_resubmit_runs_once(
    backend, api_env
):
    api = api_env
    client = TestClient(api.app)
    info = _approve_protocol(client, f"proj-f1-{uuid.uuid4().hex[:8]}")
    command_id = f"cmd-f1-{uuid.uuid4().hex[:8]}"
    payload = {
        "task_key": FREE_TASK,
        "protocol_id": info["protocol_id"],
        "protocol_digest": info["protocol_digest"],
        "command_id": command_id,
    }
    approve_submit(client, command_id, payload)

    store = api.engine_protocol.store
    original_save = store.save

    def faulty_save(record):
        if any(t.status.value == "running" for t in record.tasks):
            raise ProtocolValidationError("injected pre-executor validation at store.save")
        return original_save(record)

    before_runs = len(api.engine_protocol.executor.executed_runs)
    store.save = faulty_save
    rejected = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
    store.save = original_save
    row_after_rejection = backend.run_rows(command_id, ["state", "receipt_json"])
    resubmit = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
    replay = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
    calls_total = len(api.engine_protocol.executor.executed_runs) - before_runs
    final_row = backend.run_rows(command_id, ["state", "receipt_ref"])

    assert rejected.status_code == 400, rejected.text
    assert rejected.json()["detail"] == "injected pre-executor validation at store.save"
    assert row_after_rejection == [], f"rejected submit persisted a row: {row_after_rejection}"
    assert resubmit.status_code == 200, resubmit.text
    assert replay.status_code == 200, replay.text
    assert replay.json()["receipt"] == resubmit.json()["receipt"]
    assert calls_total == 1, f"expected the resubmit to run exactly once, got {calls_total}"
    assert len(final_row) == 1
    assert final_row[0][0] == "succeeded"
    assert final_row[0][1] == resubmit.json()["receipt"]["run_id"]


def test_rejected_submit_leaves_every_ledger_table_unchanged(backend, api_env):
    api = api_env
    client = TestClient(api.app)
    info = _approve_protocol(client, f"proj-f2-{uuid.uuid4().hex[:8]}")
    command_id = f"cmd-f2-{uuid.uuid4().hex[:8]}"
    payload = {
        "task_key": UNMET_TASK,
        "protocol_id": info["protocol_id"],
        "protocol_digest": info["protocol_digest"],
        "command_id": command_id,
    }
    approve_submit(client, command_id, payload)

    before = _ledger_snapshot(backend)
    rejected = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
    after = _ledger_snapshot(backend)
    calls = len(api.engine_protocol.executor.executed_runs)

    assert rejected.status_code == 400, rejected.text
    assert calls == 0, "executor ran on a rejected submit"
    changed = {table: (before[table], after[table]) for table in before if before[table] != after.get(table)}
    assert after == before, f"rejected submit changed ledger tables: {changed}"
