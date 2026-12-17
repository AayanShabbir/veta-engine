"""P4b-2 repair r3: bad approval TTL refuses startup; reserved content: command_id refused on submit."""
import hashlib
import importlib
import json
import uuid

from fastapi.testclient import TestClient

from veta_engine.protocol import ProtocolValidationError

WS = "ws-vetaos-2026"
AUTH_HEADERS = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": WS,
}
TASK = "context_repo_inventory"


def _digest(task_key, command, protocol_id, protocol_digest):
    """Independent implementation of the spec's canonical JSON digest."""
    content = {
        "task_key": task_key,
        "command": command,
        "protocol_id": protocol_id,
        "protocol_digest": protocol_digest,
    }
    raw = json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _intake_and_approve_protocol(client, prefix):
    intake = client.post(
        "/engine/v1/projects/intake",
        json={
            "project_id": f"{prefix}-{uuid.uuid4().hex[:8]}",
            "title": "Repair r3 project",
            "project_type": "software",
            "declared_intent": "Reject invalid TTL config and reserved content: command_id",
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


def _approval_rows(backend, command_id, columns):
    cols = ", ".join(columns)
    if backend.name == "postgres":
        import psycopg

        with psycopg.connect(backend.dsn) as conn:
            return conn.execute(
                f"SELECT {cols} FROM engine.command_approvals WHERE command_id = %s",
                (command_id,),
            ).fetchall()
    import sqlite3

    conn = sqlite3.connect(backend.ledger_db)
    try:
        return conn.execute(
            f"SELECT {cols} FROM command_approvals WHERE command_id = ?;", (command_id,)
        ).fetchall()
    finally:
        conn.close()


def test_invalid_approval_ttl_refuses_startup(backend, monkeypatch):
    import veta_engine.api as api

    backend.configure_env(monkeypatch)
    bad = []
    try:
        for raw in ("inf", "-inf", "nan", "0", "-5", "abc"):
            monkeypatch.setenv("VETA_APPROVAL_TTL_S", raw)
            raised = None
            try:
                importlib.reload(api)
            except Exception as exc:
                raised = exc
            if not (
                isinstance(raised, ProtocolValidationError)
                and "VETA_APPROVAL_TTL_S" in str(raised)
            ):
                bad.append((raw, repr(raised)))
    finally:
        monkeypatch.delenv("VETA_APPROVAL_TTL_S", raising=False)
        for key in ("VETA_ENGINE_DSN", "VETA_ENGINE_DB", "VETA_ENGINE_LEDGER_DB"):
            monkeypatch.delenv(key, raising=False)
        importlib.reload(api)
    assert not bad, f"VETA_APPROVAL_TTL_S values not refused at startup: {bad}"


def test_command_id_submit_rejects_reserved_content_namespace(backend, api_env):
    api = api_env
    client = TestClient(api.app)
    info = _intake_and_approve_protocol(client, "proj-submit-ns")
    digest = _digest(TASK, None, info["protocol_id"], info["protocol_digest"])
    approved = client.post(
        "/engine/v1/approvals/content",
        json={"approved_digest": digest},
        headers=AUTH_HEADERS,
    )
    assert approved.status_code == 200, approved.text
    reserved_key = f"content:{WS}:{digest}"

    before = len(api.engine_protocol.executor.executed_runs)
    response = client.post(
        "/engine/v1/tasks/submit",
        json={
            "task_key": TASK,
            "protocol_id": info["protocol_id"],
            "protocol_digest": info["protocol_digest"],
            "command_id": reserved_key,
        },
        headers=AUTH_HEADERS,
    )
    assert response.status_code == 400, (
        f"reserved content: command_id accepted on submit: {response.status_code} {response.text}"
    )
    assert "reserved" in response.json()["detail"]
    assert len(api.engine_protocol.executor.executed_runs) - before == 0
    rows = _approval_rows(backend, reserved_key, ["consumed_at"])
    assert len(rows) == 1 and rows[0][0] is None
