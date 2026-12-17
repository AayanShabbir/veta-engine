import pytest
from fastapi.testclient import TestClient
from veta_engine.api import app, store
from veta_engine.protocol import command_content_sha256

client = TestClient(app)


def _approve_content(client, headers, task_key, protocol_id, protocol_digest):
    digest = command_content_sha256(task_key, None, protocol_id, protocol_digest)
    resp = client.post(
        "/engine/v1/approvals/content",
        json={"approved_digest": digest},
        headers=headers,
    )
    assert resp.status_code == 200, resp.text

def test_health_endpoints():
    r1 = client.get("/health/ready")
    assert r1.status_code == 200
    assert r1.json()["status"] == "ready"

    r2 = client.get("/health/live")
    assert r2.status_code == 200
    assert r2.json()["status"] == "live"

def test_api_requires_session_and_workspace_auth():
    payload = {
        "project_id": "proj-auth-1",
        "title": "Auth test",
        "project_type": "software",
        "declared_intent": "Testing auth gate"
    }
    # No headers -> 401
    r = client.post("/engine/v1/projects/intake", json=payload)
    assert r.status_code == 401

    # Session only -> 403 (missing workspace)
    r2 = client.post("/engine/v1/projects/intake", json=payload, headers={"X-Veta-Session": "sess-123"})
    assert r2.status_code == 403

def test_full_project_intake_approval_and_execution_lifecycle():
    headers = {
        "X-Veta-Session": "sess-aayan-01",
        "X-Workspace-Id": "ws-vetaos-2026"
    }
    payload = {
        "project_id": "proj-engine-e2e",
        "title": "Build Autonomous Engine",
        "project_type": "software",
        "declared_intent": "Create engine protocol daemon",
        "repositories": ["AayanShabbir/veta-engine"],
        "acceptance_criteria": ["Containerized", "FastAPI Daemon passing"]
    }

    # 1. Intake project
    res = client.post("/engine/v1/projects/intake", json=payload, headers=headers)
    assert res.status_code == 201
    data = res.json()
    assert data["status"] == "intake_accepted"
    proto_id = data["protocol_id"]
    proto_digest = data["protocol_digest"]
    assert data["state"] == "awaiting_approval"
    assert len(data["tasks"]) == 7  # 7-stage software pipeline

    # 2. Try executing task before approval -> fails closed
    _approve_content(client, headers, "context_repo_inventory", proto_id, proto_digest)
    r_exec = client.post(
        f"/engine/v1/protocols/{proto_id}/tasks/context_repo_inventory/execute",
        headers=headers
    )
    assert r_exec.status_code == 400
    assert "awaiting human approval" in r_exec.json()["detail"]

    # 3. Approve protocol with exact digest
    r_appr = client.post(
        f"/engine/v1/protocols/{proto_id}/approval",
        json={"approved_digest": proto_digest, "approver": "aayan"},
        headers=headers
    )
    assert r_appr.status_code == 200
    assert r_appr.json()["status"] == "approved"

    # 4. Try executing second task before predecessor -> fails closed
    _approve_content(client, headers, "architecture_spec_plan", proto_id, proto_digest)
    r_exec_dep = client.post(
        f"/engine/v1/protocols/{proto_id}/tasks/architecture_spec_plan/execute",
        headers=headers
    )
    assert r_exec_dep.status_code == 400
    assert "Unmet dependencies" in r_exec_dep.json()["detail"]

    # 5. Execute root task -> succeeds
    _approve_content(client, headers, "context_repo_inventory", proto_id, proto_digest)
    r_exec_ok = client.post(
        f"/engine/v1/protocols/{proto_id}/tasks/context_repo_inventory/execute",
        headers=headers
    )
    assert r_exec_ok.status_code == 200
    assert r_exec_ok.json()["status"] == "executed"
    assert r_exec_ok.json()["receipt"]["status"] == "succeeded"

    # 6. Check state readback
    r_get = client.get(f"/engine/v1/protocols/{proto_id}", headers=headers)
    assert r_get.status_code == 200
    t0 = r_get.json()["tasks"][0]
    assert t0["task_key"] == "context_repo_inventory"
    assert t0["status"] == "succeeded"
