import pytest
import time
from fastapi.testclient import TestClient
from veta_engine.api import app, store, session_service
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

def test_unauthorized_missing_token():
    """Requests without token must fail with 401."""
    payload = {
        "project_id": "proj-no-token",
        "title": "No token project",
        "project_type": "software",
        "declared_intent": "Testing missing auth token"
    }
    resp = client.post("/engine/v1/projects/intake", json=payload, headers={"X-Workspace-Id": "ws-vetaos-2026"})
    assert resp.status_code == 401
    assert "Authentication required" in resp.json()["detail"]

def test_unauthorized_invalid_unknown_token():
    """Unrecognized session token must fail with 401."""
    payload = {
        "project_id": "proj-invalid-token",
        "title": "Invalid token project",
        "project_type": "software",
        "declared_intent": "Testing unknown auth token"
    }
    # Test via X-Session-Token
    r1 = client.post(
        "/engine/v1/projects/intake",
        json=payload,
        headers={"X-Session-Token": "sess-unknown-hacker-999", "X-Workspace-Id": "ws-vetaos-2026"}
    )
    assert r1.status_code == 401
    assert "Invalid session token" in r1.json()["detail"]

    # Test via Authorization Bearer
    r2 = client.post(
        "/engine/v1/projects/intake",
        json=payload,
        headers={"Authorization": "Bearer fake-bearer-token", "X-Workspace-Id": "ws-vetaos-2026"}
    )
    assert r2.status_code == 401
    assert "Invalid session token" in r2.json()["detail"]

def test_unauthorized_expired_token():
    """Expired session token must fail with 401."""
    payload = {
        "project_id": "proj-expired-token",
        "title": "Expired token project",
        "project_type": "software",
        "declared_intent": "Testing expired auth token"
    }
    resp = client.post(
        "/engine/v1/projects/intake",
        json=payload,
        headers={"X-Session-Token": "sess-expired-token-999", "X-Workspace-Id": "ws-vetaos-2026"}
    )
    assert resp.status_code == 401
    assert "Session token expired" in resp.json()["detail"]

def test_forbidden_missing_workspace_header():
    """Valid token without workspace header must fail with 403."""
    payload = {
        "project_id": "proj-no-ws",
        "title": "No workspace header",
        "project_type": "software",
        "declared_intent": "Testing missing workspace header"
    }
    resp = client.post(
        "/engine/v1/projects/intake",
        json=payload,
        headers={"X-Session-Token": "veta-sk-valid-token-12345"}
    )
    assert resp.status_code == 403
    assert "Workspace authorization required" in resp.json()["detail"]

def test_forbidden_workspace_acl_denial():
    """Valid session token attempting to access workspace outside its ACL must fail with 403."""
    payload = {
        "project_id": "proj-forbidden-ws",
        "title": "Forbidden workspace access",
        "project_type": "software",
        "declared_intent": "Testing ACL breach"
    }
    # 'sess-restricted-worker' is only permitted for 'ws-restricted-alpha'
    resp = client.post(
        "/engine/v1/projects/intake",
        json=payload,
        headers={"X-Session-Token": "sess-restricted-worker", "X-Workspace-Id": "ws-vetaos-2026"}
    )
    assert resp.status_code == 403
    assert "is not authorized for workspace" in resp.json()["detail"]

def test_permitted_tokens_both_x_session_token_and_bearer():
    """Valid tokens via X-Session-Token and Bearer in permitted workspaces succeed."""
    # 1. Bearer token
    payload_bearer = {
        "project_id": "proj-auth-bearer",
        "title": "Bearer Auth Project",
        "project_type": "software",
        "declared_intent": "Testing Bearer authorization header",
        "acceptance_criteria": ["Bearer authenticated"]
    }
    r_bearer = client.post(
        "/engine/v1/projects/intake",
        json=payload_bearer,
        headers={
            "Authorization": "Bearer veta-sk-valid-token-12345",
            "X-Workspace-Id": "ws-restricted-alpha"
        }
    )
    assert r_bearer.status_code == 201
    data_bearer = r_bearer.json()
    assert data_bearer["status"] == "intake_accepted"
    assert data_bearer["principal_id"] == "aayan"
    assert data_bearer["workspace_id"] == "ws-restricted-alpha"

    # 2. X-Session-Token header
    payload_token = {
        "project_id": "proj-auth-token-hdr",
        "title": "X-Session-Token Project",
        "project_type": "software",
        "declared_intent": "Testing X-Session-Token header",
        "acceptance_criteria": ["Header authenticated"]
    }
    r_token = client.post(
        "/engine/v1/projects/intake",
        json=payload_token,
        headers={
            "X-Session-Token": "sess-restricted-worker",
            "X-Workspace-Id": "ws-restricted-alpha"
        }
    )
    assert r_token.status_code == 201
    data_token = r_token.json()
    assert data_token["status"] == "intake_accepted"
    assert data_token["principal_id"] == "worker-restricted"
    assert data_token["workspace_id"] == "ws-restricted-alpha"

def test_reject_direct_task_submissions_lacking_approved_protocol_binding():
    """
    Requirement 3: Reject direct task submissions that lack an approved protocol binding.
    """
    headers = {
        "X-Session-Token": "veta-sk-valid-token-12345",
        "X-Workspace-Id": "ws-restricted-alpha"
    }

    # Case A: Missing protocol_id / protocol_digest entirely -> 400
    r_missing = client.post(
        "/engine/v1/tasks/submit",
        json={"task_key": "context_repo_inventory"},
        headers=headers
    )
    assert r_missing.status_code == 400
    assert "missing required protocol binding" in r_missing.json()["detail"]

    # Case B: Non-existent protocol_id -> 404
    r_nonexistent = client.post(
        "/engine/v1/tasks/submit",
        json={
            "task_key": "context_repo_inventory",
            "protocol_id": "proto-nonexistent-123",
            "protocol_digest": "dummy-digest-123"
        },
        headers=headers
    )
    assert r_nonexistent.status_code == 404
    assert "not found" in r_nonexistent.json()["detail"]

    # Now create an actual project protocol intake
    intake_res = client.post(
        "/engine/v1/projects/intake",
        json={
            "project_id": "proj-binding-test",
            "title": "Protocol Binding Test",
            "project_type": "software",
            "declared_intent": "Enforce protocol binding check"
        },
        headers=headers
    )
    assert intake_res.status_code == 201
    proto_info = intake_res.json()
    proto_id = proto_info["protocol_id"]
    proto_digest = proto_info["protocol_digest"]

    # Case C: Valid protocol exists, but NOT approved yet (awaiting_approval) -> 400
    r_unapproved = client.post(
        "/engine/v1/tasks/submit",
        json={
            "task_key": "context_repo_inventory",
            "protocol_id": proto_id,
            "protocol_digest": proto_digest
        },
        headers=headers
    )
    assert r_unapproved.status_code == 400
    assert "has not been approved" in r_unapproved.json()["detail"]

    # Case D: Tampered / mismatched protocol digest -> 400
    r_tampered = client.post(
        "/engine/v1/tasks/submit",
        json={
            "task_key": "context_repo_inventory",
            "protocol_id": proto_id,
            "protocol_digest": "tampered_digest_abcdef0123456789"
        },
        headers=headers
    )
    assert r_tampered.status_code == 400
    assert "supplied protocol_digest does not match" in r_tampered.json()["detail"]

    # Now approve the protocol properly
    appr_res = client.post(
        f"/engine/v1/protocols/{proto_id}/approval",
        json={"approved_digest": proto_digest, "approver": "aayan"},
        headers=headers
    )
    assert appr_res.status_code == 200

    # Case E: Cross-workspace access attempt -> 403
    cross_headers = {
        "X-Session-Token": "sess-aayan-01",
        "X-Workspace-Id": "ws-vetaos-2026" # Different workspace
    }
    r_cross = client.post(
        "/engine/v1/tasks/submit",
        json={
            "task_key": "context_repo_inventory",
            "protocol_id": proto_id,
            "protocol_digest": proto_digest
        },
        headers=cross_headers
    )
    assert r_cross.status_code == 403
    assert "belongs to another workspace" in r_cross.json()["detail"]

    # Case F: Task not in DAG -> 404
    r_fake_task = client.post(
        "/engine/v1/tasks/submit",
        json={
            "task_key": "arbitrary_backdoor_command",
            "protocol_id": proto_id,
            "protocol_digest": proto_digest
        },
        headers=headers
    )
    assert r_fake_task.status_code == 404
    assert "not part of protocol DAG" in r_fake_task.json()["detail"]

    # Case G: Valid approved protocol binding with authorized workspace and task -> 200 OK
    _approve_content(client, headers, "context_repo_inventory", proto_id, proto_digest)
    r_success = client.post(
        "/engine/v1/tasks/submit",
        json={
            "task_key": "context_repo_inventory",
            "protocol_id": proto_id,
            "protocol_digest": proto_digest
        },
        headers=headers
    )
    assert r_success.status_code == 200
    res_data = r_success.json()
    assert res_data["status"] == "submitted_and_executed"
    assert res_data["protocol_binding"]["protocol_id"] == proto_id
    assert res_data["task_key"] == "context_repo_inventory"
    assert res_data["receipt"]["status"] == "succeeded"
