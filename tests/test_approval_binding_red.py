"""P4b-2 red: an approval for content A, then execution of content B (same command_id).

On the base commit the protocol approval gate accepts the protocol digest, and
the submit route accepts any command payload for that protocol, so content B runs.
The red assertion is the status-code check below (AssertionError on base).
"""
import uuid

from fastapi.testclient import TestClient

AUTH_HEADERS = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": "ws-vetaos-2026",
}


def _approve_protocol(client, project_id):
    intake = client.post(
        "/engine/v1/projects/intake",
        json={
            "project_id": project_id,
            "title": "Approval binding red project",
            "project_type": "software",
            "declared_intent": "Approval for content A",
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


def test_p4b2_red_changed_content_after_approval_is_rejected(backend, api_env):
    api = api_env
    client = TestClient(api.app)
    info = _approve_protocol(client, f"proj-p4b2-red-{uuid.uuid4().hex[:8]}")
    command_id = f"cmd-p4b2-red-{uuid.uuid4().hex[:8]}"
    before = len(api.engine_protocol.executor.executed_runs)
    response = client.post(
        "/engine/v1/tasks/submit",
        json={
            "task_key": "context_repo_inventory",
            "command": "content-B",
            "protocol_id": info["protocol_id"],
            "protocol_digest": info["protocol_digest"],
            "command_id": command_id,
        },
        headers=AUTH_HEADERS,
    )
    executed = len(api.engine_protocol.executor.executed_runs) - before
    assert response.status_code == 400, (
        f"execution of unapproved content B was accepted: {response.status_code} {response.text}"
    )
    assert executed == 0, f"executor ran {executed} times on rejected content"
