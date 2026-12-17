"""Shared test setup helpers for P4b-2 command approval binding."""
import hashlib
import json

AUTH_HEADERS = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": "ws-vetaos-2026",
}


def content_digest(payload):
    content = {
        "task_key": payload.get("task_key"),
        "command": payload.get("command"),
        "protocol_id": payload.get("protocol_id"),
        "protocol_digest": payload.get("protocol_digest"),
    }
    raw = json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def approve_submit(client, command_id, payload, headers=AUTH_HEADERS):
    response = client.post(
        f"/engine/v1/commands/{command_id}/approval",
        json={"approved_digest": content_digest(payload)},
        headers=headers,
    )
    assert response.status_code == 200, response.text
    return response.json()


def approve_run(ledger, command_id, digest, workspace_id="ws-vetaos-2026"):
    ledger.approve_command(command_id, digest, "aayan", workspace_id)
    return digest


def approve_content(client, task_key, command, protocol_id, protocol_digest, headers=AUTH_HEADERS):
    digest = content_digest(
        {
            "task_key": task_key,
            "command": command,
            "protocol_id": protocol_id,
            "protocol_digest": protocol_digest,
        }
    )
    response = client.post(
        "/engine/v1/approvals/content",
        json={"approved_digest": digest},
        headers=headers,
    )
    assert response.status_code == 200, response.text
    return digest
