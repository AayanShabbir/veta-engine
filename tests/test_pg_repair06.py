"""Repair-06: an executor-raised PreExecutionValidationError must not release a claim."""
import uuid

import pytest
from fastapi.testclient import TestClient

from veta_engine.protocol import PreExecutionValidationError

AUTH_HEADERS = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": "ws-vetaos-2026",
}
FREE_TASK = "context_repo_inventory"


def _approve_protocol(client, project_id):
    intake = client.post(
        "/engine/v1/projects/intake",
        json={
            "project_id": project_id,
            "title": "Repair-06 executor marker project",
            "project_type": "software",
            "declared_intent": "Verify executor-raised marker never releases a claim",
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


class _CountingMarkerExecutor:
    def __init__(self, side_effect_path):
        self.side_effect_path = side_effect_path
        self.calls = 0

    def run_task(self, protocol_record, task):
        self.calls += 1
        with open(self.side_effect_path, "a") as f:
            f.write("side-effect\n")
        raise PreExecutionValidationError("executor-raised marker after side effect")


def test_executor_raised_pre_execution_marker_never_releases_claim(
    backend, api_env, tmp_path, request
):
    if backend.name == "sqlite":
        request.applymarker(
            pytest.mark.xfail(
                strict=True,
                reason="pre-existing SQLite ledger rollback; carried to P4b-2",
            )
        )
    api = api_env
    client = TestClient(api.app)
    info = _approve_protocol(client, f"proj-r06-{uuid.uuid4().hex[:8]}")
    command_id = f"cmd-r06-{uuid.uuid4().hex[:8]}"
    payload = {
        "task_key": FREE_TASK,
        "protocol_id": info["protocol_id"],
        "protocol_digest": info["protocol_digest"],
        "command_id": command_id,
    }
    side_effect_path = tmp_path / "side_effects.log"
    executor = _CountingMarkerExecutor(side_effect_path)
    api.engine_protocol.executor = executor

    first = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
    resubmit = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)

    side_effects = side_effect_path.read_text().splitlines() if side_effect_path.exists() else []
    assert first.status_code == 400, first.text
    assert len(side_effects) == 1, f"side effect ran {len(side_effects)} times (resubmit={resubmit.status_code})"
    assert executor.calls == 1, f"executor called {executor.calls} times (resubmit={resubmit.status_code})"
