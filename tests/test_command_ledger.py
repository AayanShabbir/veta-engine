import threading
import uuid

import pytest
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
            "title": "Command ledger project",
            "project_type": "software",
            "declared_intent": "Verify command ledger idempotency",
        },
        headers=AUTH_HEADERS,
    )
    assert intake.status_code == 201, intake.text
    info = intake.json()
    approval = client.post(
        f"/engine/v1/protocols/{info['protocol_id']}/approval",
        json={"approved_digest": info["protocol_digest"], "approver": "aayan"},
        headers=AUTH_HEADERS,
    )
    assert approval.status_code == 200, approval.text
    return info


def _concurrent_identical_submits(protocol_id, protocol_digest, command_id):
    import veta_engine.api as api

    barrier = threading.Barrier(2)
    responses = [None, None]

    def submit(index):
        client = TestClient(api.app)
        payload = {
            "task_key": "context_repo_inventory",
            "protocol_id": protocol_id,
            "protocol_digest": protocol_digest,
            "command_id": command_id,
        }
        barrier.wait()
        responses[index] = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)

    threads = [threading.Thread(target=submit, args=(i,)) for i in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return responses


@pytest.fixture
def file_ledger(tmp_path, monkeypatch):
    """Use an isolated file-backed ledger at head; on base there is no ledger to patch."""
    import veta_engine.api as api

    if not hasattr(api, "command_ledger"):
        yield None
        return
    from veta_engine.ledger import SQLiteCommandLedger

    ledger = SQLiteCommandLedger(str(tmp_path / "ledger.db"))
    monkeypatch.setattr(api, "command_ledger", ledger)
    yield ledger


def test_e_two_runs_for_one_id(file_ledger):
    """E: two identical concurrent submits for one command_id must create exactly one run."""
    import veta_engine.api as api

    client = TestClient(api.app)
    project_id = f"proj-red-{uuid.uuid4().hex[:8]}"
    command_id = f"cmd-{uuid.uuid4().hex[:8]}"
    info = _approve_protocol(client, project_id)

    responses = _concurrent_identical_submits(info["protocol_id"], info["protocol_digest"], command_id)

    assert all(r is not None and r.status_code == 200 for r in responses), [getattr(r, "text", None) for r in responses]
    run_ids = [r.json()["receipt"]["run_id"] for r in responses]
    assert len(set(run_ids)) == 1, f"E: two runs for one ID: {run_ids}"
