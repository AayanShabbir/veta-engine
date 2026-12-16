import importlib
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
            "title": "Postgres rehydration project",
            "project_type": "software",
            "declared_intent": "Verify Postgres ledger persistence across app recreation",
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


def test_dsn_ledger_record_survives_app_recreation(pg_dsn, monkeypatch):
    """Red on base: VETA_ENGINE_DSN is ignored, the ledger is :memory:, the recorded run is lost."""
    import veta_engine.api as api

    command_id = f"cmd-pg-{uuid.uuid4().hex[:8]}"
    try:
        with monkeypatch.context() as patch_env:
            patch_env.setenv("VETA_ENGINE_DSN", pg_dsn)
            patch_env.delenv("VETA_ENGINE_DB", raising=False)
            patch_env.delenv("VETA_ENGINE_LEDGER_DB", raising=False)
            importlib.reload(api)
            client = TestClient(api.app)
            info = _approve_protocol(client, f"proj-pg-{uuid.uuid4().hex[:8]}")
            submitted = client.post(
                "/engine/v1/tasks/submit",
                json={
                    "task_key": "context_repo_inventory",
                    "protocol_id": info["protocol_id"],
                    "protocol_digest": info["protocol_digest"],
                    "command_id": command_id,
                },
                headers=AUTH_HEADERS,
            )
            assert submitted.status_code == 200, submitted.text
            receipt = submitted.json()["receipt"]

            importlib.reload(api)
            recreated = TestClient(api.app)
            listing = recreated.get("/api/ledger/runs?limit=200", headers=AUTH_HEADERS)
            assert listing.status_code == 200, listing.text
            matching = [run for run in listing.json()["runs"] if run["command_id"] == command_id]
            assert len(matching) == 1, (
                "recorded command missing after app recreation with VETA_ENGINE_DSN"
            )
            assert matching[0]["state"] == "succeeded"
            assert matching[0]["receipt_ref"] == receipt["run_id"]
            protocol = recreated.get(
                f"/engine/v1/protocols/{info['protocol_id']}", headers=AUTH_HEADERS
            )
            assert protocol.status_code == 200, protocol.text
    finally:
        importlib.reload(api)
