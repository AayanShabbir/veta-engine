import importlib
import os
import sqlite3
import time
import uuid
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from veta_engine.ledger import SQLiteCommandLedger

AUTH_HEADERS = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": "ws-vetaos-2026",
}


def _approve_protocol(client, project_id):
    intake = client.post(
        "/engine/v1/projects/intake",
        json={
            "project_id": project_id,
            "title": "Ledger hardening project",
            "project_type": "software",
            "declared_intent": "Verify ledger hardening",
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


def test_validation_rejection_persists_nothing_and_resubmit_runs_once(tmp_path, monkeypatch):
    import veta_engine.api as api

    ledger = SQLiteCommandLedger(db_path=str(tmp_path / "ledger.db"))
    monkeypatch.setattr(api, "command_ledger", ledger)
    client = TestClient(api.app)
    info = _approve_protocol(client, f"proj-f2-{uuid.uuid4().hex[:8]}")
    command_id = f"cmd-f2-{uuid.uuid4().hex[:8]}"
    payload = {
        "task_key": "architecture_spec_plan",
        "protocol_id": info["protocol_id"],
        "protocol_digest": info["protocol_digest"],
        "command_id": command_id,
    }

    before_executor_runs = len(api.engine_protocol.executor.executed_runs)
    rejected = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)

    conn = sqlite3.connect(ledger.db_path)
    try:
        rows_after_rejection = conn.execute(
            "SELECT run_id, state, receipt_ref FROM engine_runs WHERE command_id = ?;",
            (command_id,),
        ).fetchall()
    finally:
        conn.close()

    predecessor = client.post(
        "/engine/v1/tasks/submit",
        json={
            "task_key": "context_repo_inventory",
            "protocol_id": info["protocol_id"],
            "protocol_digest": info["protocol_digest"],
        },
        headers=AUTH_HEADERS,
    )
    accepted = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
    replay = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)

    assert rejected.status_code == 400, rejected.text
    assert predecessor.status_code == 200, predecessor.text
    assert accepted.status_code == 200, f"resubmit after dependency: {accepted.status_code} {accepted.text}"
    assert rows_after_rejection == [], f"rejected submit persisted rows: {rows_after_rejection}"
    receipt = accepted.json()["receipt"]
    assert receipt["task_key"] == "architecture_spec_plan"
    assert replay.status_code == 200, replay.text
    assert replay.json()["receipt"] == receipt
    assert len(api.engine_protocol.executor.executed_runs) - before_executor_runs == 2

    conn = sqlite3.connect(ledger.db_path)
    try:
        rows = conn.execute(
            "SELECT state, receipt_ref FROM engine_runs WHERE command_id = ?;",
            (command_id,),
        ).fetchall()
    finally:
        conn.close()
    assert len(rows) == 1
    assert rows[0][0] == "succeeded"
    assert rows[0][1] == receipt["run_id"]


def test_same_file_db_and_ledger_db_fails_fast_naming_env_vars(tmp_path, monkeypatch):
    import veta_engine.api as api

    shared_file = tmp_path / "engine.db"
    alias = tmp_path / "ledger-alias.db"
    alias.symlink_to(shared_file)

    with monkeypatch.context() as patch_env:
        patch_env.setenv("VETA_ENGINE_DB", str(shared_file))
        patch_env.setenv("VETA_ENGINE_LEDGER_DB", str(alias))
        started = time.monotonic()
        raised = None
        try:
            importlib.reload(api)
        except Exception as exc:
            raised = exc
        elapsed = time.monotonic() - started
    importlib.reload(api)

    assert raised is not None, "same-file VETA_ENGINE_DB/VETA_ENGINE_LEDGER_DB was accepted"
    assert elapsed < 2.0, f"construction took {elapsed:.2f}s"
    message = str(raised)
    assert "VETA_ENGINE_DB" in message and "VETA_ENGINE_LEDGER_DB" in message


def _reload_with_db_paths(monkeypatch, main_db, ledger_db):
    import veta_engine.api as api

    with monkeypatch.context() as patch_env:
        patch_env.setenv("VETA_ENGINE_DB", str(main_db))
        patch_env.setenv("VETA_ENGINE_LEDGER_DB", str(ledger_db))
        started = time.monotonic()
        raised = None
        try:
            importlib.reload(api)
        except Exception as exc:
            raised = exc
        elapsed = time.monotonic() - started
    importlib.reload(api)
    return raised, elapsed


def test_same_file_hardlink_ledger_db_fails_fast(tmp_path, monkeypatch):
    shared_file = tmp_path / "engine.db"
    shared_file.write_bytes(b"")
    alias = tmp_path / "ledger-hardlink.db"
    os.link(shared_file, alias)

    raised, elapsed = _reload_with_db_paths(monkeypatch, shared_file, alias)

    assert raised is not None, "hardlink VETA_ENGINE_LEDGER_DB to VETA_ENGINE_DB was accepted"
    assert elapsed < 2.0, f"construction took {elapsed:.2f}s"
    message = str(raised)
    assert "VETA_ENGINE_DB" in message and "VETA_ENGINE_LEDGER_DB" in message


def test_same_file_case_variant_ledger_db_depends_on_volume(tmp_path, monkeypatch):
    shared_file = tmp_path / "engine.db"
    shared_file.write_bytes(b"")
    variant = tmp_path / "ENGINE.DB"
    case_insensitive = variant.exists() and os.path.samefile(shared_file, variant)

    raised, elapsed = _reload_with_db_paths(monkeypatch, shared_file, variant)

    if case_insensitive:
        assert raised is not None, (
            "case-variant VETA_ENGINE_LEDGER_DB on a case-insensitive volume was accepted"
        )
        assert elapsed < 2.0, f"construction took {elapsed:.2f}s"
        message = str(raised)
        assert "VETA_ENGINE_DB" in message and "VETA_ENGINE_LEDGER_DB" in message
    else:
        assert raised is None, f"distinct case-variant file was rejected: {raised}"
        assert variant.exists()
        assert not os.path.samefile(shared_file, variant)


def test_default_ledger_path_is_memory(monkeypatch):
    import veta_engine.api as api

    monkeypatch.delenv("VETA_ENGINE_DB", raising=False)
    monkeypatch.delenv("VETA_ENGINE_LEDGER_DB", raising=False)
    importlib.reload(api)
    assert api.command_ledger.db_path == ":memory:"


def test_file_ledger_survives_app_recreation(tmp_path, monkeypatch):
    import veta_engine.api as api

    main_db = tmp_path / "engine-main.db"
    ledger_db = tmp_path / "engine-ledger.db"
    command_id = f"cmd-durable-{uuid.uuid4().hex[:8]}"
    try:
        with monkeypatch.context() as patch_env:
            patch_env.setenv("VETA_ENGINE_DB", str(main_db))
            patch_env.setenv("VETA_ENGINE_LEDGER_DB", str(ledger_db))
            importlib.reload(api)
            client = TestClient(api.app)
            info = _approve_protocol(client, f"proj-durable-{uuid.uuid4().hex[:8]}")
            payload = {
                "task_key": "context_repo_inventory",
                "protocol_id": info["protocol_id"],
                "protocol_digest": info["protocol_digest"],
                "command_id": command_id,
            }
            first = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
            assert first.status_code == 200, first.text
            receipt = first.json()["receipt"]

            importlib.reload(api)
            recreated = TestClient(api.app)
            replay = recreated.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)
            assert replay.status_code == 200, replay.text
            assert replay.json()["receipt"] == receipt

            listing = recreated.get("/api/ledger/runs?limit=200", headers=AUTH_HEADERS)
            assert listing.status_code == 200, listing.text
            matching = [run for run in listing.json()["runs"] if run["command_id"] == command_id]
            assert len(matching) == 1
            assert matching[0]["state"] == "succeeded"
    finally:
        importlib.reload(api)


def test_readme_documents_ledger_durability():
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
    assert "VETA_ENGINE_LEDGER_DB" in readme
    assert ":memory:" in readme
    assert "not durable" in readme
