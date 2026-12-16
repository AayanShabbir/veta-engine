import importlib
import os
import pathlib
import socket
import subprocess
import sys
import time
import urllib.request
import uuid

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.rows import dict_row

from approval_support import approve_submit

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
            payload = {
                "task_key": "context_repo_inventory",
                "protocol_id": info["protocol_id"],
                "protocol_digest": info["protocol_digest"],
                "command_id": command_id,
            }
            approve_submit(client, command_id, payload)
            submitted = client.post(
                "/engine/v1/tasks/submit",
                json=payload,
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


class _SimulatedCrash(BaseException):
    """Process-equivalent crash: no Exception handler catches it."""


def _fetch_run(dsn, command_id):
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        return conn.execute(
            "SELECT * FROM engine.engine_runs WHERE command_id = %s", (command_id,)
        ).fetchone()


def test_crash_during_execute_rehydrates_unknown_and_never_reexecutes(pg_dsn, monkeypatch):
    import veta_engine.api as api
    from veta_engine.pg import PgCommandLedger

    command_id = f"cmd-crash-{uuid.uuid4().hex[:8]}"
    calls = []

    def crash(_run_id):
        calls.append(_run_id)
        raise _SimulatedCrash("simulated crash after claim")

    try:
        with monkeypatch.context() as patch_env:
            patch_env.setenv("VETA_ENGINE_DSN", pg_dsn)
            patch_env.delenv("VETA_ENGINE_DB", raising=False)
            patch_env.delenv("VETA_ENGINE_LEDGER_DB", raising=False)
            ledger = PgCommandLedger(pg_dsn)
            ledger.approve_command(command_id, "sha-crash", "aayan", "ws-vetaos-2026")
            with pytest.raises(_SimulatedCrash):
                ledger.run_command(command_id, "ws-vetaos-2026", crash, content_sha256="sha-crash")
            assert len(calls) == 1

            importlib.reload(api)

            row = _fetch_run(pg_dsn, command_id)
            assert row is not None, "claim vanished on crash; no durable running record"
            assert row["state"] == "unknown"
            assert row["lease_epoch"] == 1

            def execute_again(_run_id):
                calls.append(_run_id)
                return {"run_id": "exec-again", "status": "succeeded"}

            run, receipt, executed = api.command_ledger.run_command(
                command_id, "ws-vetaos-2026", execute_again, content_sha256="sha-crash"
            )
            assert executed is False
            assert run["state"] == "unknown"
            assert receipt is None
            assert len(calls) == 1
    finally:
        importlib.reload(api)


def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_uvicorn_default_logging_emits_rehydrate_line(pg_dsn):
    port = _free_port()
    repo_root = pathlib.Path(__file__).resolve().parents[1]
    env = dict(os.environ)
    env.update({
        "VETA_ENGINE_DSN": pg_dsn,
        "PYTHONPATH": str(repo_root),
    })
    env.pop("VETA_ENGINE_DB", None)
    env.pop("VETA_ENGINE_LEDGER_DB", None)
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "veta_engine.api:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
        ],
        cwd=str(repo_root),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    output = ""
    try:
        deadline = time.time() + 30
        ready = False
        while time.time() < deadline:
            if proc.poll() is not None:
                break
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/health/ready", timeout=0.5
                ) as resp:
                    if resp.status == 200:
                        ready = True
                        break
            except Exception:
                time.sleep(0.1)
        assert ready, "uvicorn did not become ready"
    finally:
        proc.terminate()
        try:
            output = proc.communicate(timeout=10)[0]
        except subprocess.TimeoutExpired:
            proc.kill()
            output = proc.communicate()[0]
    assert "REHYDRATE pending=" in output, f"REHYDRATE line missing from uvicorn output:\n{output}"
