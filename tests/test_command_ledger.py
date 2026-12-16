import hashlib
import json
import os
import re
import shutil
import sqlite3
import threading
import uuid

import pytest
from fastapi.testclient import TestClient

from approval_support import approve_run, approve_submit
from veta_engine.ledger import LedgerConflict, SQLiteCommandLedger

UTC_INSTANT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$")
RUN_KEYS = {"run_id", "command_id", "state", "started_at", "ended_at", "receipt_ref"}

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

    payload = {
        "task_key": "context_repo_inventory",
        "protocol_id": protocol_id,
        "protocol_digest": protocol_digest,
        "command_id": command_id,
    }
    approve_submit(TestClient(api.app), command_id, payload)
    barrier = threading.Barrier(2)
    responses = [None, None]

    def submit(index):
        client = TestClient(api.app)
        barrier.wait()
        responses[index] = client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)

    threads = [threading.Thread(target=submit, args=(i,)) for i in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return responses


@pytest.fixture
def file_ledger(api_env):
    """Use an isolated ledger for the parametrized backend; on base there is no ledger to patch."""
    if not hasattr(api_env, "command_ledger"):
        yield None
        return
    yield api_env.command_ledger


@pytest.fixture
def sqlite_file_ledger(tmp_path, monkeypatch):
    """SQLite-only ledger for tests that inspect SQLite file internals."""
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


def _ledger_dump_sha256(db_path):
    if db_path.startswith("postgresql://"):
        import psycopg

        with psycopg.connect(db_path) as conn:
            tables = [
                row[0]
                for row in conn.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'engine' AND table_name = ANY(%s) ORDER BY table_name",
                    (["audit_events", "engine_runs", "ledger_meta"],),
                )
            ]
            dump = {}
            for table in tables:
                cur = conn.execute(f"SELECT * FROM engine.{table};")
                columns = [desc.name for desc in cur.description]
                rows = [list(row) for row in cur.fetchall()]
                rows.sort(key=lambda row: json.dumps(row, sort_keys=True, default=str))
                dump[table] = {"columns": columns, "rows": rows}
            return hashlib.sha256(json.dumps(dump, sort_keys=True, default=str).encode("utf-8")).hexdigest()
    conn = sqlite3.connect(db_path, timeout=30.0)
    try:
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name;"
            )
        ]
        dump = {}
        for table in tables:
            cur = conn.execute(f"SELECT * FROM {table};")
            columns = [desc[0] for desc in cur.description]
            rows = [list(row) for row in cur.fetchall()]
            rows.sort(key=lambda row: json.dumps(row, sort_keys=True, default=str))
            dump[table] = {"columns": columns, "rows": rows}
        return hashlib.sha256(json.dumps(dump, sort_keys=True, default=str).encode("utf-8")).hexdigest()
    finally:
        conn.close()


def _submit_command(client, protocol_id, protocol_digest, command_id, approve=True):
    payload = {
        "task_key": "context_repo_inventory",
        "protocol_id": protocol_id,
        "protocol_digest": protocol_digest,
        "command_id": command_id,
    }
    if approve:
        approve_submit(client, command_id, payload)
    return client.post(
        "/engine/v1/tasks/submit",
        json=payload,
        headers=AUTH_HEADERS,
    )


def test_concurrency_repeat_20_rounds_zero_duplicates(file_ledger):
    import veta_engine.api as api

    client = TestClient(api.app)
    duplicates = []
    for _ in range(20):
        info = _approve_protocol(client, f"proj-repeat-{uuid.uuid4().hex[:8]}")
        command_id = f"cmd-repeat-{uuid.uuid4().hex[:10]}"
        responses = _concurrent_identical_submits(info["protocol_id"], info["protocol_digest"], command_id)
        assert all(r is not None and r.status_code == 200 for r in responses), [
            getattr(r, "text", None) for r in responses
        ]
        run_ids = [r.json()["receipt"]["run_id"] for r in responses]
        if len(set(run_ids)) != 1:
            duplicates.append((command_id, run_ids))
        listing = client.get("/api/ledger/runs?limit=200", headers=AUTH_HEADERS)
        assert listing.status_code == 200
        matching = [run for run in listing.json()["runs"] if run["command_id"] == command_id]
        if len(matching) != 1:
            duplicates.append((command_id, [run["run_id"] for run in matching]))
    assert duplicates == [], f"duplicate runs under concurrency: {duplicates}"


def test_command_id_reuse_across_protocols_is_409_and_ledger_unchanged(file_ledger):
    import veta_engine.api as api

    client = TestClient(api.app)
    info_a = _approve_protocol(client, f"proj-conf-a-{uuid.uuid4().hex[:8]}")
    info_b = _approve_protocol(client, f"proj-conf-b-{uuid.uuid4().hex[:8]}")
    command_id = f"cmd-conf-{uuid.uuid4().hex[:8]}"
    first = _submit_command(client, info_a["protocol_id"], info_a["protocol_digest"], command_id)
    assert first.status_code == 200, first.text
    before = _ledger_dump_sha256(file_ledger.db_path)
    second = _submit_command(client, info_b["protocol_id"], info_b["protocol_digest"], command_id, approve=False)
    assert second.status_code == 409
    assert "CommandIdConflict" in second.json()["detail"]
    assert _ledger_dump_sha256(file_ledger.db_path) == before


def test_stale_lease_epoch_rejected_409_superseded_unchanged(backend):
    ledger = backend.make_ledger()
    db_path = ledger.db_path
    approve_run(ledger, "cmd-lease", "sha-lease")
    run, _receipt, created = ledger.run_command(
        "cmd-lease", "ws-vetaos-2026", lambda _run_id: {"run_id": "exec-lease", "status": "succeeded"},
        content_sha256="sha-lease",
    )
    assert created is True
    assert ledger.acquire_lease(run["run_id"], "worker-a", expected_epoch=0) == 1
    before = _ledger_dump_sha256(db_path)
    with pytest.raises(LedgerConflict) as exc:
        ledger.acquire_lease(run["run_id"], "worker-b", expected_epoch=0)
    assert exc.value.status_code == 409
    assert exc.value.code == "Superseded"
    assert "Superseded" in str(exc.value)
    assert _ledger_dump_sha256(db_path) == before


def test_stale_and_repeated_sequence_rejected_409_unchanged(backend):
    ledger = backend.make_ledger()
    db_path = ledger.db_path
    approve_run(ledger, "cmd-seq", "sha-seq")
    run, _receipt, _created = ledger.run_command(
        "cmd-seq", "ws-vetaos-2026", lambda _run_id: {"run_id": "exec-seq", "status": "succeeded"},
        content_sha256="sha-seq",
    )
    run_id = run["run_id"]
    assert ledger.acquire_lease(run_id, "worker-a", expected_epoch=0) == 1
    ledger.append_event(run_id, 1, 1, "task_started", state="running")
    ledger.append_event(run_id, 2, 1, "task_progress")
    before = _ledger_dump_sha256(db_path)

    for seq in (1, 2):
        with pytest.raises(LedgerConflict) as exc:
            ledger.append_event(run_id, seq, 1, "replay")
        assert exc.value.status_code == 409
        assert exc.value.code == "StaleSequence"
        assert _ledger_dump_sha256(db_path) == before

    with pytest.raises(LedgerConflict) as exc:
        ledger.append_event(run_id, 3, 0, "stale_epoch")
    assert exc.value.status_code == 409
    assert exc.value.code == "Superseded"
    assert "Superseded" in str(exc.value)
    assert _ledger_dump_sha256(db_path) == before

    ledger.append_event(run_id, 3, 1, "task_finished", state="succeeded")
    if backend.name == "postgres":
        import psycopg

        with psycopg.connect(backend.dsn) as conn:
            rows = conn.execute(
                "SELECT sequence_no, epoch, event_type FROM engine.audit_events WHERE run_id = %s ORDER BY sequence_no;",
                (run_id,),
            ).fetchall()
    else:
        conn = sqlite3.connect(db_path)
        try:
            rows = conn.execute(
                "SELECT sequence_no, epoch, event_type FROM audit_events WHERE run_id = ? ORDER BY sequence_no;",
                (run_id,),
            ).fetchall()
        finally:
            conn.close()
    assert rows == [(1, 1, "task_started"), (2, 1, "task_progress"), (3, 1, "task_finished")]


def test_get_ledger_runs_auth_contract_and_workspace_scope(file_ledger):
    import veta_engine.api as api

    client = TestClient(api.app)
    info = _approve_protocol(client, f"proj-get-{uuid.uuid4().hex[:8]}")
    command_id = f"cmd-get-{uuid.uuid4().hex[:8]}"
    submitted = _submit_command(client, info["protocol_id"], info["protocol_digest"], command_id)
    assert submitted.status_code == 200, submitted.text

    assert client.get("/api/ledger/runs").status_code == 401
    assert client.get("/api/ledger/runs", headers={"X-Session-Token": "sess-aayan-01"}).status_code == 403
    assert (
        client.get(
            "/api/ledger/runs",
            headers={"X-Session-Token": "not-a-session", "X-Workspace-Id": "ws-vetaos-2026"},
        ).status_code
        == 401
    )
    assert client.get("/api/ledger/runs", headers={**AUTH_HEADERS, "Authorization": "Bearer x"}).status_code == 200
    assert client.get("/api/ledger/runs?limit=0", headers=AUTH_HEADERS).status_code == 422
    assert client.get("/api/ledger/runs?limit=201", headers=AUTH_HEADERS).status_code == 422
    assert client.get("/api/ledger/runs?limit=200", headers=AUTH_HEADERS).status_code == 200

    response = client.get("/api/ledger/runs?limit=200", headers=AUTH_HEADERS)
    assert response.status_code == 200
    body = response.json()
    assert set(body) == {"state", "source", "fetched_at", "runs"}
    assert body["state"] == "live"
    assert body["source"] == "engine_ledger"
    assert UTC_INSTANT_RE.match(body["fetched_at"])
    runs = [run for run in body["runs"] if run["command_id"] == command_id]
    assert len(runs) == 1
    run = runs[0]
    assert set(run) == RUN_KEYS
    assert run["state"] == "succeeded"
    assert UTC_INSTANT_RE.match(run["started_at"])
    assert UTC_INSTANT_RE.match(run["ended_at"])
    assert isinstance(run["receipt_ref"], str) and run["receipt_ref"].strip()
    assert run["receipt_ref"] == submitted.json()["receipt"]["run_id"]

    other = client.get(
        "/api/ledger/runs?limit=200",
        headers={"X-Session-Token": "sess-restricted-worker", "X-Workspace-Id": "ws-restricted-alpha"},
    )
    assert other.status_code == 200
    assert all(r["command_id"] != command_id for r in other.json()["runs"])


def test_get_ledger_runs_changes_nothing(backend, file_ledger):
    import veta_engine.api as api

    client = TestClient(api.app)
    info = _approve_protocol(client, f"proj-ro-{uuid.uuid4().hex[:8]}")
    command_id = f"cmd-ro-{uuid.uuid4().hex[:8]}"
    submitted = _submit_command(client, info["protocol_id"], info["protocol_digest"], command_id)
    assert submitted.status_code == 200, submitted.text

    before_hash = _ledger_dump_sha256(file_ledger.db_path)
    before_writes = file_ledger.write_count
    if backend.name == "postgres":
        import psycopg

        with psycopg.connect(backend.dsn) as conn:
            before_rows = conn.execute(
                "SELECT run_id, sequence_no, epoch, event_type FROM engine.audit_events ORDER BY run_id, sequence_no;"
            ).fetchall()
    else:
        before_rows = sqlite3.connect(file_ledger.db_path).execute(
            "SELECT run_id, sequence_no, epoch, event_type FROM audit_events ORDER BY run_id, sequence_no;"
        ).fetchall()

    bodies = []
    for _ in range(5):
        response = client.get("/api/ledger/runs?limit=200", headers=AUTH_HEADERS)
        assert response.status_code == 200
        bodies.append(response.text)

    if backend.name == "postgres":
        import psycopg

        with psycopg.connect(backend.dsn) as conn:
            after_rows = conn.execute(
                "SELECT run_id, sequence_no, epoch, event_type FROM engine.audit_events ORDER BY run_id, sequence_no;"
            ).fetchall()
    else:
        after_rows = sqlite3.connect(file_ledger.db_path).execute(
            "SELECT run_id, sequence_no, epoch, event_type FROM audit_events ORDER BY run_id, sequence_no;"
        ).fetchall()
    assert len(set(bodies)) == 1, "repeated GET bodies differ"
    assert _ledger_dump_sha256(file_ledger.db_path) == before_hash
    assert file_ledger.write_count == before_writes
    assert after_rows == before_rows


def test_backup_restore_drill_preserves_ledger_sha256(tmp_path):
    db_path = str(tmp_path / "drill.db")
    backup_path = str(tmp_path / "drill-backup.db")
    ledger = SQLiteCommandLedger(db_path=db_path)
    for idx in range(2):
        approve_run(ledger, f"cmd-drill-{idx}", f"sha-drill-{idx}")
        ledger.run_command(
            f"cmd-drill-{idx}",
            "ws-vetaos-2026",
            lambda _run_id, idx=idx: {"run_id": f"exec-drill-{idx}", "status": "succeeded"},
            content_sha256=f"sha-drill-{idx}",
            protocol_id="proto-drill",
            task_key="context_repo_inventory",
        )
    before = _ledger_dump_sha256(db_path)

    source = sqlite3.connect(db_path)
    target = sqlite3.connect(backup_path)
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()

    for suffix in ("", "-wal", "-shm"):
        if os.path.exists(db_path + suffix):
            os.remove(db_path + suffix)
    assert not os.path.exists(db_path)
    shutil.copyfile(backup_path, db_path)

    restored = SQLiteCommandLedger(db_path=db_path)
    runs, _fetched_at = restored.list_runs("ws-vetaos-2026", 200)
    after = _ledger_dump_sha256(db_path)
    assert len(runs) == 2
    assert after == before
    print(f"RESTORE_DRILL before={before} after={after} equal={after == before}")
