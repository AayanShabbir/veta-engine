"""P4b-2: command approval bound to exact content, single-use in the claim transaction."""
import hashlib
import importlib
import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from veta_engine.executor import MockExecutor
from veta_engine.ledger import LedgerConflict

WS = "ws-vetaos-2026"
AUTH_HEADERS = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": WS,
}
TASK = "context_repo_inventory"


def _content_digest(payload):
    """Independent implementation of the spec's canonical JSON digest."""
    content = {
        "task_key": payload.get("task_key"),
        "command": payload.get("command"),
        "protocol_id": payload.get("protocol_id"),
        "protocol_digest": payload.get("protocol_digest"),
    }
    raw = json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _intake_and_approve_protocol(client, prefix):
    intake = client.post(
        "/engine/v1/projects/intake",
        json={
            "project_id": f"{prefix}-{uuid.uuid4().hex[:8]}",
            "title": "Approval binding project",
            "project_type": "software",
            "declared_intent": "Bind approval to exact content",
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


def _payload(info, command_id, command=None):
    payload = {
        "task_key": TASK,
        "protocol_id": info["protocol_id"],
        "protocol_digest": info["protocol_digest"],
        "command_id": command_id,
    }
    if command is not None:
        payload["command"] = command
    return payload


def _approve_command(client, command_id, payload, headers=AUTH_HEADERS):
    return client.post(
        f"/engine/v1/commands/{command_id}/approval",
        json={"approved_digest": _content_digest(payload)},
        headers=headers,
    )


def _approval_rows(backend, command_id, columns):
    cols = ", ".join(columns)
    if backend.name == "postgres":
        import psycopg

        with psycopg.connect(backend.dsn) as conn:
            return conn.execute(
                f"SELECT {cols} FROM engine.command_approvals WHERE command_id = %s",
                (command_id,),
            ).fetchall()
    import sqlite3

    conn = sqlite3.connect(backend.ledger_db)
    try:
        return conn.execute(
            f"SELECT {cols} FROM command_approvals WHERE command_id = ?;", (command_id,)
        ).fetchall()
    finally:
        conn.close()


def _submit(client, payload, headers=AUTH_HEADERS):
    return client.post("/engine/v1/tasks/submit", json=payload, headers=headers)


def test_expired_approval_is_rejected_without_executing(backend, api_env, monkeypatch):
    api = api_env
    client = TestClient(api.app)
    info = _intake_and_approve_protocol(client, "proj-exp")
    command_id = f"cmd-exp-{uuid.uuid4().hex[:8]}"
    payload = _payload(info, command_id, "content-exp")
    monkeypatch.delenv("VETA_APPROVAL_TTL_S", raising=False)
    api.command_ledger.clock = lambda: 1000.0
    approval = _approve_command(client, command_id, payload)
    assert approval.status_code == 200, approval.text
    body = approval.json()
    assert body["approved_at"] == 1000.0
    assert body["expires_at"] == 1900.0

    api.command_ledger.clock = lambda: 1901.0
    before = len(api.engine_protocol.executor.executed_runs)
    response = _submit(client, payload)
    assert response.status_code == 400, response.text
    assert "approval_expired" in response.json()["detail"]
    assert len(api.engine_protocol.executor.executed_runs) - before == 0
    assert backend.run_rows(command_id, ["run_id"]) == []

    custom_id = f"cmd-ttl-{uuid.uuid4().hex[:8]}"
    custom_payload = _payload(info, custom_id, "content-ttl")
    monkeypatch.setenv("VETA_APPROVAL_TTL_S", "30")
    api.command_ledger.clock = lambda: 500.0
    custom = _approve_command(client, custom_id, custom_payload)
    assert custom.status_code == 200, custom.text
    assert custom.json()["expires_at"] == 530.0


def test_changed_content_is_rejected_and_same_content_executes_once(backend, api_env):
    api = api_env
    client = TestClient(api.app)
    info = _intake_and_approve_protocol(client, "proj-chg")
    command_id = f"cmd-chg-{uuid.uuid4().hex[:8]}"
    payload_a = _payload(info, command_id, "content-A")
    payload_b = _payload(info, command_id, "content-B")
    approval = _approve_command(client, command_id, payload_a)
    assert approval.status_code == 200, approval.text

    before = len(api.engine_protocol.executor.executed_runs)
    rejected = _submit(client, payload_b)
    assert rejected.status_code == 400, rejected.text
    assert "approval_content_mismatch" in rejected.json()["detail"]
    assert len(api.engine_protocol.executor.executed_runs) - before == 0
    assert backend.run_rows(command_id, ["run_id"]) == []

    accepted = _submit(client, payload_a)
    assert accepted.status_code == 200, accepted.text
    receipt = accepted.json()["receipt"]
    assert len(api.engine_protocol.executor.executed_runs) - before == 1

    replay = _submit(client, payload_a)
    assert replay.status_code == 200, replay.text
    assert replay.json()["receipt"] == receipt
    assert len(api.engine_protocol.executor.executed_runs) - before == 1

    replay_changed = _submit(client, payload_b)
    assert replay_changed.status_code == 400, replay_changed.text
    assert "approval_content_mismatch" in replay_changed.json()["detail"]
    assert len(api.engine_protocol.executor.executed_runs) - before == 1
    assert len(backend.run_rows(command_id, ["run_id"])) == 1
    consumed = _approval_rows(backend, command_id, ["consumed_at"])
    assert len(consumed) == 1 and consumed[0][0] is not None


def test_missing_approval_is_rejected_and_approver_comes_from_auth(backend, api_env):
    api = api_env
    client = TestClient(api.app)
    info = _intake_and_approve_protocol(client, "proj-miss")
    command_id = f"cmd-miss-{uuid.uuid4().hex[:8]}"
    payload = _payload(info, command_id, "content-miss")
    before = len(api.engine_protocol.executor.executed_runs)
    missing = _submit(client, payload)
    assert missing.status_code == 400, missing.text
    assert "approval_missing" in missing.json()["detail"]
    assert len(api.engine_protocol.executor.executed_runs) - before == 0
    assert backend.run_rows(command_id, ["run_id"]) == []

    contributor = _approve_command(
        client,
        command_id,
        payload,
        headers={
            "X-Session-Token": "sess-restricted-worker",
            "X-Workspace-Id": "ws-restricted-alpha",
        },
    )
    assert contributor.status_code == 403, contributor.text
    engineer = _approve_command(
        client,
        command_id,
        payload,
        headers={
            "X-Session-Token": "sess-docker-test",
            "X-Workspace-Id": WS,
        },
    )
    assert engineer.status_code == 403, engineer.text

    ok = client.post(
        f"/engine/v1/commands/{command_id}/approval",
        json={"approved_digest": _content_digest(payload), "approver": "someone-else"},
        headers=AUTH_HEADERS,
    )
    assert ok.status_code == 200, ok.text
    assert ok.json()["approved_by"] == "aayan"
    assert ok.json()["content_sha256"] == _content_digest(payload)


def test_unknown_outcome_reads_unknown_and_reexecute_rejected(backend, api_env):
    api = api_env
    client = TestClient(api.app)
    info = _intake_and_approve_protocol(client, "proj-unk")
    command_id = f"cmd-unk-{uuid.uuid4().hex[:8]}"
    payload = _payload(info, command_id, "content-unk")
    digest = _content_digest(payload)
    api.command_ledger.approve_command(command_id, digest, "aayan", WS)

    class _Crash(BaseException):
        pass

    def crash(_run_id):
        raise _Crash("crash after claim")

    with pytest.raises(_Crash):
        api.command_ledger.run_command(
            command_id,
            WS,
            crash,
            content_sha256=digest,
            protocol_id=info["protocol_id"],
            task_key=TASK,
        )
    importlib.reload(api)
    rows = backend.run_rows(command_id, ["state", "lease_epoch", "receipt_json"])
    assert len(rows) == 1
    assert rows[0][0] == "unknown"
    assert rows[0][1] == 1
    assert rows[0][2] is None

    reconnected = TestClient(api.app)
    replay = _submit(reconnected, payload)
    assert replay.status_code == 409, replay.text
    assert "outcome_unknown" in replay.json()["detail"]
    assert "unknown" in replay.json()["detail"]
    assert len(api.engine_protocol.executor.executed_runs) == 0
    assert backend.run_rows(command_id, ["state"]) == [("unknown",)]


def test_cancel_before_claim_rejects_without_executing(backend, api_env):
    api = api_env
    client = TestClient(api.app)
    info = _intake_and_approve_protocol(client, "proj-cb")
    command_id = f"cmd-cb-{uuid.uuid4().hex[:8]}"
    payload = _payload(info, command_id, "content-cb")
    approval = _approve_command(client, command_id, payload)
    assert approval.status_code == 200, approval.text

    cancel = client.post(f"/engine/v1/commands/{command_id}/cancel", headers=AUTH_HEADERS)
    assert cancel.status_code == 200, cancel.text
    assert cancel.json()["run"]["state"] == "cancelled"

    before = len(api.engine_protocol.executor.executed_runs)
    rejected = _submit(client, payload)
    assert rejected.status_code == 409, rejected.text
    assert "command_cancelled" in rejected.json()["detail"]
    assert len(api.engine_protocol.executor.executed_runs) - before == 0
    assert backend.run_rows(command_id, ["state"]) == [("cancelled",)]


def test_cancel_after_claim_fences_stale_outcome_and_final_state_cancelled(backend, api_env):
    ledger = backend.make_ledger()
    command_id = f"cmd-ca-{uuid.uuid4().hex[:8]}"
    digest = "digest-cancel-after-claim"
    ledger.approve_command(command_id, digest, "aayan", WS)

    def execute(_run_id):
        ledger.cancel_command(command_id, WS)
        return {"run_id": "exec-stale", "status": "succeeded"}

    run, receipt, executed = ledger.run_command(
        command_id,
        WS,
        execute,
        content_sha256=digest,
        protocol_id="proto-cancel",
        task_key=TASK,
    )
    assert executed is True
    assert run["state"] == "cancelled"
    assert receipt is None
    rows = backend.run_rows(command_id, ["run_id", "state", "lease_epoch", "receipt_json", "receipt_ref"])
    assert len(rows) == 1
    run_id, state, lease_epoch, receipt_json, receipt_ref = rows[0]
    assert state == "cancelled"
    assert lease_epoch == 1
    assert receipt_json is None and receipt_ref is None
    with pytest.raises(LedgerConflict) as exc:
        ledger.append_event(run_id, 1, 0, "task_finished", state="succeeded")
    assert exc.value.code == "Superseded"
    assert exc.value.status_code == 409
    assert backend.run_rows(command_id, ["state", "receipt_json"]) == [("cancelled", None)]


def test_reconnect_resubmit_returns_recorded_state_executor_count_stays_one(backend, api_env):
    api = api_env
    client = TestClient(api.app)
    info = _intake_and_approve_protocol(client, "proj-rec")
    command_id = f"cmd-rec-{uuid.uuid4().hex[:8]}"
    payload = _payload(info, command_id, "content-rec")
    approval = _approve_command(client, command_id, payload)
    assert approval.status_code == 200, approval.text

    class CountingExecutor(MockExecutor):
        def __init__(self):
            super().__init__()
            self.calls = 0

        def run_task(self, protocol_record, task):
            self.calls += 1
            return super().run_task(protocol_record, task)

    executor = CountingExecutor()
    api.engine_protocol.executor = executor
    first = _submit(client, payload)
    assert first.status_code == 200, first.text
    receipt = first.json()["receipt"]
    assert executor.calls == 1

    importlib.reload(api)
    reconnected = TestClient(api.app)
    replayed = _submit(reconnected, payload)
    assert replayed.status_code == 200, replayed.text
    assert replayed.json()["receipt"] == receipt
    assert executor.calls == 1
    assert len(api.engine_protocol.executor.executed_runs) == 0
    assert len(backend.run_rows(command_id, ["run_id"])) == 1
    listing = reconnected.get("/api/ledger/runs?limit=200", headers=AUTH_HEADERS)
    assert listing.status_code == 200
    matching = [run for run in listing.json()["runs"] if run["command_id"] == command_id]
    assert len(matching) == 1
    assert matching[0]["state"] == "succeeded"


def test_eight_concurrent_executes_run_once_and_consume_approval_once(backend, api_env):
    api = api_env
    client = TestClient(api.app)
    info = _intake_and_approve_protocol(client, "proj-dup")
    command_id = f"cmd-dup-{uuid.uuid4().hex[:8]}"
    payload = _payload(info, command_id, "content-dup")
    approval = _approve_command(client, command_id, payload)
    assert approval.status_code == 200, approval.text

    class SlowCountingExecutor(MockExecutor):
        def __init__(self):
            super().__init__()
            self.calls = 0
            self.lock = threading.Lock()

        def run_task(self, protocol_record, task):
            with self.lock:
                self.calls += 1
            time.sleep(0.2)
            return super().run_task(protocol_record, task)

    executor = SlowCountingExecutor()
    original = api.engine_protocol.executor
    api.engine_protocol.executor = executor
    try:
        barrier = threading.Barrier(8)

        def hit(_):
            thread_client = TestClient(api.app)
            barrier.wait()
            return thread_client.post("/engine/v1/tasks/submit", json=payload, headers=AUTH_HEADERS)

        with ThreadPoolExecutor(max_workers=8) as pool:
            responses = list(pool.map(hit, range(8)))
    finally:
        api.engine_protocol.executor = original

    assert executor.calls == 1
    assert all(r.status_code == 200 for r in responses), [getattr(r, "text", None) for r in responses]
    run_ids = {r.json()["receipt"]["run_id"] for r in responses}
    assert len(run_ids) == 1
    assert len(backend.run_rows(command_id, ["run_id"])) == 1
    consumed = _approval_rows(backend, command_id, ["consumed_at"])
    assert len(consumed) == 1
    assert consumed[0][0] is not None


def test_executor_exception_records_failed_never_reruns_and_new_command_needs_new_approval(
    backend, api_env
):
    ledger = backend.make_ledger()
    command_id = f"cmd-fail-{uuid.uuid4().hex[:8]}"
    digest = "digest-executor-fail"
    ledger.approve_command(command_id, digest, "aayan", WS)
    calls = []

    def boom(_run_id):
        calls.append(_run_id)
        raise RuntimeError("executor crashed")

    with pytest.raises(RuntimeError):
        ledger.run_command(
            command_id, WS, boom, content_sha256=digest, protocol_id="proto-f", task_key=TASK
        )
    run, receipt, executed = ledger.run_command(
        command_id, WS, boom, content_sha256=digest, protocol_id="proto-f", task_key=TASK
    )
    assert len(calls) == 1
    assert executed is False
    assert run["state"] == "failed"
    assert receipt is None
    assert backend.run_rows(command_id, ["state", "receipt_json"]) == [("failed", None)]

    new_command_id = f"cmd-retry-{uuid.uuid4().hex[:8]}"
    with pytest.raises(LedgerConflict) as exc:
        ledger.run_command(
            new_command_id,
            WS,
            lambda _run_id: {"run_id": "exec-retry", "status": "succeeded"},
            content_sha256=digest,
            protocol_id="proto-f",
            task_key=TASK,
        )
    assert exc.value.code == "approval_missing"
    assert exc.value.status_code == 400

    ledger.approve_command(new_command_id, digest, "aayan", WS)
    retry_run, retry_receipt, retry_executed = ledger.run_command(
        new_command_id,
        WS,
        lambda _run_id: {"run_id": "exec-retry", "status": "succeeded"},
        content_sha256=digest,
        protocol_id="proto-f",
        task_key=TASK,
    )
    assert retry_executed is True
    assert retry_run["state"] == "succeeded"
    assert retry_receipt["run_id"] == "exec-retry"
