"""Concurrency regression: cross-workspace command_id approve must be atomic (L-E)."""
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient

WS = "ws-vetaos-2026"
HEADERS_A = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": WS,
}
HEADERS_B = {
    "X-Session-Token": "sess-aayan-01",
    "X-Workspace-Id": "ws-bridge-veta",
}
ITERATIONS = 20


def _approval_workspaces(backend, command_id):
    if backend.name == "postgres":
        import psycopg

        with psycopg.connect(backend.dsn) as conn:
            rows = conn.execute(
                "SELECT workspace_id FROM engine.command_approvals WHERE command_id = %s",
                (command_id,),
            ).fetchall()
    else:
        import sqlite3

        conn = sqlite3.connect(backend.ledger_db)
        try:
            rows = conn.execute(
                "SELECT workspace_id FROM command_approvals WHERE command_id = ?;",
                (command_id,),
            ).fetchall()
        finally:
            conn.close()
    return [row[0] for row in rows]


def _detail(resp):
    try:
        return str(resp.json().get("detail", resp.text))
    except Exception:
        return resp.text


def test_concurrent_cross_workspace_command_id_approve_one_winner(backend, api_env):
    api = api_env
    failures = []
    for i in range(ITERATIONS):
        command_id = f"cmd-race-{uuid.uuid4().hex[:10]}"
        barrier = threading.Barrier(2)

        def approve(headers, digest, cid=command_id):
            client = TestClient(api.app)
            barrier.wait()
            return client.post(
                f"/engine/v1/commands/{cid}/approval",
                json={"approved_digest": digest},
                headers=headers,
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            future_a = pool.submit(approve, HEADERS_A, "a" * 64)
            future_b = pool.submit(approve, HEADERS_B, "b" * 64)
            resp_a = future_a.result()
            resp_b = future_b.result()

        statuses = sorted([resp_a.status_code, resp_b.status_code])
        if statuses != [200, 404]:
            failures.append(
                f"iteration {i}: statuses {resp_a.status_code}/{resp_b.status_code}"
            )
            continue
        winner = HEADERS_A if resp_a.status_code == 200 else HEADERS_B
        loser = resp_b if resp_a.status_code == 200 else resp_a
        if "approval_not_found" not in _detail(loser):
            failures.append(f"iteration {i}: loser detail {_detail(loser)!r}")
        workspaces = _approval_workspaces(backend, command_id)
        if workspaces != [winner["X-Workspace-Id"]]:
            failures.append(
                f"iteration {i}: stored workspace {workspaces!r} != winner {winner['X-Workspace-Id']!r}"
            )
    assert not failures, f"cross-workspace approve race failed: {failures[:5]}"
