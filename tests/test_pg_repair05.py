"""Repair-05: a run-state write in Postgres append_event must be fenced by the caller's
lease epoch (F-1), and PgCommandLedger.db_path must not expose the DSN password (O-2)."""
import threading
import time

import psycopg
import pytest

from veta_engine.ledger import LedgerConflict, utc_now


class _SimulatedCrash(BaseException):
    """Process-equivalent crash: no Exception handler catches it."""


def _crashed_run(ledger, command_id):
    run_ids = []

    def crash(run_id):
        run_ids.append(run_id)
        raise _SimulatedCrash("simulated crash after claim")

    digest = f"sha-{command_id}"
    ledger.approve_command(command_id, digest, "aayan", "ws-vetaos-2026")
    with pytest.raises(_SimulatedCrash):
        ledger.run_command(command_id, "ws-vetaos-2026", crash, content_sha256=digest)
    return run_ids[0]


def test_append_event_state_write_is_fenced_by_lease_epoch(pg_dsn):
    from veta_engine.pg import PgCommandLedger

    ledger = PgCommandLedger(pg_dsn)
    run_id = _crashed_run(ledger, f"cmd-fence-{time.time_ns()}")

    blocker = psycopg.connect(pg_dsn)
    try:
        # Hold the run row so append_event's audit_events insert blocks on the FK
        # check after its epoch read (0) and before its state UPDATE.
        blocker.execute(
            "SELECT 1 FROM engine.engine_runs WHERE run_id = %s FOR UPDATE", (run_id,)
        )
        result = {}

        def writer():
            try:
                ledger.append_event(run_id, 1, 0, "task_finished", state="succeeded")
                result["outcome"] = "accepted"
            except LedgerConflict as exc:
                result["outcome"] = "rejected"
                result["error"] = exc

        thread = threading.Thread(target=writer)
        thread.start()
        deadline = time.monotonic() + 10
        blocked = False
        with psycopg.connect(pg_dsn) as monitor:
            while time.monotonic() < deadline:
                waiting = monitor.execute(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                    "AND application_name = 'veta-engine' AND wait_event_type = 'Lock'"
                ).fetchone()[0]
                if waiting:
                    blocked = True
                    break
                time.sleep(0.01)
        assert blocked, "writer never reached the fenced state write"

        # Same effect as rehydrate() committing on this running run: unknown, epoch 0 -> 1.
        blocker.execute(
            "UPDATE engine.engine_runs SET state = 'unknown', lease_epoch = lease_epoch + 1, "
            "updated_at = %s WHERE run_id = %s AND state = 'running'",
            (utc_now(), run_id),
        )
        blocker.commit()
    finally:
        blocker.close()
    thread.join(10)

    assert not thread.is_alive(), "writer hung after the fence committed"
    assert result["outcome"] == "rejected", f"stale append_event was accepted: {result}"
    assert result["error"].code == "Superseded"
    assert result["error"].status_code == 409
    with psycopg.connect(pg_dsn) as conn:
        state, lease_epoch = conn.execute(
            "SELECT state, lease_epoch FROM engine.engine_runs WHERE run_id = %s", (run_id,)
        ).fetchone()
        events = conn.execute(
            "SELECT count(*) FROM engine.audit_events WHERE run_id = %s", (run_id,)
        ).fetchone()[0]
    assert (state, lease_epoch) == ("unknown", 1), (
        f"run not preserved at unknown epoch 1: {(state, lease_epoch)}"
    )
    assert events == 0, f"rejected append_event wrote an audit event: {events}"


def test_pg_ledger_db_path_redacts_password(pg_dsn):
    from veta_engine.pg import PgCommandLedger

    secret_dsn = psycopg.conninfo.make_conninfo(pg_dsn, password="hunter2-secret")
    ledger = PgCommandLedger(secret_dsn)
    assert ledger.dsn != ledger.db_path
    assert "hunter2-secret" not in ledger.db_path
    with psycopg.connect(ledger.db_path) as conn:
        assert conn.execute("SELECT 1").fetchone()[0] == 1
