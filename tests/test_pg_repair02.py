"""Repair-02 regressions: the Postgres ledger must never release a claimed
command once execute_fn ran, and a fenced outcome must not report success."""
import psycopg
import pytest
from psycopg.rows import dict_row

from veta_engine.pg import PgCommandLedger
from veta_engine.protocol import ProtocolValidationError

WS = "ws-vetaos-2026"


def _fetch_run(dsn, command_id):
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        return conn.execute(
            "SELECT * FROM engine.engine_runs WHERE command_id = %s", (command_id,)
        ).fetchone()


def test_validation_error_after_executor_side_effect_never_reruns(pg_dsn):
    ledger = PgCommandLedger(pg_dsn)
    side_effects = []

    def execute(_run_id):
        side_effects.append("side-effect")
        if len(side_effects) == 1:
            raise ProtocolValidationError("rejected after side effect")
        return {"run_id": "exec-rerun", "status": "succeeded"}

    ledger.approve_command("cmd-val-after-side", "sha-val-after-side", "aayan", WS)
    with pytest.raises(ProtocolValidationError):
        ledger.run_command("cmd-val-after-side", WS, execute, content_sha256="sha-val-after-side")

    run, receipt, executed = ledger.run_command(
        "cmd-val-after-side", WS, execute, content_sha256="sha-val-after-side"
    )

    assert len(side_effects) == 1
    assert executed is False
    assert run["state"] == "failed"
    assert receipt is None
    row = _fetch_run(pg_dsn, "cmd-val-after-side")
    assert row is not None and row["state"] == "failed"


def test_fenced_outcome_write_returns_stored_state_not_success(pg_dsn):
    ledger = PgCommandLedger(pg_dsn)

    def execute(_run_id):
        # Another instance rehydrates while this command is executing, fencing our write.
        PgCommandLedger(pg_dsn).rehydrate()
        return {"run_id": "exec-fenced", "status": "succeeded"}

    ledger.approve_command("cmd-fenced", "sha-fenced", "aayan", WS)
    run, receipt, executed = ledger.run_command(
        "cmd-fenced", WS, execute, content_sha256="sha-fenced"
    )

    assert executed is True
    assert run["state"] != "succeeded"
    assert receipt is None
    row = _fetch_run(pg_dsn, "cmd-fenced")
    assert row["state"] == "unknown"
    assert row["lease_epoch"] == 1
    assert row["receipt_json"] is None
    assert row["receipt_ref"] is None
