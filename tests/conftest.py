import os
import socket
import subprocess
import uuid

import pytest

os.environ["VETA_ENGINE_DEMO_SESSIONS"] = "1"

PG_BIN = os.environ.get("PG_BIN", "/opt/homebrew/bin")


def _free_loopback_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def pg_cluster(tmp_path_factory):
    """Ephemeral loopback Postgres cluster (initdb + pg_ctl), torn down at module end."""
    initdb = os.path.join(PG_BIN, "initdb")
    pg_ctl = os.path.join(PG_BIN, "pg_ctl")
    if not (os.path.exists(initdb) and os.path.exists(pg_ctl)):
        pytest.fail(f"Postgres binaries not found in {PG_BIN}; Postgres tests must run, not skip")
    base = tmp_path_factory.mktemp("pg_cluster")
    data = base / "data"
    log = base / "postgres.log"
    # LC_ALL=C avoids macOS postmaster aborting ("became multithreaded") on locale init.
    pg_env = {**os.environ, "LC_ALL": "C", "LANG": "C"}
    subprocess.run(
        [initdb, "-D", str(data), "-U", "postgres", "-A", "trust", "--no-sync", "-E", "UTF8"],
        check=True,
        capture_output=True,
        text=True,
        env=pg_env,
    )
    port = _free_loopback_port()
    try:
        subprocess.run(
            [
                pg_ctl,
                "-D",
                str(data),
                "-l",
                str(log),
                "-o",
                f"-p {port} -h 127.0.0.1 -c unix_socket_directories=",
                "-w",
                "-t",
                "30",
                "start",
            ],
            check=True,
            capture_output=True,
            text=True,
            env=pg_env,
        )
    except subprocess.CalledProcessError as exc:
        details = log.read_text() if log.exists() else ""
        raise RuntimeError(f"ephemeral pg start failed: {exc.stderr}\n{details}") from exc
    try:
        yield {"host": "127.0.0.1", "port": port}
    finally:
        subprocess.run(
            [pg_ctl, "-D", str(data), "-m", "immediate", "-w", "stop"],
            capture_output=True,
            text=True,
        )


@pytest.fixture
def pg_dsn(pg_cluster):
    """Fresh database per test on the ephemeral cluster; loopback only."""
    import psycopg

    dbname = f"veta_{uuid.uuid4().hex[:12]}"
    admin_dsn = f"postgresql://postgres@127.0.0.1:{pg_cluster['port']}/postgres"
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{dbname}"')
    yield f"postgresql://postgres@127.0.0.1:{pg_cluster['port']}/{dbname}"
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute(f'DROP DATABASE IF EXISTS "{dbname}" WITH (FORCE)')


class _Backend:
    """One test body, two backends: SQLite file store or ephemeral Postgres."""

    def __init__(self, name, tmp_path, dsn):
        self.name = name
        self.dsn = dsn
        self.engine_db = str(tmp_path / "engine.db")
        self.ledger_db = str(tmp_path / "ledger.db")

    def configure_env(self, env):
        if self.name == "postgres":
            env.setenv("VETA_ENGINE_DSN", self.dsn)
            env.delenv("VETA_ENGINE_DB", raising=False)
            env.delenv("VETA_ENGINE_LEDGER_DB", raising=False)
        else:
            env.delenv("VETA_ENGINE_DSN", raising=False)
            env.setenv("VETA_ENGINE_DB", self.engine_db)
            env.setenv("VETA_ENGINE_LEDGER_DB", self.ledger_db)

    def make_store(self):
        if self.name == "postgres":
            from veta_engine.pg import PgProtocolStore

            return PgProtocolStore(self.dsn)
        from veta_engine.storage import SQLiteProtocolStore

        return SQLiteProtocolStore(db_path=self.engine_db)

    def make_ledger(self):
        if self.name == "postgres":
            from veta_engine.pg import PgCommandLedger

            return PgCommandLedger(self.dsn)
        from veta_engine.ledger import SQLiteCommandLedger

        return SQLiteCommandLedger(db_path=self.ledger_db)

    def run_rows(self, command_id, columns):
        cols = ", ".join(columns)
        if self.name == "postgres":
            import psycopg

            with psycopg.connect(self.dsn) as conn:
                return conn.execute(
                    f"SELECT {cols} FROM engine.engine_runs WHERE command_id = %s", (command_id,)
                ).fetchall()
        import sqlite3

        conn = sqlite3.connect(self.ledger_db)
        try:
            return conn.execute(
                f"SELECT {cols} FROM engine_runs WHERE command_id = ?;", (command_id,)
            ).fetchall()
        finally:
            conn.close()


@pytest.fixture(params=["sqlite", "postgres"])
def backend(request, tmp_path):
    dsn = request.getfixturevalue("pg_dsn") if request.param == "postgres" else None
    return _Backend(request.param, tmp_path, dsn)


@pytest.fixture
def api_env(backend, monkeypatch):
    """Reload veta_engine.api against the parametrized backend, then restore SQLite defaults."""
    import importlib

    import veta_engine.api as api

    backend.configure_env(monkeypatch)
    importlib.reload(api)
    try:
        yield api
    finally:
        for key in ("VETA_ENGINE_DSN", "VETA_ENGINE_DB", "VETA_ENGINE_LEDGER_DB"):
            monkeypatch.delenv(key, raising=False)
        importlib.reload(api)
