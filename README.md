# Veta Engine

Canonical protocol coordinator, task graph, and execution runner for VetaOS.

## Principles
1. **Engine Enforced**: Every project intake deterministically selects a pinned workflow and materializes a canonical task DAG.
2. **Fail-Closed Security**: Sessions come from environment configuration; tasks cannot be run before explicit approval by a `lead_engineer` or `architect` with exact protocol digest verification, and a completed task cannot execute twice.
3. **No Phantom Tasks**: Tasks must satisfy dependency prerequisites before admission.

## Command Ledger Durability
The command ledger defaults to SQLite `:memory:`, so ledger runs are not durable across process restarts. Set `VETA_ENGINE_LEDGER_DB` to a file path for durability. `VETA_ENGINE_DB` and `VETA_ENGINE_LEDGER_DB` must not point at the same filesystem file, including symlink and hardlink aliases; startup fails with a configuration error if they do.

## Postgres Backend
Set `VETA_ENGINE_DSN=postgresql://...` to run both the protocol store and the command ledger in schema `engine` of that Postgres database. When it is set, `VETA_ENGINE_DB` and `VETA_ENGINE_LEDGER_DB` are ignored and no SQLite file is opened; when it is unset the SQLite behaviour above is unchanged. Startup bootstraps schema `engine` idempotently (`CREATE ... IF NOT EXISTS`, `engine.schema_version = 1`) and rehydrates the ledger: terminal runs are kept as recorded, `queued` runs stay claimable, and runs left `running` without an outcome are fenced (`lease_epoch + 1`) and set to `unknown`, never re-executed. Startup logs one line `REHYDRATE pending=<a> unknown=<b> terminal=<c>`. Rig deployment, override file and rollback (`docker compose -p veta-engine-p4b down`; the `vetaos` database is kept and dropping it is owner-gated) are documented in `deploy/rig/README.md`.

## Tests
```bash
# Local testing
PYTHONPATH=. pytest -v tests/

# Docker build and container test
docker compose build
docker compose up -d veta-router veta-engine
docker compose run --rm integration-test
docker compose down
```
