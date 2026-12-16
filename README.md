# Veta Engine

Canonical protocol coordinator, task graph, and execution runner for VetaOS.

## Principles
1. **Engine Enforced**: Every project intake deterministically selects a pinned workflow and materializes a canonical task DAG.
2. **Fail-Closed Security**: Sessions come from environment configuration; tasks cannot be run before explicit approval by a `lead_engineer` or `architect` with exact protocol digest verification, and a completed task cannot execute twice.
3. **No Phantom Tasks**: Tasks must satisfy dependency prerequisites before admission.

## Command Ledger Durability
The command ledger defaults to SQLite `:memory:`, so ledger runs are not durable across process restarts. Set `VETA_ENGINE_LEDGER_DB` to a file path for durability. `VETA_ENGINE_DB` and `VETA_ENGINE_LEDGER_DB` must not point at the same filesystem file, including symlink and hardlink aliases; startup fails with a configuration error if they do.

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
