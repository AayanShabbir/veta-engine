# Veta Engine

Canonical protocol coordinator, task graph, and execution runner for VetaOS.

## Principles
1. **Engine Enforced**: Every project intake deterministically selects a pinned workflow and materializes a canonical task DAG.
2. **Fail-Closed Security**: Tasks cannot be run before explicit human approval with exact protocol digest verification.
3. **No Phantom Tasks**: Tasks must satisfy dependency prerequisites before admission.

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
