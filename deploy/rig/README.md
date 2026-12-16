# Rig deployment assets (P4b)

Rig only. These files deploy the `veta-engine` service from the repo `Dockerfile` with the Postgres
backend selected by `VETA_ENGINE_DSN` into the `vetaos` database (schema `engine`) on the rig's
existing Postgres instance. Nothing here runs on the Mac.

## Files

- `compose.rig.yml` — compose project `veta-engine-p4b`, container `veta-engine-p4b`, port published
  on `127.0.0.1` only (`127.0.0.1:${VETA_ENGINE_PORT}:8000`), `env_file` `${HOME}/veta-ops/engine.env`,
  `host.docker.internal:host-gateway` so the container can reach the host-published Postgres port.
- `backup-drill.sh` — dump `vetaos`, restore into `vetaos_restore_drill`, compare per-table row counts
  and an ordered content checksum for every table in schema `engine`, drop the scratch database,
  exit nonzero on mismatch.

## Rig-only env file

`~/veta-ops/engine.env` (mode `600`, never committed, never printed). Keys used:

- `VETA_ENGINE_DSN=postgresql://veta_engine:<password>@host.docker.internal:<pg_port>/vetaos`
- `VETA_ENGINE_PORT` is read by compose interpolation from the shell environment (or a local uncommitted
  `.env` next to the compose file), not from `env_file`. Export it before deploying: the free loopback
  port chosen on the rig after `ss -ltn` (never 8000 if taken, 4740, 7811, 7815, 7816, 8090-8095, 8443).

The `vetaos` database and the `veta_engine` role (owner of schema `engine`) are created once on the rig;
schema bootstrap is idempotent at startup (`CREATE SCHEMA IF NOT EXISTS engine`, `CREATE TABLE IF NOT EXISTS`,
`engine.schema_meta.schema_version = 1`). Later `ALTER`s of populated tables are owner-gated migrations.
`veta_engine` needs `CREATEDB` for the backup drill scratch database, or the drill runs as the database owner.

## Deploy

From the repo root on the rig:

```bash
export VETA_ENGINE_PORT=<loopback port>
docker compose -f deploy/rig/compose.rig.yml up -d --build
curl -fsS "http://127.0.0.1:${VETA_ENGINE_PORT}/health/ready"
```

The engine needs no `veta-router` to become ready; `/engine/v1/projects/intake-routed` is the only route
that calls the router.

## Startup rehydration

With `VETA_ENGINE_DSN` set, each startup reloads ledger state and logs one line:

```
REHYDRATE pending=<a> unknown=<b> terminal=<c>
```

- terminal (`succeeded`, `failed`, `cancelled`) runs are kept as recorded;
- `queued` (pending) runs stay claimable;
- runs left `running` (claimed without a recorded outcome) are fenced: `lease_epoch + 1` and state set to
  `unknown`. They are never re-executed by startup, and replaying their `command_id` is rejected (`409`).

## Execution fence

`veta_engine/executor.py` contains only `MockExecutor`: it builds a synthetic receipt in-process and
appends it to a list. It opens no network connection, runs no subprocess and writes no file, so the
deployed engine has no external write path through its executor and no extra executor setting is set here.
Drills use isolated fixture commands only.

## Rollback

```bash
docker compose -p veta-engine-p4b down
```

This removes the service and its container. The `vetaos` database is kept; dropping it is owner-gated.

## Backup/restore drill

```bash
bash deploy/rig/backup-drill.sh
```

Writes `pg_dump -Fc vetaos` to `/mnt/data/vetaos-backups/drill-<utc>.dump` (mode `600`, separate from the
other backup directory), restores into `vetaos_restore_drill`, compares every `engine` table's row count and
ordered row-text md5, drops the scratch database, and exits nonzero on any mismatch. Connection comes from
`VETA_ENGINE_DSN` (loaded from `~/veta-ops/engine.env` when unset) or the standard `PG*` env vars.
`VETAOS_BACKUP_DIR` overrides the output directory for local checks. Nightly scheduling and encryption of
`vetaos` dumps are owner follow-ups, not part of P4b.

## Secrets

Never print, commit or log `VETA_ENGINE_DSN` or any password. The compose file and script read the env file
and pass values through process environment only.
