# VetaOS backup/restore drill for the vetaos database (schema engine only).
# Dumps vetaos, restores into vetaos_restore_drill, compares per-table row counts
# and an ordered content checksum for every engine table, then drops the scratch DB.
# Exit nonzero on any mismatch. Uses libpq connection env (PGHOST/PGPORT/PGUSER/PGPASSWORD)
# or VETA_ENGINE_DSN from the rig env file; never prints the DSN or password.
set -euo pipefail

BACKUP_DIR="${VETAOS_BACKUP_DIR:-/mnt/data/vetaos-backups}"
SOURCE_DB="vetaos"
SCRATCH_DB="vetaos_restore_drill"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
DUMP_FILE="${BACKUP_DIR}/drill-${STAMP}.dump"

if [[ -z "${VETA_ENGINE_DSN:-}" && -r "${HOME}/veta-ops/engine.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  . "${HOME}/veta-ops/engine.env"
  set +a
fi

if [[ -n "${VETA_ENGINE_DSN:-}" ]]; then
  eval "$(python3 - "${VETA_ENGINE_DSN}" <<'PY'
import shlex
import sys
from urllib.parse import unquote, urlsplit

url = urlsplit(sys.argv[1])
if url.scheme not in ("postgresql", "postgres"):
    sys.exit("unsupported VETA_ENGINE_DSN scheme")
values = {
    "PGHOST": url.hostname or "",
    "PGPORT": str(url.port or 5432),
    "PGUSER": unquote(url.username or ""),
    "PGPASSWORD": unquote(url.password or ""),
}
for key, value in values.items():
    if value:
        print(f"export {key}={shlex.quote(value)}")
PY
)"
fi

mode="$(umask)"
umask 077
mkdir -p "${BACKUP_DIR}"
pg_dump -Fc -f "${DUMP_FILE}" "${SOURCE_DB}"
chmod 600 "${DUMP_FILE}"
umask "${mode}"
echo "DRILL_BACKUP file=${DUMP_FILE} mode=600"

cleanup() {
  dropdb --if-exists "${SCRATCH_DB}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

dropdb --if-exists "${SCRATCH_DB}"
createdb "${SCRATCH_DB}"
pg_restore --no-owner --no-privileges --exit-on-error -d "${SCRATCH_DB}" "${DUMP_FILE}"

table_digests() {
  local db="$1"
  local tables
  tables="$(psql -X -A -t -v ON_ERROR_STOP=1 -d "${db}" \
    -c "SELECT table_name FROM information_schema.tables WHERE table_schema = 'engine' AND table_type = 'BASE TABLE' ORDER BY table_name;")"
  if [[ -z "${tables}" ]]; then
    echo "DRILL_FAIL no tables in schema engine of ${db}" >&2
    return 1
  fi
  local table
  while IFS= read -r table; do
    [[ -z "${table}" ]] && continue
    psql -X -A -t -v ON_ERROR_STOP=1 -d "${db}" -c \
      "SELECT '${table},' || count(*) || ',' || coalesce(md5(string_agg(r::text, E'\n' ORDER BY r::text)), '-') FROM engine.\"${table}\" r;"
  done <<< "${tables}"
}

SOURCE_DIGEST="$(table_digests "${SOURCE_DB}")"
RESTORE_DIGEST="$(table_digests "${SCRATCH_DB}")"

if [[ "${SOURCE_DIGEST}" != "${RESTORE_DIGEST}" ]]; then
  echo "DRILL_FAIL backup=${DUMP_FILE} reason=digest_mismatch" >&2
  diff <(printf '%s\n' "${SOURCE_DIGEST}") <(printf '%s\n' "${RESTORE_DIGEST}") >&2 || true
  exit 1
fi

echo "DRILL_OK backup=${DUMP_FILE} tables_match=true"
while IFS= read -r line; do
  [[ -n "${line}" ]] && echo "DRILL_TABLE ${line}"
done <<< "${SOURCE_DIGEST}"
