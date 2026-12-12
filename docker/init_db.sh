#!/usr/bin/env bash
# Runs inside the one-shot `sqlserver-init` container (see docker-compose.yml).
# Waits for SQL Server, then executes the DDL scripts in infrastructure_initiation/
# in dependency order. Every script is idempotent, so re-running is safe.
set -euo pipefail

SQLCMD="/opt/mssql-tools18/bin/sqlcmd"
[ -x "$SQLCMD" ] || SQLCMD="/opt/mssql-tools/bin/sqlcmd"

SERVER="${MSSQL_HOST:-sqlserver}"
SCRIPTS_DIR="${SCRIPTS_DIR:-/infrastructure_initiation}"
DB_NAME="${MSSQL_DATABASE:-ORDER_DDS_DOCKER}"   # deliberately different from the local-mode database (ORDER_DDS)
: "${MSSQL_SA_PASSWORD:?MSSQL_SA_PASSWORD must be set}"

run_sql() {
  # -b: non-zero exit on SQL error; -C: trust the dev certificate; -I: QUOTED_IDENTIFIER ON (needed for filtered indexes)
  "$SQLCMD" -S "$SERVER" -U sa -P "$MSSQL_SA_PASSWORD" -C -b -I "$@"
}

echo "[init_db] waiting for SQL Server at ${SERVER} ..."
for i in $(seq 1 60); do
  if run_sql -Q "SELECT 1" >/dev/null 2>&1; then
    echo "[init_db] SQL Server is accepting connections"
    break
  fi
  if [ "$i" -eq 60 ]; then
    echo "[init_db] ERROR: SQL Server did not become ready in time" >&2
    exit 1
  fi
  sleep 2
done

for script in dimensional_db_creation.sql staging_raw_table_creation.sql dimensional_db_table_creation.sql; do
  echo "[init_db] executing ${script}"
  # tr strips CR so the scripts also work if checked out with Windows line endings
  # and sed swaps the database name the scripts were written for (ORDER_DDS) for this container's own
  tr -d '\r' < "${SCRIPTS_DIR}/${script}" | sed "s/ORDER_DDS/${DB_NAME}/g" > "/tmp/${script}"
  run_sql -i "/tmp/${script}"
done

echo "[init_db] ${DB_NAME} initialised successfully"
