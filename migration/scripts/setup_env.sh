#!/usr/bin/env bash
# Provision the PySpark runtime on a single host: Python venv, JDBC drivers,
# and the warehouse stand-ins (Oracle Free for ORA_DW, Postgres for TERA_DW).
set -euo pipefail
HERE="$(cd "$(dirname "$0")/.." && pwd)"
VENV="${MIGRATION_VENV:-$HOME/venvs/pyspark}"
JARS="${MIGRATION_JARS:-$HOME/work/jars}"

python3 -m venv "$VENV"
"$VENV/bin/pip" install -q -r "$HERE/requirements.txt"

mkdir -p "$JARS"
fetch() { [ -f "$JARS/$(basename "$1")" ] || curl -fsSL --retry 5 --retry-delay 3 -o "$JARS/$(basename "$1")" "$1"; }
fetch https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/23.5.0.24.07/ojdbc11-23.5.0.24.07.jar
fetch https://repo1.maven.org/maven2/com/teradata/jdbc/terajdbc/20.00.00.34/terajdbc-20.00.00.34.jar
fetch https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar

if [ "${SKIP_DB:-0}" != "1" ]; then
  docker compose -f "$HERE/scripts/warehouse-compose.yml" up -d
fi
echo "setup_env: venv=$VENV jars=$JARS"
