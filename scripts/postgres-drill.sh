#!/usr/bin/env bash
# Requires an already-built jar and native PostgreSQL tools on PATH, or PG_BIN.
set -euo pipefail
cd "$(dirname "$0")/.."
BIN="${PG_BIN:-$(dirname "$(command -v pg_ctl)")}"
DIR=$(mktemp -d)
cleanup() {
  "$BIN/pg_ctl" -D "$DIR/store" -m immediate stop >/dev/null 2>&1 || true
  rm -rf -- "$DIR"
}
trap cleanup EXIT
PORT=$(python3 - <<'PY'
import socket
with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    print(s.getsockname()[1])
PY
)
"$BIN/initdb" -D "$DIR/store" --auth-local=trust --auth-host=trust --username=demo --no-locale >/dev/null
"$BIN/pg_ctl" -D "$DIR/store" -l "$DIR/db.log" -o "-h 127.0.0.1 -p $PORT -c unix_socket_directories=" -w start >/dev/null || { cat "$DIR/db.log" >&2; exit 1; }
export SPRING_DATASOURCE_URL="jdbc:postgresql://127.0.0.1:$PORT/postgres"
export SPRING_DATASOURCE_USERNAME=demo
export SPRING_DATASOURCE_PASSWORD=
python3 scripts/drill.py
