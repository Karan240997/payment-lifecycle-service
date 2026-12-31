#!/usr/bin/env bash
# Requires an already-built jar and native PostgreSQL tools on PATH, or PG_BIN.
set -euo pipefail
cd "$(dirname "$0")/.."
runner_args=()
case "${1:-}" in
  "") runner=scripts/drill.py ;;
  --audit-generation) export SNAPSHOT_DRILL_DISPOSABLE=1; runner=scripts/generation_drill.py ;;
  --audit-publish) export SNAPSHOT_DRILL_DISPOSABLE=1; runner=scripts/atomic_export_drill.py ;;
  --audit-stall) export SNAPSHOT_DRILL_DISPOSABLE=1; runner=scripts/stalled_export_drill.py ;;
  --audit-export) export SNAPSHOT_DRILL_DISPOSABLE=1; runner=scripts/export_drill.py ;;
  --audit-snapshot) export SNAPSHOT_DRILL_DISPOSABLE=1; runner=scripts/snapshot_drill.py ;;
  --reconcile-finalized) runner=scripts/finalized_receipt_drill.py ;;
  --reconcile-ledger) runner=scripts/ledger_drill.py ;;
  --reconcile-authorizations) runner=scripts/authorization_drill.py ;;
  --reconcile-counters) runner=scripts/payment_counter_drill.py ;;
  --receipt-drift) runner=scripts/receipt_drift.py ;;
  --duration-control) export PROJECTION_DISPOSABLE=1 PAYMENTS_LOCK_MODE=MERCHANT; runner=scripts/duration_control.py ;;
  --fixed-offered-rate) export PROJECTION_DISPOSABLE=1 PAYMENTS_LOCK_MODE=MERCHANT; runner=scripts/fixed_offered_rate.py ;;
  --export-budget) export PROJECTION_DISPOSABLE=1 PAYMENTS_LOCK_MODE=MERCHANT; runner=scripts/fixed_offered_rate.py; runner_args=(--calibrate-exports) ;;
  --held-out-rates) export PROJECTION_DISPOSABLE=1 PAYMENTS_LOCK_MODE=MERCHANT; runner=scripts/held_out_rates.py ;;
  --threshold-rates) export PROJECTION_DISPOSABLE=1 PAYMENTS_LOCK_MODE=MERCHANT; runner=scripts/threshold_rates.py ;;
  --pilot-band) export PROJECTION_DISPOSABLE=1 PAYMENTS_LOCK_MODE=MERCHANT; runner=scripts/threshold_rates.py; runner_args=(--repeat-pilots) ;;
  --arrival-rate) export PROJECTION_DISPOSABLE=1 PAYMENTS_LOCK_MODE=MERCHANT; runner=scripts/arrival_rate.py ;;
  --request-start) export PROJECTION_DISPOSABLE=1 PAYMENTS_LOCK_MODE=MERCHANT; runner=scripts/request_start.py ;;
  --sustained-export) export PROJECTION_DISPOSABLE=1 PAYMENTS_LOCK_MODE=MERCHANT; runner=scripts/sustained_export.py ;;
  --export-batching) export PROJECTION_DISPOSABLE=1 PAYMENTS_LOCK_MODE=MERCHANT; runner=scripts/export_batching.py ;;
  --export-foreground) export PROJECTION_DISPOSABLE=1; runner=scripts/export_foreground.py ;;
  --three-statements) export PROJECTION_DISPOSABLE=1; runner=scripts/three_statement_drill.py ;;
  --settlement-bridge) export PROJECTION_DISPOSABLE=1; runner=scripts/settlement_bridge_drill.py ;;
  --settlement-export) export PROJECTION_DISPOSABLE=1; runner=scripts/settlement_export_drill.py ;;
  --settlement-projection) export PROJECTION_DISPOSABLE=1; runner=scripts/settlement_drill.py ;;
  --relay-slow-sink) export RELAY_DRILL_DISPOSABLE=1 PAYMENTS_LOCK_MODE=PAYMENT; runner=scripts/relay_slow_sink.py ;;
  --relay-leases) export RELAY_DRILL_DISPOSABLE=1 PAYMENTS_LOCK_MODE=PAYMENT; runner=scripts/relay_leases.py ;;
  --relay-recovery) export RELAY_DRILL_DISPOSABLE=1 PAYMENTS_LOCK_MODE=PAYMENT; runner=scripts/relay_recovery.py ;;
  --two-instance) runner=scripts/two_instance.py ;;
  *) echo "Usage: $0 [--two-instance|--receipt-drift|--reconcile-finalized|--reconcile-ledger|--reconcile-counters|--reconcile-authorizations|--audit-snapshot|--audit-export|--audit-stall|--audit-publish|--audit-generation|--relay-recovery|--relay-leases|--relay-slow-sink|--settlement-projection|--settlement-export|--settlement-bridge|--three-statements|--export-foreground|--export-batching|--sustained-export|--request-start|--arrival-rate|--duration-control|--fixed-offered-rate|--export-budget|--held-out-rates|--threshold-rates|--pilot-band]" >&2; exit 2 ;;
esac
BIN="${PG_BIN:-$(pg_config --bindir)}"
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
export PGHOST=127.0.0.1 PGPORT="$PORT" PGUSER=demo PGDATABASE=postgres PSQL_BIN="$BIN/psql"
python3 "$runner" "${runner_args[@]}"
