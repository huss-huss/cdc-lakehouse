#!/usr/bin/env bash
# End-to-end demo: Postgres -> Debezium -> Kafka -> bronze -> silver, then a live update + delete.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] || cp .env.example .env

SPARK="docker compose run --rm -T spark"
# -q hides the "UPDATE n" tag; grep keeps only ids, so "no row" really is empty.
psql_ids() { docker compose exec -T postgres psql -qAt -U shop -d shop -c "$1" | grep -E '^[0-9]+$' || true; }
step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

step "1. Start the stack (Postgres, Kafka, Debezium, SeaweedFS)"
make -s up
docker compose build -q spark

step "2. Register the Debezium connector"
make -s connector

step "3. Generate source traffic (inserts, updates, deletes)"
make -s seed EVENTS="${EVENTS:-300}"

step "4. Kafka -> bronze -> silver"
$SPARK /app/jobs/pipeline.py --once 2>/dev/null

step "5. Silver vs Postgres"
$SPARK /app/jobs/verify.py 2>/dev/null

step "6. Live change: ship one order, delete another"
UPD=$(psql_ids "UPDATE orders SET status='shipped', updated_at=now() WHERE id=(SELECT min(id) FROM orders WHERE status='paid') RETURNING id" | head -1)
DEL=$(psql_ids "DELETE FROM orders WHERE id=(SELECT max(id) FROM orders WHERE status IN ('cancelled','delivered')) RETURNING id" | head -1)
echo "updated order ${UPD:-none} -> shipped; deleted order ${DEL:-none}"
sleep 3  # Debezium picks the change up from the WAL within ~1s

step "7. Process only the new events"
$SPARK /app/jobs/pipeline.py --once 2>/dev/null
$SPARK /app/jobs/query.py \
  "select id, status, amount, _op, _lsn, _is_deleted from silver_orders where id in (${UPD:-0}, ${DEL:-0})" 2>/dev/null

step "8. Silver vs Postgres again"
$SPARK /app/jobs/verify.py 2>/dev/null

step "9. Quality: quarantine bad rows, Great Expectations gates, rebuild gold"
$SPARK /app/jobs/batch.py 2>/dev/null || echo "!! a quality gate failed: gold was not refreshed (see below)"
$SPARK /app/jobs/query.py \
  "select id, email, country, _failed_rules from quarantine_customers limit 5" \
  "select id, currency, _failed_rules from quarantine_orders limit 5" \
  "select * from gold_daily_revenue order by order_date, currency" 2>/dev/null

step "10. Pipeline health: Kafka lag, row counts, freshness"
$SPARK /app/jobs/metrics.py 2>/dev/null
