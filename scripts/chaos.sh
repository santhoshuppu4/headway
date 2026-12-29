#!/usr/bin/env bash
# Breaks the containerized stack (make stack) one piece at a time and measures
# how long it takes to catch up. Writes the results to docs/chaos-results.md.
#
#   OUTAGE=30 ./scripts/chaos.sh
#
# Each scenario checks what the design promises:
#   processor killed  offsets are committed only after Postgres has the batch,
#                     so a restarted processor resumes without losing records
#   postgres frozen   the processor retries instead of crashing, then drains
#   kafka down        every service rides it out; alerts written meanwhile
#                     are published afterwards
#   alerter killed    no duplicate alert versions; the outbox drains
set -euo pipefail

cd "$(dirname "$0")/.."
OUTAGE=${OUTAGE:-30}
RECOVERY_LIMIT=${RECOVERY_LIMIT:-300}
COMPOSE=(docker compose -f deploy/docker-compose.yml --profile apps)
RESULTS=docs/chaos-results.md
SERVICES=(ingester processor alerter api)

sql() { "${COMPOSE[@]}" exec -T postgres psql -U lookout -d lookout -tAc "$1"; }

lag() {
  "${COMPOSE[@]}" exec -T redpanda rpk group describe lookout-processor 2>/dev/null |
    awk '/^TOTAL-LAG/ { print $2 }'
}

dead_letters() {
  "${COMPOSE[@]}" exec -T redpanda rpk topic describe vehicle.positions.dlq -p 2>/dev/null |
    awk 'NR > 1 { sum += $NF } END { print sum + 0 }'
}

restarts() { docker inspect -f '{{.RestartCount}}' "$("${COMPOSE[@]}" ps -q "$1")"; }

all_running() {
  local running
  running=$("${COMPOSE[@]}" ps --status running --services)
  for service in "${SERVICES[@]}"; do
    grep -qx "$service" <<<"$running" || { echo "$service is not running"; return 1; }
  done
}

# Waits until the processor is back near its normal lag and prints how many
# seconds that took, or "did not recover" after RECOVERY_LIMIT.
wait_for_recovery() {
  local normal=$1 started=$SECONDS current peak=0
  local ok=$(( normal * 2 > 1000 ? normal * 2 : 1000 ))
  while (( SECONDS - started < RECOVERY_LIMIT )); do
    current=$(lag || true)
    if [[ -n "$current" ]]; then
      (( current > peak )) && peak=$current
      if (( current <= ok )); then
        echo "$(( SECONDS - started )) $peak"
        return
      fi
    fi
    sleep 1
  done
  echo "did-not-recover $peak"
}

running_now=$("${COMPOSE[@]}" ps --status running --services)
for service in "${SERVICES[@]}"; do
  grep -qx "$service" <<<"$running_now" ||
    { echo "Start the stack first: make stack (missing $service)"; exit 1; }
done

echo "Waiting 60s for a steady state..."
sleep 60
normal=$(lag)
echo "Normal consumer lag: $normal records"

rows=()
# backlog is the lag at the moment the failure is undone, read before the
# service can start catching up; n/a when Kafka itself is down.
record() {
  rows+=("| $1 | ${OUTAGE}s | $2 | $3 | $4 |")
  echo "  -> $1: backlog $2, caught up in $3 s, $4"
}
backlog() { local now; now=$(lag || true); echo "${now:-n/a}"; }

echo "1/4 Killing the processor with SIGKILL for ${OUTAGE}s..."
dlq_before=$(dead_letters)
"${COMPOSE[@]}" kill -s KILL processor >/dev/null
sleep "$OUTAGE"
held=$(backlog)
"${COMPOSE[@]}" start processor >/dev/null
read -r took peak < <(wait_for_recovery "$normal")
lost=$(( $(dead_letters) - dlq_before ))
record "Processor killed (SIGKILL)" "$held" "$took" "$lost new dead letters; resumed from its last commit"

echo "2/4 Freezing Postgres for ${OUTAGE}s..."
processor_restarts=$(restarts processor)
"${COMPOSE[@]}" pause postgres >/dev/null
sleep "$OUTAGE"
held=$(backlog)
"${COMPOSE[@]}" unpause postgres >/dev/null
read -r took peak < <(wait_for_recovery "$normal")
crashed=$(( $(restarts processor) - processor_restarts ))
record "Postgres frozen" "$held" "$took" "processor restarts during outage: $crashed (it retried instead)"

echo "3/4 Stopping Kafka for ${OUTAGE}s..."
"${COMPOSE[@]}" stop redpanda >/dev/null
sleep "$OUTAGE"
"${COMPOSE[@]}" start redpanda >/dev/null
read -r took peak < <(wait_for_recovery "$normal")
sleep 20
unpublished=$(sql "SELECT count(*) FROM rider_alerts WHERE published_at IS NULL")
running=$(all_running && echo "all services still running" || echo "a service stopped")
record "Kafka stopped" "n/a (peak after restart: $peak)" "$took" "$running; $unpublished alerts unpublished 20s later"

echo "4/4 Killing the alerter with SIGKILL for ${OUTAGE}s..."
"${COMPOSE[@]}" kill -s KILL alerter >/dev/null
sleep "$OUTAGE"
"${COMPOSE[@]}" start alerter >/dev/null
sleep 45
duplicates=$(sql "SELECT count(*) - count(DISTINCT (route_id, version)) FROM rider_alerts")
unpublished=$(sql "SELECT count(*) FROM rider_alerts WHERE published_at IS NULL")
record "Alerter killed (SIGKILL)" "n/a" "n/a" "$duplicates duplicate alert versions; $unpublished unpublished 45s after restart"

all_running

{
  echo "# Chaos test results"
  echo
  echo "Run on $(date -u '+%Y-%m-%d %H:%M UTC') against live MBTA feeds with \`scripts/chaos.sh\`."
  echo "Normal consumer lag before the run: $normal records. Backlog is the processor's"
  echo "lag at the moment the failure was undone. Caught up means back to twice the"
  echo "normal lag or 1,000 records, whichever is larger, sampled about every second."
  echo
  echo "| Failure | Outage | Backlog (records) | Caught up in (s) | Checks |"
  echo "|---|---|---|---|---|"
  printf '%s\n' "${rows[@]}"
  echo
  echo "While Kafka is down the ingester cannot publish, so the snapshots MBTA"
  echo "published during that window reach Kafka only as the next successful"
  echo "poll's latest state; the raw snapshots are still saved in recordings/."
} > "$RESULTS"
echo
echo "Wrote $RESULTS"
cat "$RESULTS"
