COMPOSE := docker compose -f deploy/docker-compose.yml
RPK := $(COMPOSE) exec redpanda rpk
PSQL := $(COMPOSE) exec postgres psql -U headway -d headway
TEST_DB_URL := postgres://headway:headway@localhost:5432/headway_test

.PHONY: setup probe test test-integration up down ps migrate schedule ingest process \
	topics offsets peek metrics incidents late tracks stall-report evaluate alert alerts peek-alerts api console observe stack stack-down images chaos

setup:
	go mod tidy

probe:
	go run ./cmd/feedprobe

test:
	go vet ./...
	go test -race -count=1 ./...

test-integration:
	$(COMPOSE) exec -T postgres psql -U headway -d headway -tc "SELECT 1 FROM pg_database WHERE datname = 'headway_test'" | grep -q 1 \
		|| $(COMPOSE) exec -T postgres createdb -U headway headway_test
	HEADWAY_TEST_DATABASE_URL=$(TEST_DB_URL) go test -race -count=1 -v ./internal/... | grep -E '^(--- |ok|FAIL)'

up:
	$(COMPOSE) up -d --wait

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

migrate:
	cd web && npm ci --silent && npx drizzle-kit migrate
	$(PSQL) -c '\dt'

schedule:
	go run ./cmd/gtfsload
	$(PSQL) -c "SELECT feed_version, loaded_at, stop_times FROM gtfs_feed"

ingest:
	go run ./cmd/ingester -record recordings

process:
	go run ./cmd/processor

# Uses the LLM when ANTHROPIC_API_KEY is set in this shell, templates otherwise.
alert:
	go run ./cmd/alerter

api:
	go run ./cmd/api

# Prometheus and Grafana for services run with go run. Grafana: http://localhost:3001
observe:
	PROMETHEUS_TARGETS=host $(COMPOSE) --profile observability up -d prometheus grafana

# Everything in containers, built from this checkout. Stop any services
# started with go run first: they use the same ports and consumer group.
stack: images
	HOST_UID=$$(id -u) HOST_GID=$$(id -g) PROMETHEUS_TARGETS=stack $(COMPOSE) --profile apps --profile observability up -d --wait

stack-down:
	$(COMPOSE) --profile apps --profile observability down

images:
	$(COMPOSE) --profile apps build ingester console

# Breaks the stack one piece at a time and writes docs/chaos-results.md.
chaos:
	./scripts/chaos.sh

# Opens on http://localhost:3000 and talks to the API on :8080.
console:
	cd console && npm ci --silent && npx next dev -p 3000

topics:
	$(RPK) topic list

offsets:
	$(RPK) topic describe vehicle.positions -p
	$(RPK) topic describe trip.updates -p

peek:
	$(RPK) topic consume vehicle.positions --num 5 -o start -f '%p/%o  key=%k  %V bytes\n'

metrics:
	curl -s localhost:9101/metrics | grep '^headway_'
	curl -s localhost:9102/metrics | grep '^headway_'
	-curl -s localhost:9103/metrics | grep '^headway_'

alerts:
	$(PSQL) -P pager=off -c "SELECT DISTINCT ON (route_id) route_id, version, level, source, fallback_reason, write_ms, headline, body FROM rider_alerts ORDER BY route_id, version DESC"
	$(PSQL) -P pager=off -c "SELECT source, coalesce(fallback_reason, '-') AS reason, count(*), round(avg(write_ms)) AS avg_ms, max(write_ms) AS max_ms, count(*) FILTER (WHERE published_at IS NULL) AS unpublished FROM rider_alerts GROUP BY 1, 2 ORDER BY 3 DESC"

peek-alerts:
	$(RPK) topic consume rider.alerts --num 5 -o start -f '%k  %v\n'

incidents:
	$(PSQL) -P pager=off -c "SELECT route_id, vehicle_id, stop_id, started_at, duration_seconds, detail->>'delay_seconds' AS trip_delay_s FROM open_incidents WHERE kind = 'stalled' ORDER BY started_at"
	$(PSQL) -P pager=off -c "SELECT kind, count(*) FILTER (WHERE resolved_at IS NULL) AS open, count(*) FILTER (WHERE resolution = 'moved') AS moved, count(*) FILTER (WHERE resolution = 'cleared') AS cleared, count(*) FILTER (WHERE resolution = 'silent') AS silent FROM incidents GROUP BY kind"

late:
	$(PSQL) -P pager=off -c "SELECT count(*) AS trips_live, count(*) FILTER (WHERE delay_seconds >= 300) AS late_5min, round(percentile_cont(0.5) WITHIN GROUP (ORDER BY delay_seconds)) AS median_delay_s, round(percentile_cont(0.9) WITHIN GROUP (ORDER BY delay_seconds)) AS p90_delay_s FROM trip_delays WHERE observed_at > (SELECT max(observed_at) FROM trip_delays) - interval '2 minutes'"
	$(PSQL) -P pager=off -c "SELECT o.route_id, coalesce(r.short_name, r.long_name) AS route, count(*) AS late_trips, round(avg((o.detail->>'delay_seconds')::int) / 60.0, 1) AS avg_late_min, round(max((o.detail->>'max_delay_seconds')::int) / 60.0, 1) AS worst_min, count(*) FILTER (WHERE (o.detail->>'vehicle_on_trip')::bool) AS running, count(*) FILTER (WHERE NOT (o.detail->>'vehicle_on_trip')::bool) AS not_started FROM open_incidents o LEFT JOIN gtfs_routes r USING (route_id) WHERE o.kind = 'late' GROUP BY o.route_id, r.short_name, r.long_name ORDER BY late_trips DESC LIMIT 15"

tracks:
	$(PSQL) -c "SELECT count(*) AS vehicles, count(trip_id) AS in_service, max(reported_at) AS latest_report FROM vehicle_tracks"

stall-report:
	SINCE='$(SINCE)' $(COMPOSE) exec -T -e SINCE postgres psql -U headway -d headway < scripts/stall_quality.sql

# Replays recordings/ through the stall rules and scores every alert.
# SINCE and UNTIL are UTC, e.g. make evaluate SINCE='2026-12-27 23:30'
evaluate:
	go run ./cmd/stalleval -recordings recordings -since '$(SINCE)' -until '$(UNTIL)' -json recordings/evaluation.json
