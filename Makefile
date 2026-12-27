COMPOSE := docker compose -f deploy/docker-compose.yml
RPK := $(COMPOSE) exec redpanda rpk
PSQL := $(COMPOSE) exec postgres psql -U headway -d headway
TEST_DB_URL := postgres://headway:headway@localhost:5432/headway_test

.PHONY: setup probe test test-integration up down ps migrate schedule ingest process \
	topics offsets peek metrics incidents tracks stall-report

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

incidents:
	$(PSQL) -c "SELECT kind, route_id, vehicle_id, stop_id, started_at, duration_seconds FROM open_incidents ORDER BY started_at"
	$(PSQL) -c "SELECT count(*) FILTER (WHERE resolved_at IS NULL) AS open, count(*) FILTER (WHERE resolution = 'moved') AS moved, count(*) FILTER (WHERE resolution = 'silent') AS silent, count(*) FILTER (WHERE resolved_at IS NOT NULL AND resolution IS NULL) AS resolved_before_m4a FROM incidents"

tracks:
	$(PSQL) -c "SELECT count(*) AS vehicles, count(trip_id) AS in_service, max(reported_at) AS latest_report FROM vehicle_tracks"

stall-report:
	SINCE='$(SINCE)' $(COMPOSE) exec -T -e SINCE postgres psql -U headway -d headway < scripts/stall_quality.sql
