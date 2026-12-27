COMPOSE := docker compose -f deploy/docker-compose.yml
RPK := $(COMPOSE) exec redpanda rpk

.PHONY: setup probe test up down ps ingest topics offsets peek metrics

setup:
	go mod tidy

probe:
	go run ./cmd/feedprobe

test:
	go vet ./...
	go test -race -count=1 ./...

up:
	$(COMPOSE) up -d --wait

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

ingest:
	go run ./cmd/ingester -record recordings

topics:
	$(RPK) topic list

offsets:
	$(RPK) topic describe vehicle.positions -p
	$(RPK) topic describe trip.updates -p

peek:
	$(RPK) topic consume vehicle.positions --num 5 -o start -f '%p/%o  key=%k  %V bytes\n'

metrics:
	curl -s localhost:9101/metrics | grep '^headway_'
