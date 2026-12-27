COMPOSE := docker compose -f deploy/docker-compose.yml

.PHONY: setup probe test up down ps topics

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

topics:
	$(COMPOSE) exec redpanda rpk topic list
