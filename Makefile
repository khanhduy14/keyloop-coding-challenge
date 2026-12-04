.PHONY: up up-observability down seed demo test test-unit lint run

API_PORT ?= 8080
export API_PORT

up: ## Start postgres + api (builds the image)
	docker compose up -d --build

up-observability: ## Also start Jaeger (:16686) and Prometheus (:9090), with tracing on
	OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 docker compose --profile observability up -d --build

down: ## Stop containers; keeps the database volume
	docker compose --profile observability down

seed: ## DESTRUCTIVE: truncates every table, then loads demo data
	docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -q -U scheduler -d scheduler < seed/seed.sql

demo: seed ## Re-seed, then walk through the booking lifecycle (needs curl + jq)
	./scripts/demo.sh

test: ## All tests, including PostgreSQL integration tests (needs Docker)
	go test -race -count=1 ./...

test-unit: ## Unit tests only, no Docker
	go test -short -count=1 ./...

lint:
	go vet ./...
	golangci-lint run

run: ## Run the API on the host against the compose database
	DATABASE_URL=postgres://scheduler:scheduler@localhost:5433/scheduler?sslmode=disable go run ./cmd/api
