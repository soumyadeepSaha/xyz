# Blinkut flash sale — developer workflow
SQLC_VERSION ?= 1.27.0
export DATABASE_URL ?= postgres://postgres:postgres@localhost:5432/blinkut?sslmode=disable
export REDIS_URL ?= redis://localhost:6379/0

.PHONY: verify rehearsal race generate build test lint run migrate chaos load incident mcp tidy

generate:            ## regenerate type-safe DB code from db/queries + goose migrations
	sqlc generate

tidy:
	go mod tidy

build:
	CGO_ENABLED=0 go build -trimpath -o bin/blinkut ./cmd/blinkut

lint:
	test -z "$$(gofmt -l cmd internal db)"
	go vet ./...
	sqlc diff

test:                ## unit + integration + e2e (needs Postgres and Redis)
	go test -count=1 ./...

migrate: build
	./bin/blinkut migrate

run: build           ## every service in one process
	EVAL_ENABLED=true ./bin/blinkut

chaos: build         ## G1: SIGKILL a consumer mid-flow, prove 0 lost
	PARTITION_LEASE_MS=3000 ./bin/blinkut chaos

load:                ## k6 load test against BASE_URL (default localhost:8080)
	k6 run loadtest/flash-sale.js

incident: build      ## AI-ops demo
	./bin/blinkut incident inventory

verify: build        ## the judges' steps against BASE_URL (default localhost:8080)
	./bin/blinkut verify

rehearsal: build     ## live-deployment dress rehearsal: one process, 100 DB connections, public port only
	scripts/rehearsal.sh

race:                ## the test suite under the race detector
	go test -race -count=1 ./...

mcp: build
	./bin/blinkut mcp
