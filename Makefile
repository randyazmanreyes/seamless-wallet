GOLANGCI_LINT_VERSION ?= v2.16.0
HTTP_PORT ?= 8080
BASE_URL ?= http://localhost:$(HTTP_PORT)

.PHONY: build run test lint vet fmt up down reset k6 check

build:
	go build -o bin/seamless-wallet ./cmd/seamless-wallet

# Needs Postgres and NATS, e.g. the debug compose override.
run:
	go run ./cmd/seamless-wallet serve

# Integration tests start Postgres and NATS with testcontainers (Docker required).
test:
	go test -race -count=1 ./...

# Uses a local golangci-lint if there is one, otherwise the official image.
lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./...; \
	else \
		docker run --rm -v "$(CURDIR)":/app -w /app golangci/golangci-lint:$(GOLANGCI_LINT_VERSION) golangci-lint run ./...; \
	fi

vet:
	go vet ./...

fmt:
	gofmt -w .

up:
	docker compose up --build -d

down:
	docker compose down

# Deletes the demo database and NATS volumes.
reset:
	docker compose down -v

k6:
	k6 run -e BASE_URL=$(BASE_URL) scripts/k6/concurrent-bets.js

check:
	docker compose exec app /seamless-wallet check
