DATABASE_URL ?= postgres://clearinghouse:clearinghouse@localhost:5434/clearinghouse?sslmode=disable
REDIS_ADDR ?= localhost:6379
HTTP_ADDR ?= :8080

.PHONY: up down reset logs migrate migrate-status seed run build test test-unit test-integration vet

up:
	docker compose up -d --wait

down:
	docker compose down

reset:
	docker compose down -v
	docker compose up -d --wait

logs:
	docker compose logs -f

migrate:
	DATABASE_URL="$(DATABASE_URL)" go run ./cmd/migrate -action=up

migrate-status:
	DATABASE_URL="$(DATABASE_URL)" go run ./cmd/migrate -action=status

seed:
	DATABASE_URL="$(DATABASE_URL)" go run ./cmd/migrate -action=seed

run:
	DATABASE_URL="$(DATABASE_URL)" REDIS_ADDR="$(REDIS_ADDR)" HTTP_ADDR="$(HTTP_ADDR)" go run ./cmd/api

build:
	go build -o bin/api ./cmd/api
	go build -o bin/migrate ./cmd/migrate

vet:
	go vet ./...

test-unit:
	go test -v -race -short ./...

test:
	DATABASE_URL="$(DATABASE_URL)" REDIS_ADDR="$(REDIS_ADDR)" go test -v -race -count=1 ./...
