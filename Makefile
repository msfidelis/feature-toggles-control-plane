BUF := go run github.com/bufbuild/buf/cmd/buf@v1.57.2
TEST_DB := postgres://toggles:toggles@localhost:$(or $(POSTGRES_PORT),5432)

.PHONY: proto test test-postgres up down logs run-bbolt run-data-plane run-frontend

proto: ## gera o código gRPC nos dois módulos
	$(BUF) lint
	$(BUF) generate

test: ## testes sem dependências externas (driver bbolt)
	cd control-plane && go vet ./... && go test -race ./...
	cd data-plane && go vet ./... && go test -race ./...
	cd frontend && go vet ./... && go test -race ./...

test-postgres: ## inclui o contrato do driver Postgres, em um banco separado
	docker compose up -d --wait postgres
	docker compose exec -T postgres psql -U toggles -d toggles -c 'DROP DATABASE IF EXISTS toggles_test WITH (FORCE)' -c 'CREATE DATABASE toggles_test'
	cd control-plane && TEST_DATABASE_URL=$(TEST_DB)/toggles_test go test -race -count=1 ./...

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f checkout-a checkout-b payments-a

run-bbolt: ## control plane local, réplica única, sem Docker
	cd control-plane && STORE_DRIVER=bbolt BBOLT_PATH=toggles.db go run .

run-data-plane: ## NAMESPACE=checkout make run-data-plane
	cd data-plane && go run . -namespace $(or $(NAMESPACE),default)

run-frontend: ## interface em http://localhost:3000, control plane em localhost:8080
	cd frontend && go run .
