.PHONY: run generate migrate migrate-down test test-integration lint

PROTOC ?= protoc
PROTO_ROOT := contracts/proto
PROTO_OUT := internal/generated
PUSH_PACKAGE := github.com/saifullinartem/saifullin_golang/internal/generated/push/v1;pushv1

run:
	@set -e; set -a; . ./.env.example; if [ -f .env ]; then . ./.env; fi; set +a; go run ./cmd/trip-service

generate:
	mkdir -p $(PROTO_OUT)
	$(PROTOC) -I $(PROTO_ROOT) \
		'--plugin=protoc-gen-go=$(CURDIR)/scripts/protoc-gen-go' \
		'--plugin=protoc-gen-go-grpc=$(CURDIR)/scripts/protoc-gen-go-grpc' \
		--go_out=$(PROTO_OUT) --go_opt=paths=source_relative '--go_opt=Mpush/v1/push.proto=$(PUSH_PACKAGE)' \
		--go-grpc_out=$(PROTO_OUT) --go-grpc_opt=paths=source_relative '--go-grpc_opt=Mpush/v1/push.proto=$(PUSH_PACKAGE)' \
		trip/v1/trip_service.proto push/v1/push.proto
	go generate ./internal/... ./cmd/...
	go tool oapi-codegen -generate types,chi-server -include-operation-ids createTrip,getTrip,finishTrip,createTripPosition,listTripPositions,health,ready -package api -o api/trip-service.gen.go contracts/openapi/trip-service.openapi.yaml
	gofmt -w api/trip-service.gen.go

test:
	go test -race ./...
	go test -race -coverprofile=coverage.out ./internal/domain/... ./internal/usecase/...
	go tool cover -func=coverage.out

migrate:
	@set -e; if [ -f .env ]; then set -a; . ./.env; set +a; fi; test -n "$$DATABASE_URL" || { echo 'DATABASE_URL is required'; exit 1; }; go tool goose -dir migrations postgres "$$DATABASE_URL" up

migrate-down:
	@set -e; if [ -f .env ]; then set -a; . ./.env; set +a; fi; test -n "$$DATABASE_URL" || { echo 'DATABASE_URL is required'; exit 1; }; go tool goose -dir migrations postgres "$$DATABASE_URL" down

lint:
	golangci-lint run

test-integration:
	@set -e; set -a; . ./.env.example; if [ -f .env ]; then . ./.env; fi; set +a; go test -race -tags=integration -count=2 ./...
