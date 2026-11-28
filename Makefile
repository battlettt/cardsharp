.PHONY: test race eval bench up down chaos audit image lint

test:          ## unit and Kafka integration tests (in-process broker, no Docker)
	go test ./...

race:
	go test -race -count=1 ./...

eval:          ## replay the world and rewrite docs/eval.md
	go run ./cmd/eval

bench:
	go test ./internal/score -run xxx -bench . -benchmem

lint:
	gofmt -l . | (! grep .) && go vet ./...

up:            ## Redpanda + every service + the simulator at 300 txn/s
	docker compose -f deploy/docker-compose.yml up -d --build
	@echo "console: http://localhost:8083   gateway: http://localhost:8080   grpc: localhost:9090"

down:
	docker compose -f deploy/docker-compose.yml down -v

chaos:         ## SIGKILL scorers and the broker under load, then audit
	./deploy/chaos.sh

audit:
	go run ./cmd/audit

image:
	docker build -t cardsharp:dev .

proto:
	protoc --go_out=. --go_opt=module=github.com/battlettt/cardsharp \
	  --go-grpc_out=. --go-grpc_opt=module=github.com/battlettt/cardsharp proto/cardsharp/v1/console.proto
