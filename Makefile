.PHONY: build test test-race proto run-cluster stop-cluster demo bench bench-30m docker-up docker-down clean

build:
	go build -o bin/raftkv ./cmd/raftkv

test:
	go test -v ./...

test-race:
	go test -race -v ./...

proto:
	protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/raft/v1/raft.proto

run-cluster: build
	./scripts/run-cluster.sh

stop-cluster:
	./scripts/stop-cluster.sh

demo: build
	./scripts/demo.sh

bench:
	go run ./cmd/raftkv-bench -duration=20s -concurrency=8 -write-pct=70

bench-30m:
	go run ./cmd/raftkv-bench -duration=30m -interval=5m -concurrency=8 -write-pct=70

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down -v

clean:
	rm -rf bin data
