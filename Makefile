.PHONY: venv install test lint typecheck check proto run-cluster stop-cluster demo bench docker-up docker-down clean

PYTHON := .venv/bin/python

venv:
	python3.12 -m venv .venv
	.venv/bin/pip install --upgrade pip
	.venv/bin/pip install -r requirements.txt ruff mypy

install:
	.venv/bin/pip install -r requirements.txt ruff mypy

test:
	.venv/bin/pytest -v

lint:
	.venv/bin/ruff check .

typecheck:
	.venv/bin/mypy raftkv tests

check: lint typecheck test

proto:
	$(PYTHON) -m grpc_tools.protoc -I proto/raft/v1 --python_out=raftkv/proto --pyi_out=raftkv/proto --grpc_python_out=raftkv/proto proto/raft/v1/raft.proto
	sed -i.bak 's/^import raft_pb2 as/from . import raft_pb2 as/' raftkv/proto/raft_pb2_grpc.py
	rm -f raftkv/proto/raft_pb2_grpc.py.bak

run-cluster:
	./scripts/run-cluster.sh

stop-cluster:
	./scripts/stop-cluster.sh

demo:
	./scripts/demo.sh

bench:
	./scripts/benchmark.sh 15 8 70

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down

clean:
	rm -rf data .pytest_cache .mypy_cache .ruff_cache
