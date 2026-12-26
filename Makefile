# The client container runs as you, so files it writes in chaos/out are yours.
export HOST_UID := $(shell id -u)
export HOST_GID := $(shell id -g)

# Make protoc find protoc-gen-go and protoc-gen-go-grpc in Go's bin folder.
GOBIN := $(shell go env GOPATH)/bin
export PATH := $(GOBIN):$(PATH)

PROTO_DIR := proto
PROTO_OUT := proto/kvpb
VENV := chaos/.venv
COMPOSE := docker compose -f deploy/compose.yml

.PHONY: proto test venv up down wipe logs client exp load chaos

# Regenerate code: Go for every proto/*.proto into proto/kvpb/; Python for the
# client API only (kv.proto) into chaos/kvpb/, so scripts can `from kvpb import kv_pb2`.
# command.proto is the internal Raft log format: Go only, clients never see it.
proto:
	mkdir -p $(PROTO_OUT)
	protoc --proto_path=$(PROTO_DIR) \
		--go_out=$(PROTO_OUT) --go_opt=paths=source_relative \
		--go-grpc_out=$(PROTO_OUT) --go-grpc_opt=paths=source_relative \
		$(wildcard $(PROTO_DIR)/*.proto)
	$(VENV)/bin/python -m grpc_tools.protoc -Ikvpb=$(PROTO_DIR) \
		--python_out=chaos --pyi_out=chaos --grpc_python_out=chaos \
		$(PROTO_DIR)/kv.proto

# Create the Python virtualenv for chaos/ scripts and install its packages.
venv:
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install -r chaos/requirements.txt

# Run all Go unit tests.
test:
	go test ./...

# Build the images and start the cluster in the background.
up:
	$(COMPOSE) up -d --build

# Stop and remove the containers. Named volumes (each node's raft.db and
# snapshots) are kept, so the next `make up` restarts the same cluster.
# To also wipe the data: docker compose -f deploy/compose.yml down -v
down:
	$(COMPOSE) down

# Deletes ALL nodes' data, every group at once (D15). Never wipe one node alone:
# a wiped first node bootstraps a second cluster, and a wiped joiner comes back
# having forgotten its term and vote.
wipe:
	$(COMPOSE) down -v

# Follow the logs of every node.
logs:
	$(COMPOSE) logs -f

# Run the Python client inside the network, e.g. make client ARGS="--addr a1:50051 get k1"
client:
	$(COMPOSE) run --rm --build client $(ARGS)

# Run one experiment inside the network, e.g. make exp NAME=write_loop ARGS="..."
exp:
	@test -n "$(NAME)" || { echo 'usage: make exp NAME=<script> [ARGS="..."]   (runs chaos/experiments/<script>.py)'; exit 2; }
	@mkdir -p chaos/out
	$(COMPOSE) run --rm --build --entrypoint python client experiments/$(NAME).py $(ARGS)

# Chaos run (D18): the harness in a container writes chaos/out/<EXP>-<run>.history.jsonl.
# EXP=baseline is the fault-free run. The host-side fault injector hooks in here next (6a).
chaos:
	@test -n "$(EXP)" || { echo 'usage: make chaos EXP=<name> [ARGS="--clients 10 --duration 60"]'; exit 2; }
	@mkdir -p chaos/out
	$(COMPOSE) run --rm --build --entrypoint python client harness.py --exp $(EXP) $(ARGS)

# Load test through the routers (D17), e.g. make load ARGS="--threads 20 --duration 30 --group A".
# Writes chaos/out/load-<run>.jsonl and prints throughput, latency and the verify result.
load:
	@mkdir -p chaos/out
	$(COMPOSE) run --rm --build --entrypoint python client load.py $(ARGS)
