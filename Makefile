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

.PHONY: proto test venv up up-unsafe down wipe logs client exp load chaos heal check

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
# QKV_UNSAFE_READS_A=0 so a normal start always (re)creates group A with safe reads,
# even right after make up-unsafe.
up:
	QKV_UNSAFE_READS_A=0 $(COMPOSE) up -d --build

# Phase 7 only: recreate group A's nodes with --unsafe-reads (reads skip VerifyLeader).
# Data volumes are kept. make up puts the safe nodes back.
up-unsafe:
	QKV_UNSAFE_READS_A=1 $(COMPOSE) up -d --build a1 a2 a3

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

# Chaos run (D18, D19): one run id shared by both sides. The harness runs in a container and
# writes chaos/out/<EXP>-<run>.history.jsonl; unless EXP=baseline, chaos/experiments/<EXP>.py runs
# on the host (Docker CLI, never a mounted socket) and writes <EXP>-<run>.faults.jsonl.
# Then runs the Porcupine checker on the history (D22). Fails if the harness, the
# injector or the check fails. Example: make chaos EXP=kill_leader DURATION=60
DURATION ?= 60
chaos:
	@test -n "$(EXP)" || { echo 'usage: make chaos EXP=<name> [DURATION=60] [ARGS="--clients 10"]'; exit 2; }
	@test "$(EXP)" = baseline || test -f chaos/experiments/$(EXP).py || { echo "no chaos/experiments/$(EXP).py"; exit 2; }
	@mkdir -p chaos/out
	@RUN=$$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n'); INJ=; \
	if [ "$(EXP)" != baseline ]; then \
	  PYTHONPATH=chaos chaos/.venv/bin/python chaos/experiments/$(EXP).py \
	    --exp $(EXP) --run $$RUN --duration $(DURATION) --out chaos/out & INJ=$$!; \
	fi; \
	$(COMPOSE) run --rm --build --entrypoint python client harness.py \
	  --exp $(EXP) --run $$RUN --duration $(DURATION) $(ARGS); H=$$?; \
	I=0; if [ -n "$$INJ" ]; then wait $$INJ; I=$$?; fi; \
	echo "chaos $(EXP)-$$RUN: harness exit $$H, injector exit $$I"; \
	go run ./checker chaos/out/$(EXP)-$$RUN.history.jsonl; C=$$?; \
	echo "chaos $(EXP)-$$RUN: checker exit $$C (0 linearizable, 1 violation, 3 no verdict)"; \
	echo "dashboard: http://127.0.0.1:3000/d/quorumkv?from=now-5m&to=now"; \
	[ $$H -eq 0 ] && [ $$I -eq 0 ] && [ $$C -eq 0 ]

# Undo every fault on every container (unpause, start, reconnect, tc and iptables). Never
# touches volumes. For when an injector was killed outright and couldn't heal itself.
heal:
	PYTHONPATH=chaos chaos/.venv/bin/python chaos/faults.py heal

# Load test through the routers (D17), e.g. make load ARGS="--threads 20 --duration 30 --group A".
# Writes chaos/out/load-<run>.jsonl and prints throughput, latency and the verify result.
load:
	@mkdir -p chaos/out
	$(COMPOSE) run --rm --build --entrypoint python client load.py $(ARGS)

# Check a history file for linearizability (Porcupine, D22). FILE may be .jsonl or .jsonl.gz.
check:
	@test -n "$(FILE)" || { echo "usage: make check FILE=<history.jsonl[.gz]>"; exit 2; }
	go run ./checker $(FILE)
