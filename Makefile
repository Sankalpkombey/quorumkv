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

.PHONY: proto test venv up up-unsafe up-safe-a down wipe logs client exp load chaos heal check console demo-gif demo-gif-deps

# Regenerate code: Go for every proto/*.proto into proto/kvpb/; Python for the
# client API (kv.proto) and the admin API (admin.proto, for the console's Status
# calls) into chaos/kvpb/. protoc writes `import kv_pb2`, which only works if
# chaos/kvpb is on the path, so sed turns it into `from kvpb import kv_pb2`.
# command.proto is the internal Raft log format: Go only, clients never see it.
proto: $(VENV_OK)
	mkdir -p $(PROTO_OUT)
	protoc --proto_path=$(PROTO_DIR) \
		--go_out=$(PROTO_OUT) --go_opt=paths=source_relative \
		--go-grpc_out=$(PROTO_OUT) --go-grpc_opt=paths=source_relative \
		$(wildcard $(PROTO_DIR)/*.proto)
	$(VENV)/bin/python -m grpc_tools.protoc -I$(PROTO_DIR) \
		--python_out=chaos/kvpb --pyi_out=chaos/kvpb --grpc_python_out=chaos/kvpb \
		$(PROTO_DIR)/kv.proto $(PROTO_DIR)/admin.proto
	sed -i -E 's/^import (kv|admin)_pb2 as/from kvpb import \1_pb2 as/' chaos/kvpb/*_pb2*.py chaos/kvpb/*.pyi

# Create the Python virtualenv for chaos/ scripts and install its packages. VENV_OK is a marker
# file, so the venv is a real target: every target that runs chaos/.venv/bin/python depends on it,
# a fresh clone gets the venv on first use, and pip runs again only when requirements.txt changes.
VENV_OK := $(VENV)/.installed
venv: $(VENV_OK)
$(VENV_OK): chaos/requirements.txt
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install -r chaos/requirements.txt
	touch $@

# Run all Go unit tests, then the console's Python tests (needs make venv).
test: $(VENV_OK)
	go test ./...
	PYTHONPATH=chaos $(VENV)/bin/python -m unittest discover -s chaos -p '*_test.py'

# Build the images and start the cluster in the background.
# QKV_UNSAFE_READS_A=0 so a normal start always (re)creates group A with safe reads,
# even right after make up-unsafe.
up:
	QKV_UNSAFE_READS_A=0 $(COMPOSE) up -d --build

# Phase 7 only: recreate group A's nodes with --unsafe-reads (reads skip VerifyLeader).
# Data volumes are kept. make up puts the safe nodes back.
# Only a1-a3 are recreated: --no-deps leaves the routers and group B alone, and --no-build keeps
# the image the rest of the cluster runs (make up is where images are rebuilt).
up-unsafe:
	QKV_UNSAFE_READS_A=1 $(COMPOSE) up -d --no-build --no-deps a1 a2 a3

# Put group A's safe nodes back after make up-unsafe, again touching only a1-a3.
up-safe-a:
	QKV_UNSAFE_READS_A=0 $(COMPOSE) up -d --no-build --no-deps a1 a2 a3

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
# RUN=<hex> sets the run id (the console uses it to find the files); default random.
DURATION ?= 60
chaos: $(VENV_OK)
	@test -n "$(EXP)" || { echo 'usage: make chaos EXP=<name> [DURATION=60] [ARGS="--clients 10"]'; exit 2; }
	@test "$(EXP)" = baseline || test -f chaos/experiments/$(EXP).py || { echo "no chaos/experiments/$(EXP).py"; exit 2; }
	@mkdir -p chaos/out
	@RUN=$(if $(RUN),$(RUN),$$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')); INJ=; \
	case "$$RUN" in *[!0-9a-f]*|"") echo "RUN must be lowercase hex"; exit 2;; esac; \
	if [ "$(EXP)" != baseline ]; then \
	  PYTHONPATH=chaos chaos/.venv/bin/python chaos/experiments/$(EXP).py \
	    --exp $(EXP) --run $$RUN --duration $(DURATION) --out chaos/out & INJ=$$!; \
	fi; \
	$(COMPOSE) run --rm --build --name qkv-harness-$$RUN --entrypoint python client harness.py \
	  --exp $(EXP) --run $$RUN --duration $(DURATION) $(ARGS); H=$$?; \
	I=0; if [ -n "$$INJ" ]; then wait $$INJ; I=$$?; fi; \
	echo "chaos $(EXP)-$$RUN: harness exit $$H, injector exit $$I"; \
	go build -o bin/checker ./checker && bin/checker chaos/out/$(EXP)-$$RUN.history.jsonl; C=$$?; \
	case $$C in 0) V=LINEARIZABLE;; 1) V="NOT LINEARIZABLE";; *) V="NO VERDICT";; esac; \
	echo "chaos $(EXP)-$$RUN: checker exit $$C: $$V"; \
	echo "dashboard: http://127.0.0.1:3000/d/quorumkv?from=now-5m&to=now"; \
	[ $$H -eq 0 ] && [ $$I -eq 0 ] && [ $$C -eq 0 ]

# Browser console on http://127.0.0.1:8080 (D25): live node cards, the 8 experiments,
# the stale-read demo, a KV panel and a heal button. Runs on the host, because
# experiments use the Docker CLI; it only ever starts make chaos / make heal /
# make up / make up-unsafe and the stale-read script, never a command from the page.
# CONSOLE_PORT=8081 for another port (still 127.0.0.1 only). Not ARGS: a variable set on the
# make command line reaches every sub-make, and make chaos passes $(ARGS) to the harness.
CONSOLE_PORT ?= 8080
console: $(VENV_OK)
	PYTHONPATH=chaos $(VENV)/bin/python chaos/console.py --port $(CONSOLE_PORT)

# Undo every fault on every container (unpause, start, reconnect, tc and iptables). Never
# touches volumes. For when an injector was killed outright and couldn't heal itself.
heal: $(VENV_OK)
	PYTHONPATH=chaos chaos/.venv/bin/python chaos/faults.py heal

# Load test through the routers (D17), e.g. make load ARGS="--threads 20 --duration 30 --group A".
# Writes chaos/out/load-<run>.jsonl and prints throughput, latency and the verify result.
load:
	@mkdir -p chaos/out
	$(COMPOSE) run --rm --build --entrypoint python client load.py $(ARGS)

# Check a history file for linearizability (Porcupine, D22). FILE may be .jsonl or .jsonl.gz.
# Built, then run, rather than `go run`: go run turns every non-zero exit into 1, which
# would show "no verdict" (3) as "violation" (1).
check:
	@test -n "$(FILE)" || { echo "usage: make check FILE=<history.jsonl[.gz]>"; exit 2; }
	go build -o bin/checker ./checker && bin/checker $(FILE)

# The README's demo GIF: one kill_leader run in the console, recorded in headless Chromium
# (needs make up). Refuses a run that isn't LINEARIZABLE, or has more than 8 unknown or 7 failed in A, or any in B.
demo-gif: $(VENV_OK)
	PYTHONPATH=chaos $(VENV)/bin/python tools/demo_gif.py --out assets/quorumkv-demo.gif

# Once: Playwright into the chaos venv, plus its headless Chromium (~150 MB in ~/.cache/ms-playwright).
demo-gif-deps: $(VENV_OK)
	$(VENV)/bin/pip install -r tools/requirements.txt
	$(VENV)/bin/python -m playwright install --only-shell chromium
