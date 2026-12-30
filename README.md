# quorumkv

> A sharded, linearizable key-value store on Raft, tested under faults and verified with Porcupine.

**quorumkv is linearizable per key: an acknowledged write is never lost, and every read returns the latest acknowledged value. It keeps serving requests while 2 of 3 nodes in each group are up and connected.**

Checked with the [Porcupine](https://github.com/anishathalye/porcupine) linearizability checker against histories from 8 chaos experiments: leader and follower kills, pauses, network partitions, delay, packet loss and router crashes.

---

## Contents

- [What makes it different](#what-makes-it-different)
- [Quick start](#quick-start)
- [Architecture](#architecture)
- [Consistency model](#consistency-model)
- [Results](#results)
- [Key design decisions](#key-design-decisions)
- [Observability](#observability)
- [Development](#development)
- [Troubleshooting](#troubleshooting)
- [Further reading](#further-reading)
- [License](#license)

---

## What makes it different

Plenty of Raft key-value stores work when nothing goes wrong. quorumkv was built to answer a harder question: **does it still give correct answers when things break, and how do you know?**

- **Sharded:** keys are split across two independent Raft groups (multi-Raft), behind stateless routers.
- **Broken on purpose:** a host-side fault injector kills, pauses and partitions nodes, adds delay and packet loss, and kills routers while clients run.
- **Checked, not assumed:** every client operation is recorded in a history, and Porcupine checks that history for linearizability. Requests whose outcome is unknown stay open in the history, so the checker never assumes they happened, or that they didn't.
- **A real bug, reproduced and caught:** with one safety check disabled, a deposed leader serves stale reads. The checker flags them, and turning the check back on stops them.
- **Observable:** Prometheus metrics and a Grafana dashboard, with every fault marked on the timeline.

**Good for:** learning how Raft-based databases behave under failure, and as a worked example of chaos testing plus linearizability checking.
**Not for:** production use.

**Tech stack:** Go · [hashicorp/raft](https://github.com/hashicorp/raft) · raft-boltdb · gRPC + protobuf · Docker Compose · Python (chaos harness) · Porcupine · Prometheus · Grafana

---

## Quick start

**Prerequisites:** Docker with Compose v2, make, Go 1.27 or newer (the checker is built on your machine), and Python 3 with `venv`.
Only tested on Linux. The fault injector runs on your machine and drives the containers with the Docker CLI, and the network faults run `tc` and `iptables` inside the store containers.

### 30-second demo

```bash
git clone https://github.com/Sankalpkombey/quorumkv.git && cd quorumkv
make up && make console
```

Then open **http://127.0.0.1:8080** and click **Run** on `kill_leader`. The first `make console` also creates the Python virtualenv in `chaos/.venv`.

![Killing group A's leader from the quorumkv console: a new leader takes over and the checker reports LINEARIZABLE](assets/quorumkv-demo.gif)

The run puts load on both groups, kills group A's leader about 10 s in, heals it, and checks the recorded history with Porcupine. It ends with the verdict: **LINEARIZABLE**. Its **Grafana for this run** link opens the dashboard for the run's exact time range.

### The console

The console runs on your machine, because experiments need the Docker CLI, and only listens on 127.0.0.1 (`make console CONSOLE_PORT=8081` for another port). It fits on one screen:

- **Cluster:** a card per node, updated every second: role (leader cards in green), term, commit and applied index, and who it thinks the leader is. A stopped or paused node shows as unreachable.
- **Experiments:** one line each, with a Run button. Hover or focus a line for the prediction and the measured result from the chaos journal. A run is the same `make chaos` you'd type.
- **Run:** ok / failed / unknown per group as the load runs, the fault events, the live output, and the Porcupine verdict for that run's history: LINEARIZABLE, NOT LINEARIZABLE or NO VERDICT. Each run links to Grafana for its exact time range.
- **Stale-read demo** (asks first): restarts group A with `--unsafe-reads`, runs the stale-read scenario, shows the checker catching it, then always restores safe reads. If no read happens to be stale, it says DEMO DIDN'T TRIGGER instead of reporting a pass.
- **Key-value:** Put / Get / Delete through the routers, with the reply shown inline.
- **Stop** and **Heal everything** undo every fault; every run also heals itself at the end.

One run at a time, and nothing it does deletes data. Ctrl-C stops the console, healing first if a run is in progress.

### 1. Start the cluster

```bash
make up
```

This starts 2 Raft groups of 3 nodes (`a1`–`a3`, `b1`–`b3`), 2 routers (`r1`, `r2`), Prometheus and Grafana. Check that everything is running:

```bash
docker compose -f deploy/compose.yml ps
```

### 2. Try it by hand

```bash
make client ARGS="--addr r1:50051 put hello world"
make client ARGS="--addr r1:50051 get hello"
```

The client runs in a container on the cluster network. Each request goes through a router, which finds the key's group and that group's leader.

### 3. Run a chaos experiment

```bash
make chaos EXP=<name> DURATION=40
```

| Experiment | Fault |
| --- | --- |
| `kill_leader` | Kill group A's leader for 10 s |
| `kill_follower` | Kill one of A's followers for 10 s |
| `kill_two` | Kill A's leader and a follower (no majority) for 10 s |
| `pause_leader` | Freeze A's leader with `docker pause` for 5 s |
| `disconnect_leader` | Cut A's leader off the network for 10 s |
| `netem_delay` | Add 200 ms ± 50 ms delay to A's leader for 15 s |
| `netem_loss` | Drop 10% of A's leader's packets for 15 s |
| `kill_router` | Kill router `r1` for 10 s |
| | |
| **`stale_read` (demo)** | Turns off the leader check on reads for group A, makes the old leader serve a stale read, and the checker reports NOT LINEARIZABLE. Restores safe reads afterwards. |

Every experiment can also be run from the console: click **Run** on its line.

`stale_read` isn't a `make chaos` experiment; the console runs it as these steps, which you can also type. It takes longer than the others, because it waits 30 s for the restarted nodes to settle and makes up to 10 attempts. Run the steps one at a time: the script exits non-zero when it finds a stale read, which is the expected result here.

```bash
make up-unsafe     # group A only, with --unsafe-reads
sleep 30           # let the restarted nodes settle
PYTHONPATH=chaos chaos/.venv/bin/python chaos/experiments/stale_read.py --attempts 10 --out chaos/out/stale-read.jsonl
make check FILE=chaos/out/stale-read.jsonl      # NOT LINEARIZABLE
make heal && make up-safe-a                     # always: safe reads back on group A
```

Each run writes `chaos/out/<name>-<run>.history.jsonl` (the operations) and `chaos/out/<name>-<run>.faults.jsonl` (when each fault started and healed), and finishes by running the checker. If a run is interrupted, `make heal` restores the cluster.

### 4. Watch it

| What | URL |
| --- | --- |
| Console | http://127.0.0.1:8080 (after `make console`) |
| Grafana | http://127.0.0.1:3000 (opens on the quorumkv dashboard) |
| Prometheus | http://127.0.0.1:9090 |

### Stop

```bash
make down    # stops everything, keeps the data
make wipe    # deletes all data (every node at once); run make up for a fresh cluster
```

---

## Architecture

![quorumkv architecture](assets/quorumkv-architecture.svg)

- **Routers** (`r1`, `r2`) are stateless. Each hashes the key (FNV-1a, mod 8) to a shard, looks up the shard's group in a static shard map, and sends the request to that group's leader. They keep a leader cache and retry failed attempts with the same client ID and sequence number.
- **Groups A and B** are independent Raft clusters of 3 nodes. Group A owns shards 0–3 and group B owns shards 4–7. A write commits once 2 of 3 nodes have it in their log, then every node applies it to its own copy of the data.
- **Each node** runs hashicorp/raft with a bolt-backed log, file snapshots, and a key-value state machine that keeps a deduplication table, so retried writes are applied once.
- **The chaos harness** runs clients in a container and records every operation. **The fault injector** runs on the host, because it needs the Docker CLI, and logs each fault. **The checker** reads the history afterwards.

*The [diagram's SVG](assets/quorumkv-architecture.svg) includes its Excalidraw scene, so you can open it in [Excalidraw](https://excalidraw.com) to edit it.*

### Ports

| Service | Inside the network | From your machine |
| --- | --- | --- |
| Nodes (gRPC) | `a1:50051` … `b3:50051` | `127.0.0.1:50051–50053` (A), `50061–50063` (B) |
| Raft (node to node) | `<node>:7000` | not published |
| Routers (gRPC) | `r1:50051`, `r2:50051` | `127.0.0.1:50071`, `50072` |
| Metrics | `<service>:9100` | via Prometheus |
| Prometheus / Grafana | | `127.0.0.1:9090` / `127.0.0.1:3000` |
| Console (host process) | | `127.0.0.1:8080` |

---

## Consistency model

**Writes** (`Put`, `Delete`, `CompareAndSet`) go through the group's leader and commit once a majority has them. Each write carries a client ID and sequence number. A retry reuses them, so the state machine recognizes it and returns the original result instead of applying it again.

**Reads** (`Get`) are linearizable. Before answering, the leader confirms with a majority that it is still leader (`VerifyLeader`). A newly elected leader also refuses reads until it has applied every entry committed before it took over (a barrier once per term).

**Errors say whether the write happened.** Every failure falls into one of two groups:
- **Definitely not applied** (`NOT_LEADER`, `WRONG_GROUP`, invalid input): safe to treat as failed.
- **Outcome unknown** (`Unavailable`, timeouts, `Aborted`): the write may or may not have landed. The router retries it with the same client ID and sequence number, and if it still can't tell, the history records it as unknown.

---

## Results

All numbers come from one laptop running every container, so treat them as comparisons between setups rather than absolute capacity.

### Sharding

20 client threads through the routers, 15 s per run:

| Setup | Successful requests/s | p50 | p95 | p99 | Lost / phantom writes |
| --- | --- | --- | --- | --- | --- |
| 1 group (keys in A only) | 1,072 | 17.0 ms | 30.2 ms | 50.5 ms | 0 / 0 |
| 2 groups | **1,706** | 9.4 ms | 25.4 ms | 37.9 ms | 0 / 0 |

Two groups gave about 1.6× the throughput, because each leader handles only its own shards' writes.

Killing a group's leader under this load left a longest gap in successful writes of 1.6–2.3 s, returned 0 errors, and left the other group unaffected (its max latency stayed at 48–225 ms).

### Chaos experiments

Each fault hits group A, or router `r1`, while clients run on both groups; group B is the control. Every run lasts 40 s, with 10 clients (one request in flight each, a 3 s deadline per request) on 10 keys, 5 per group, doing 40% get, 40% put and 20% compare-and-set. The fault starts about 10 s in.

"Unknown" means the client couldn't tell whether a write was applied, for example because the request timed out. "Failed" means it definitely wasn't applied, or a read got no answer.

| Experiment | Unknown writes | Failed requests | Longest gap in A | Leader change | Verdict |
| --- | --- | --- | --- | --- | --- |
| Kill leader | 5 | 4 | 2.38 s | yes | Linearizable |
| Kill follower | 0 | 0 | 0.27 s | no | Linearizable |
| Kill 2 of 3 | 19 (none landed) | 21 | 12.17 s | yes | Linearizable |
| Pause leader | 0 | 0 | 1.81 s | yes | Linearizable |
| Disconnect leader | 0 | 0 | 1.92 s | yes | Linearizable |
| Network delay | 0 | 0 | 0.26 s | no | Linearizable |
| Packet loss | 3 | 3 | 0.61 s | no | Linearizable |
| Kill a router | 4, in both groups (2 later found applied) | 2, one per group | 0.19 s | no | Linearizable |

The delay raised A's put p50 to 464 ms; the packet loss raised A's p99 to about 225 ms.

All 8 runs keep every safety check on. For what happens when one is turned off, see [A real bug, reproduced and caught](#a-real-bug-reproduced-and-caught).

No experiment produced a lost write, a phantom write or a stale read, and every run recovered without help. Group B had no errors in any experiment that faulted group A. Apart from killing 2 of 3 nodes, where A has no majority and can't commit, the errors came from the router's attempt budget or its list of failed nodes, never from the store.

A few findings:
- **A frozen leader caused fewer client errors than a dead one.** A killed node refuses connections instantly, so the router kept retrying it and used up its attempts before the election finished. A paused or disconnected node holds the connection silently. After one timed-out attempt the router skips it, so its remaining attempts go to live nodes.
- **"Unknown" really means unknown.** When router `r1` was killed, 2 of its 4 unknown writes had in fact been applied, because `r1` had forwarded them just before it died. Recording them as failed would have been wrong.
- **Packet loss causes correlated failures.** A single lost packet stalled every request sharing that HTTP/2 connection at once (head-of-line blocking), so several requests failed at the same moment.

The full predictions and results for every experiment are in [docs/chaos-journal.md](docs/chaos-journal.md).

### A real bug, reproduced and caught

`make up-unsafe` recreates only group A's nodes with `--unsafe-reads`, which skips the `VerifyLeader` check on reads, and `make up-safe-a` puts the safe nodes back. Then:

1. Write `k = v1`, then pause A's leader.
2. The other two nodes elect a new leader, and `k = v2` is written and acknowledged.
3. Send reads straight to the paused node, then unpause it.

On waking, it still believes it is leader, and **6 of 8 reads returned the old value `v1`** before it stepped down. The checker reports the history as **NOT LINEARIZABLE**. With the check enabled, **40 of 40** reads to the deposed node were refused.

This history is kept in [`checker/testdata/stale-read.jsonl`](checker/testdata/stale-read.jsonl), and the checker's tests require it to fail.

The console's `stale_read` demo reproduces it: in run 5258cc6e, 7 of 8 reads returned the stale value and the checker reported NOT LINEARIZABLE. It always restores safe reads afterwards. The race is narrow: on freshly restarted nodes the old leader usually steps down before any read runs, so the demo waits 30 s after the restart and makes up to 10 attempts.

### Correctness checks

| History | Operations | Result |
| --- | --- | --- |
| Phase 7 stale-read run | 18 | Not linearizable (6 stale reads) |
| Kill 2 of 3 | 25,309 on 10 keys | Linearizable, in 57 ms |
| All 11 Phase 6 chaos histories | | Linearizable, in 34–602 ms each |
| Kill 2 of 3 with a planted stale read | 25,310 | Not linearizable (caught) |
| Kill 2 of 3 with a planted phantom read | 25,310 | Not linearizable (caught) |

The planted bugs show that a pass means something: a checker that accepted everything would also pass the clean histories.

---

## Key design decisions

The full list, with what was rejected and why, is in [docs/DECISIONS.md](docs/DECISIONS.md).

- **Raft through a library (hashicorp/raft, D1).** Writing a correct Raft is a project of its own. Using a library left the time for sharding, failure handling and testing.
- **Linearizable reads: `VerifyLeader` plus a barrier per term (D2).** `VerifyLeader` stops a deposed leader from serving reads, but a *new* leader can still be behind, so each term's leader runs a barrier before its first read. Cost: a round trip to a majority on every read.
- **Retries are deduplicated in the state machine (D4).** Each write carries a client ID and sequence number, and the dedupe table is replicated and included in snapshots, so a retry stays safe across leader changes and restarts.
- **"Unknown" is not "failed" (D11, D18).** Every error is sorted into "definitely not applied" or "outcome unknown," so clients, the history and the checker never treat a write that may have landed as one that didn't.
- **Router retry rules (D16).** A leader cache, follow a hint at most once in a row, ignore hints to nodes that just failed, skip nodes that used a full timeout, back off with jitter, and allow up to 10 attempts within the client's deadline.
- **History format for the checker (D18).** Unknown writes are recorded with no end time, so the checker may place them anywhere after they started, or nowhere. Write values are unique, so every read names the write it saw.
- **Checker model (D22).** A per-key model (keys are checked independently, which linearizability allows). `CompareAndSet` results are checked using the reply status, so "not found" is legal only on a missing key.
- **Metric labels (D23).** Labels are limited to small fixed sets (method, status, group, node). Keys, IDs and error text are never used, because each new label value creates a new time series.

---

## Observability

Each node and router serves Prometheus metrics on port 9100, which Prometheus scrapes, and Grafana opens on a ready-made dashboard. The fault injector marks every fault on it as a region, from start to heal.

![Killing group A's leader under load](assets/dashboard-kill-leader.png)

*Killing group A's leader under load: A shows a brief burst of retries and Unavailable while a2 takes over. Group B's throughput dips only because one harness drives both groups; B had no errors or retries. "Ready" is only ever "yes" on a group's leader.*

Main metrics:

| Metric | What it shows |
| --- | --- |
| `qkv_requests_total{method,status}` | Requests per node, by result |
| `qkv_request_duration_seconds{method}` | Node latency |
| `qkv_raft_state`, `qkv_raft_term` | Who is leader, and when elections happen |
| `qkv_raft_leader_changes_total` | Leadership changes (counted with a Raft observer) |
| `qkv_raft_commit_index`, `qkv_raft_applied_index` | Whether a node is keeping up |
| `qkv_read_ready` | Whether this term's read barrier has finished |
| `qkv_router_requests_total{method,group,outcome}` | The client's view: ok, failed or unknown |
| `qkv_router_request_duration_seconds{method,group}` | Latency as the client sees it, retries included |
| `qkv_router_attempts{method,group}` | Attempts each request needed |
| `qkv_router_retries_total{group,reason}` | Why the router retried |

---

## Development

```bash
make test                       # Go unit tests (including the checker against its test histories), then the console's Python tests
make proto                      # regenerate the Go and Python gRPC code
make venv                       # (re)create the Python virtualenv for chaos/
make load ARGS="--threads 20 --duration 30 --group A"   # load test through the routers
make logs                       # follow the cluster's logs
make heal                       # undo any leftover faults
make up-unsafe                  # group A with --unsafe-reads, for the stale-read demo only
make up-safe-a                  # put group A's safe nodes back
make check FILE=chaos/out/<name>-<run>.history.jsonl   # run the checker on one history by hand
make exp NAME=<script>          # run chaos/experiments/<script>.py inside the cluster network
make demo-gif                   # re-record assets/quorumkv-demo.gif (once: make demo-gif-deps)
make wipe                       # delete all data, every node at once
```

### Repository layout

```text
quorumkv/
├── cmd/
│   ├── node/          # store node: gRPC handlers, Admin service, join loop, metrics
│   └── router/        # stateless router: retry loops, leader cache, node picker
├── internal/
│   ├── fsm/           # key-value state machine: Apply, Snapshot, Restore, dedupe
│   ├── store/         # Raft setup, write path, linearizable reads, transport
│   ├── shard/         # FNV-1a key → shard, validated shard map
│   └── metrics/       # shared Prometheus buckets and outcome labels
├── proto/             # kv.proto, command.proto, admin.proto
├── checker/           # Porcupine model and CLI, with test histories in testdata/
├── chaos/             # harness, fault injector, experiments, load test, console
├── deploy/            # compose.yml, shard maps, Prometheus and Grafana config
├── tools/             # demo GIF recorder
├── assets/            # architecture diagram, demo GIF and dashboard screenshot
└── docs/              # design decisions and chaos journal
```

---

## Troubleshooting

**"Port already in use" on `make up`.** quorumkv publishes ports 50051–50053, 50061–50063, 50071–50072, 9090 and 3000 on 127.0.0.1. Stop whatever is using them and run `make up` again.

**"Address already in use" on `make console`.** Another console (or something else) has port 8080. Stop it, or run `make console CONSOLE_PORT=8081`. Run only one console at a time: one-run-at-a-time only holds within one console.

**A node stays paused or cut off after an interrupted experiment.** Run `make heal`.

**Grafana shows a fault as a thin line.** Set the time range to the run itself, or use **Last 2 minutes** right after a run.

**Never delete one node's data on its own.** Wipe all nodes together with `make wipe`. A single wiped node could start a second cluster under the same name, or forget a vote it already cast.

---

## Further reading

- [Raft paper: *In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf)
- [Porcupine](https://github.com/anishathalye/porcupine), the linearizability checker
- [Jepsen: consistency models](https://jepsen.io/consistency)
- Herlihy & Wing, *Linearizability: A Correctness Condition for Concurrent Objects* (1990)

## License

[MIT](LICENSE) © 2026 Sankalp Kombey
