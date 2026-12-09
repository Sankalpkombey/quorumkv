# Build plan

The build runs in 9 phases, plus an optional one. Each phase has a goal, a
checklist and an **exit check**. Don't start a phase until the previous
phase's exit check is true. Take as long as each phase needs.

Tags follow the tiers in CLAUDE.md: **(T1)** core, I type with step-by-step coaching;
**(T2)** design, I decide and Claude types after asking me; untagged items are
Tier 3 plumbing that Claude can write (explained line by line the first time).

**Shortest path:** if the project needs trimming, Phases 4 and 5 (second
group and router) can be skipped. Run Phases 6–8 against one group. The
chaos and checker work is the most valuable part; never cut that.

---

## Phase 1: Single-node store

**Goal:** one process that stores keys, shaped as a state machine so Raft can drive it later.

### 1a. API and server
- [ ] `go mod init`, repo layout, Makefile with `proto` and `test`
- [ ] (T2) `proto/kv.proto`: `Put`, `Get`, `Delete`, `CompareAndSet(key, expected, new)`.
      Writes carry `client_id` (string) and `seq` (uint64).
      Responses carry `status` and, for `NOT_LEADER`, `leader_hint`.
- [ ] gRPC server backed by `map[string]string` + mutex (temporary)
- [ ] Python client in `chaos/client.py`; call each method by hand

### 1b. State machine (T1)
- [ ] `Command` protobuf: type, key, value, expected, client_id, seq
- [ ] `internal/fsm`: `Apply(*raft.Log) interface{}`, `Snapshot() (raft.FSMSnapshot, error)`,
      `Restore(io.ReadCloser) error`; snapshot type with `Persist` and `Release`
- [ ] Dedupe table: `client_id -> (last seq, last result)`, included in snapshots
- [ ] Unit tests: same commands into two FSMs give equal state; snapshot ->
      restore gives equal state; duplicate seq is not re-applied; CAS succeeds and fails correctly

**Exit check:** all four calls work from Python, FSM tests pass, and `Apply`
uses no clock, randomness or I/O.

---

## Phase 2: One Raft group

**Goal:** three nodes that agree on every write.

### 2a. Wire up Raft
- [ ] `internal/store`: build a node from config (node ID, raft-boltdb for log
      and stable store, file snapshot store, TCP transport, data dir)
- [ ] First node bootstraps with `BootstrapCluster`
- [ ] `Join(node_id, raft_addr)` gRPC call; leader runs `AddVoter`
- [ ] Run 3 nodes as local processes with different ports and data dirs

### 2b. Read/write path (T1)
- [ ] Writes: not leader -> `NOT_LEADER` + hint; leader -> encode, `raft.Apply(cmd, timeout)`,
      return the FSM result
- [ ] Reads: `VerifyLeader()` then read the local map

### 2c. Docker
- [ ] Dockerfile; (T2) `deploy/compose.yml` networking, with `a1`, `a2`, `a3`, a named volume each;
      a2/a3 retry `Join` until a1 answers
- [ ] `make up` / `make down`

**Exit check:** in Docker, logs show one leader and two followers; Python
writes and reads its writes back; restarting all three keeps the membership.

---

## Phase 3: First failures by hand

**Goal:** see Raft handle failures before automating anything.

- [ ] `docker kill` the leader; time until writes work again
- [ ] Restart it; it rejoins as follower and catches up
- [ ] Kill 2 of 3; writes time out instead of succeeding
- [ ] Low snapshot threshold, write 10,000 keys, restart a node, confirm it
      restores from a snapshot
- [ ] First entries in `docs/chaos-journal.md`

**Exit check:** a write/read loop survives killing any one node with no lost
keys, and failover time is recorded in PROGRESS.md.

---

## Phase 4: Sharding

**Goal:** two Raft groups that split the keys.

- [ ] `internal/shard`: FNV-1a 32-bit hash, `% 8`
- [ ] `deploy/shards.json`: shards 0–3 -> A, 4–7 -> B, plus node addresses
- [ ] Group B (`b1`–`b3`) in Compose; same binary, different group flag
- [ ] Nodes reject keys outside their group with `WRONG_GROUP`

**Exit check:** both groups elect leaders, and each rejects the other's keys.

---

## Phase 5: Router and load

**Goal:** one entry point that hides shards and leaders from clients.

### 5a. Router (T1 for retry logic)
- [ ] `cmd/router`: same gRPC API; hash key -> group -> cached leader
- [ ] `NOT_LEADER` -> update cache from hint, retry; timeout -> next node
- [ ] Exponential backoff + jitter, max ~5 attempts, inside the caller's deadline
- [ ] Pass `client_id` + `seq` through unchanged

### 5b. Load and isolation
- [ ] Two routers; Python client picks either
- [ ] Load test with 20–50 concurrent clients; record writes/s and p99 for 1 vs 2 groups
- [ ] Kill group A's leader under load; group B unaffected

**Exit check:** a client using only the routers works across both groups;
killing a leader causes retries, not errors; numbers are in PROGRESS.md.

---

## Phase 6: Chaos harness and experiments

**Goal:** break the cluster in every way you can, while recording what clients saw.

### 6a. Harness
- [ ] `chaos/harness.py`: 10–20 clients, random Put/Get/CAS on ~10 keys
- [ ] (T2) JSON-lines history: client, op, key, input, output, start_ns, end_ns,
      outcome (`ok` | `failed` | `unknown`)
- [ ] Fault scheduler: every 10 s inject a fault, hold 10 s, heal, log timestamps
- [ ] `make chaos EXP=<name>`

### 6b. Experiments (T1)
Write the expected result before each run, the actual result after.
- [ ] Kill leader
- [ ] Kill follower
- [ ] Kill 2 of 3
- [ ] `docker pause` leader 5 s, then unpause
- [ ] `docker network disconnect` the leader
- [ ] `tc netem delay 200ms 50ms` (needs `cap_add: NET_ADMIN`)
- [ ] `tc netem loss 10%`
- [ ] Kill a router mid-request (skip if Phase 5 was skipped)

**Exit check:** a fault-free run gives a clean history, and every
experiment has a history file and a chaos-journal entry.

---

## Phase 7: Break the guarantee on purpose

**Goal:** produce a real stale read, so the checker has something to catch.

- [ ] Remove `VerifyLeader()` from reads behind a flag: `--unsafe-reads`
- [ ] Pause leader -> new leader accepts a write -> unpause old leader -> read from it
- [ ] Save the history with the stale read: `chaos/out/stale-read.jsonl`
- [ ] Turn the flag off and rerun; the stale read is gone
- [ ] Chaos-journal entry with the timeline

**Exit check:** a saved history containing a real stale read.

---

## Phase 8: Checker and dashboards

**Goal:** prove correctness and see failures as they happen.

### 8a. Checker (T1 for the model)
- [ ] `checker/`: Porcupine KV model, partitioned by key; CLI reads JSON-lines;
      writes an HTML visualization on failure
- [ ] All normal histories pass; `stale-read.jsonl` **fails**

### 8b. Observability
- [ ] (T2) Prometheus metrics: requests by method/status, latency histograms,
      leader per group, leader changes, commit and applied index
- [ ] Prometheus + Grafana in Compose; one dashboard
- [ ] Fault scheduler posts Grafana annotations at each fault and heal
- [ ] Screenshot "kill the leader" with annotations

**Exit check:** one command runs an experiment, checks it, and leaves a
screenshot-ready dashboard.

---

## Phase 9: Ship it

**Goal:** make the work understandable in two minutes.

### 9a. README
- [ ] What it is + the guarantee in one sentence
- [ ] Architecture diagram
- [ ] Run it: `make up`, `make chaos`, `make check`
- [ ] Results: Phase 5 numbers, chaos table with actual outcomes, Grafana screenshot
- [ ] Design decisions with trade-offs (from `docs/DECISIONS.md`)
- [ ] Credits: built on hashicorp/raft; sharding, routing, failure handling, testing are mine

### 9b. Write-up and demo
- [ ] Blog post: the Phase 7 stale-read story
- [ ] 2-minute screen recording: kill leader, dashboard dips and recovers, checker passes
- [ ] Practice a 60-second and a 5-minute explanation

**Exit check:** someone who has never seen the repo can run it and understand
the guarantee from the README alone.

---

## Phase 10 (optional): Move a shard

**Goal:** move shard 3 from group A to group B while under load, without
losing or duplicating writes.

- [ ] Design it on paper first: how writes to shard 3 are paused or redirected,
      how data is copied, how the shard map changes atomically
- [ ] Move the shard map into its own small Raft group (a controller)
- [ ] Implement, then run the Phase 6 harness during a move

**Exit check:** the checker passes on a history that spans a shard move.
