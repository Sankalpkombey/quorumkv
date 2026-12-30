# Design decisions

Each entry: what we chose, what we rejected, and the trade-off. Don't
reopen these without a reason written here.

## D1. Raft via hashicorp/raft, not a hand-written Raft

- **Chose:** hashicorp/raft with raft-boltdb.
- **Rejected:** writing Raft from scratch; leaderless Dynamo-style replication.
- **Trade-off:** writing a correct Raft is a project of its own; using a library
  leaves the time for sharding, testing and observing it. The cost is that consensus isn't my code, so sharding,
  routing, failure handling and the checker must be clearly mine.

## D2. Linearizable reads with VerifyLeader

- **Chose:** leader calls `VerifyLeader()` before every read.
- **Rejected:** reading the local map directly (fast, but stale after a
  leader change); sending reads through the Raft log (correct, but slower).
- **Trade-off:** one round trip to a majority per read. Measure the latency cost.

- **Addition (2026-12-19): reads also wait for a per-term barrier.** `VerifyLeader` alone allows a
  stale read right after a failover: a new leader may hold committed entries it has not applied yet.
  So `store` runs one goroutine, **the only reader of `LeaderCh()`**, for the node's whole life. On
  every signal it sets `readyTerm` (`atomic.Uint64`, 0 = not ready) to 0. On `true` it runs
  `Barrier(timeout)`, and stores `CurrentTerm()` only if the barrier succeeded and `State()` is still
  `Leader` (signals can be dropped, so the event is re-checked, not trusted). `Read` does
  `VerifyLeader` → `readyTerm == CurrentTerm()` → `fsm.Get`, in that order: checking the term
  *after* `VerifyLeader` rejects a lose-and-regain between the two checks. Not ready → gRPC
  `Unavailable` (this node is the leader, so a hint would point at itself). `VerifyLeader` failing
  (`ErrNotLeader` or `ErrLeadershipLost`) → `NOT_LEADER` + hint: a read changes nothing, so there is
  no unknown outcome. `Close` closes the goroutine's done channel before shutting Raft down.
  - **Rejected:** `Barrier` on every read (a log write per read); a plain `atomic.Bool` (cannot tell
    which term the barrier ran in); ignoring it (a stale read the checker finds much later).
  - **Trade-off:** reads fail with `Unavailable` for one barrier round trip after each election.
    Same approach as Consul (`readyForConsistentReads`).

## D3. Static shard map, 8 shards, 2 groups

- **Chose:** `fnv1a32(key) % 8`, shards 0–3 -> A, 4–7 -> B, from a file.
- **Rejected:** a config service in its own Raft group; consistent hashing ring.
- **Trade-off:** no live rebalancing. Moving shards is a stretch goal.

## D4. Client dedupe with client_id + seq in the FSM

- **Chose:** dedupe table inside the replicated state.
- **Trade-off:** table grows with clients; fine at this scale. Keeps retries safe
  across leader changes because every replica has the same table.

## D5. Client API shape (`proto/kv.proto`)

- **Status in the response, not gRPC errors.** Every response has a `Status`
  enum (`OK`, `NOT_FOUND`, `NOT_LEADER`, `WRONG_GROUP`, `CAS_FAILED`) and a
  `leader_hint`. gRPC errors mean only "the call itself failed".
  - Rejected: gRPC status codes with error details.
  - Trade-off: less idiomatic gRPC, but the router and Python can check one field, and
    "server said no" (a known outcome) never gets mixed up with a timeout (unknown).
  - `STATUS_UNSPECIFIED = 0` so a missing status is never read as `OK`.
- **Shared `WriteHeader { client_id, seq }`** in Put, Delete and CompareAndSet.
  - Rejected: separate top-level fields in each request.
  - Trade-off: one more nesting level; in return, dedupe and the router treat all writes the same way.
- **Values are `string`.**
  - Rejected: `bytes`.
  - Trade-off: values must be valid UTF-8; in return, logs, Python and history files stay readable.
- **CompareAndSet has `bool expect_absent`** ("create only if the key doesn't exist").
  - Rejected: CAS on a missing key always fails; empty `expected` meaning absent
    (can't tell "missing" from "empty string").
  - Trade-off: one more case in the FSM and the Porcupine model.
- **Delete on a missing key returns `NOT_FOUND`.** A retried Delete still gets its
  original result from the dedupe table, so this is safe.

## D6. FSM snapshots are JSON

- **Chose:** `encoding/json` for what `Persist` writes and `Restore` reads.
- **Rejected:** a protobuf `Snapshot` message (compact, but unreadable); `gob`
  (Go-only, and easy to break when a struct changes).
- **Trade-off:** larger and slower than protobuf, which doesn't matter at this size. In return a snapshot
  can be read with `cat` while debugging a chaos run, and `encoding/json` writes
  map keys in sorted order. Only exported fields are encoded.

## D7. FSM errors: `Result.Err`, never panic

- **Chose:** `Apply` returns `Result{Status, Value, Err}`. A log entry that can't be decoded, has an
  unknown type, or has a stale seq (`seq <` the client's last) gets `Err` and changes nothing.
  Errors are never stored in the dedupe table.
- **Rejected:** `panic` on a bad entry; returning the cached result for a stale seq.
- **Trade-off:** callers must check `Err` as well as `Status`. A panic would crash every node at the
  same entry, and each restart would replay it and crash again. A stale seq's own result is no
  longer stored, so its outcome is reported as unknown rather than given someone else's answer.

## D8. `Command` is an internal format in `proto/command.proto`

- **Chose:** a separate file in the same Go package (`kvpb`). `client_id` and `seq` are plain fields,
  and `value` carries both Put's value and CAS's new value. Only Go code is generated for it.
- **Rejected:** putting `Command` in `kv.proto`; reusing `WriteHeader` (that would import the client API).
- **Trade-off:** the leader copies fields from the request into a `Command`. In return, the Raft log
  format can change without touching clients. Field numbers are part of the on-disk log and are never changed or reused.

## D9. `Join` is a separate, idempotent Admin call that answers `NOT_LEADER`

- **Chose:** `service Admin { rpc Join }` in `proto/admin.proto`, reusing the `Status` enum. Only the
  leader runs `AddVoter`; a follower answers `NOT_LEADER` + `leader_hint` and the joining node
  retries there (capped exponential backoff with full jitter). **Idempotent:** if the node is already a
  voter with the same Raft address, the leader answers `OK` without calling `AddVoter`.
- **Rejected:** a fifth method on `KV` (every client stub would get a call clients must never use);
  followers forwarding `Join` to the leader (needs a peer gRPC client on every node).
- **Trade-off:** the joining node carries the retry loop. Idempotency is what makes that loop safe: a
  `Join` that timed out with an unknown outcome can simply be sent again. A node whose ID is
  already a member at a *different* address still goes through `AddVoter`, which updates the address.

## D10. Leader hints come from a static node ID -> gRPC address map

- **Chose:** a JSON file (`deploy/nodes.local.json` locally, one for Docker in 2c) mapping node ID to
  gRPC address. The hint is found with the leader's **node ID** from `raft.LeaderWithID()`, never by
  its Raft address. Used by `Join` now and by every `NOT_LEADER` reply in 2b.
- **Rejected:** storing gRPC addresses in the FSM through `Join` (a new command type and more snapshot
  state); a port convention such as gRPC port = Raft port - N (breaks as soon as ports change).
- **Trade-off:** adding a node means editing the file, the same as D3's static shard map. An ID missing
  from the map gives an empty hint, which callers must handle by backing off and retrying.

## D11. Write errors: NOT_LEADER only when the write was definitely not applied

- **Chose:** the write path sorts every failure by "could this write have been applied?":

  | Case | Reply |
  |---|---|
  | `raft.ErrNotLeader`, `raft.ErrEnqueueTimeout` (never reached the log) | `NOT_LEADER` + `leader_hint` |
  | `raft.ErrLeadershipLost`, `raft.ErrRaftShutdown` (may still commit) | gRPC `Unavailable` (outcome unknown) |
  | `Result.Err`: decode failure or unknown command type (a bug; handlers validate first) | gRPC `Internal` |
  | `Result.Err`: stale seq (the cached answer is for a newer seq) | gRPC `Aborted`, "stale seq; outcome unknown" |

- **Rejected:** `NOT_LEADER` for the unknown group too. It is also safe, because a retry with the same
  `client_id`/`seq` hits the dedupe table, but `NOT_LEADER` would then mean two different things.
- **Trade-off:** the router needs two retry paths (`NOT_LEADER` → follow the hint; `Unavailable` → back
  off, rediscover the leader, retry). In exchange, a status from our API always means something definite,
  and the chaos harness records `Unavailable` and `Aborted` as **unknown** without guessing. The rule for
  every retry, whichever path: keep the same `client_id` and `seq`, and never record the attempt as failed.

## D12. Empty keys are rejected; empty values are allowed

- **Chose:** every KV handler (Put, Get, Delete, CompareAndSet) answers gRPC `InvalidArgument` when
  `key == ""`. An empty **value** is legal (`put k ""` stores `""`), so reads return `(value, found)`
  and never use `""` to mean "missing".
- **Rejected:** allowing `""` as a key (it is the protobuf zero value, so an unset field and a real key
  would look the same, and the shard hash of `""` would put a hidden key in one fixed shard).
- **Trade-off:** clients must check keys before sending. `InvalidArgument` is a definite "not applied",
  so the chaos harness records it as **failed**, not unknown.

## D13. Docker networking: one network, container names, NET_ADMIN on store nodes

- **Chose:**
  - **One user-defined bridge network** (`quorum`) for every container (nodes, and later routers,
    harness, Prometheus). Phase 6 cuts links with `iptables` *inside* containers, so it can cut one
    link, isolate one node, or make a one-way partition, and can delay one link with `tc`.
  - **Container names as addresses**, same ports everywhere: Raft binds `0.0.0.0:7000` and advertises
    `<name>:7000`; gRPC is `<name>:50051`. The Raft address is stored in the cluster configuration on
    disk, so it must survive restarts; names do, IPs may not. hashicorp/raft's `NewTCPTransport` only
    accepts a literal IP as the advertise address, so `internal/store/transport.go` gives Raft's
    `NetworkTransport` a stream layer whose address is the name, resolved at dial time.
  - **Clients:** the real client runs in a container on the network (`make client ARGS=...`), so
    hints like `a1:50051` resolve. Ports 50051–50053 are also published on `127.0.0.1` for poking a
    node by hand; following hints from the host is not supported.
  - **`NET_ADMIN` now, on store nodes only** (not routers, client or Prometheus); the node image ships
    `iptables` and `iproute2`. Each node keeps its own named volume.
  - **Phase 6 rules, decided now:** the fault injector runs on the host with the Docker CLI
    (`docker exec`); the Docker socket is never mounted into a container. Fault scripts resolve
    container names to IPs at fault time, and heal by flushing a dedicated iptables chain, never by
    deleting guessed rules.
- **Rejected:** one network per group plus `docker network disconnect` (whole-network faults only, no
  single-link or one-way partitions); fixed IPs with `ipv4_address` (manual subnet, harder logs);
  host-only clients with a second hint map (two maps to keep in sync); adding `NET_ADMIN` in Phase 6.
- **Trade-off:** a few MB of network tools in the node image, and a custom stream layer to maintain.
  Verified 2026-12-20: after `make down`, starting the nodes in a different order swapped a1's and
  a3's IPs, and the group still formed with all data.

**D13 addition (2026-12-30): routers resolve node names on every connection attempt.** The routers
dialed nodes with `grpc.NewClient("a1:50051")`, whose default `dns` resolver caches the IP and
reconnects to the same IP after a drop. The stale-read demo recreates a1-a3 together, and Docker
handed a1's old IP to the new a3. Both routers' "a1" channels reconnected to a3, and the connection
stayed up. So whenever a1 was A's leader, every A request got `NOT_LEADER` with hint a1, and the
router followed the hint down the same wrong connection until it gave up. Seen as 0 ok in
`kill_follower` and hundreds of failures in `kill_leader` and `pause_leader`; every history was
still linearizable, so availability was lost, never safety. Fix: dial `passthrough:///a1:50051`,
which hands the name to the TCP dialer, so DNS is asked on every connect. Rejected: gRPC's
re-resolution (rate-limited to once per 30 s, and never triggered while the wrong connection stays
healthy); periodic reconnects with `MaxConnectionAge` (shortens the window, doesn't close it).
Raft's own transport already resolved at each dial, so D13's premise held for Raft but not for the
routers' gRPC channels.

## D14. Low snapshot settings in Compose

- **Chose:** the node keeps hashicorp/raft's defaults as flag defaults (8192 entries, 120 s, 10,240
  trailing logs), but `deploy/compose.yml` runs every node with `--snapshot-threshold 1000
  --snapshot-interval 10s --trailing-logs 500`. Decided by Claude (Tier 3) on 2026-12-22.
- **Rejected:** library defaults in Compose (a snapshot only every ~8k writes, and a follower can be
  10k entries behind before it needs one, so chaos runs would rarely touch `Persist`/`Restore` or
  InstallSnapshot); low values as the flag defaults (surprising for anyone running the binary by hand).
- **Trade-off:** more frequent snapshots and more InstallSnapshot transfers cost some throughput and
  disk writes, in exchange for exercising the snapshot path in every chaos run. Any measured number
  must say which settings it used.

## D15. Sharding: one shard map file, WRONG_GROUP checked in the store, group B beside A

- **Chose:**
  - **One file, `deploy/shards.json`** (`shards.docker.json` / `shards.local.json`): `shards`
    (shard 0..7 → group) plus `groups` (group → node ID → gRPC address). It replaces the D10 node
    maps; a node takes its own group's addresses for leader hints. A node whose ID isn't listed under
    its `--group` refuses to start.
  - **`shard = fnv1a32(key) % 8`**, pinned by a test against published FNV-1a vectors.
  - **The check lives in `store.Write` and `store.Read`, first, before the leader check** (user's
    reasoning): a wrong-group key is wrong on every node of the group, so any node can answer
    `WRONG_GROUP` without a hop to the leader, and reads reject before VerifyLeader's round trip.
    Not in `Apply` (the map isn't replicated state, and reads never reach `Apply`); not in each
    handler (ownership is the store's question). The handler maps `ErrWrongGroup` → `WRONG_GROUP`.
  - **`WRONG_GROUP` carries only the status.** The router has its own copy of the map. The node
    logs the key's shard and owning group on every `WRONG_GROUP`, so a map mismatch is debuggable.
  - **Group B on the same `quorum` network** (D13): `b1`–`b3`, Raft on 7000, gRPC on 50051, host
    ports 50061–50063; `b1` bootstraps, `b2`/`b3` join `b1`.
  - **Wipes are all-or-nothing:** `make wipe` (`down -v`) deletes every node's data together.
- **Rejected:** two files (shard map + per-group node maps; can drift apart); an `owner_group` field
  in every response (API change for debugging only); a network per group (D13 already rejected it).
- **Trade-off:** every node loads every group's addresses, and a static map means a shard can never
  move. Phase 10 would need a replicated, versioned map checked inside `Apply`, because "check, then
  apply" races with a move.

**D15 addition (2026-12-24): sequence numbers across groups.** Each group keeps its own dedupe table,
so a client uses **one seq counter per `client_id`, shared across groups**. Dedupe only needs seqs to
increase and never repeat; gaps (seqs that went to the other group, or were rejected with
`WRONG_GROUP`) are harmless. Per-group counters under one `client_id` would leak one group's numbers
into the other's table on any cross-group retry: false "stale" rejections, and a cached result
returned for a different request (reported done, never applied). The router never numbers requests:
it passes `client_id` + `seq` through unchanged, and a retry after `WRONG_GROUP` keeps the same seq
(the wrong group rejected it before its log).

## D16. Router: retries, outcomes and deadlines

- **Chose:**
  - **Picking a node:** the router uses the same `shard.Of` and shard map as the nodes (D15), and
    a leader cache per group (shared by all requests, so locked). No cached leader → any node in
    the group. `OK`, `NOT_FOUND` and `CAS_FAILED` are final answers: return them and cache that node
    as leader. `NOT_LEADER` + hint → update the cache and retry there once immediately; no hint →
    clear the cache, back off with jitter, try another node. A timeout on the cached leader clears
    its cache entry. Every retry reuses the client's `client_id` + `seq` (D15 addition).
  - **No retry, passed through:** `WRONG_GROUP` (router and node maps disagree; logged at error
    level), `InvalidArgument`, `Aborted` (stale seq; unknown).
  - **What counts as "definitely not applied":** only a reply from a node's handler: the
    `NOT_LEADER` or `WRONG_GROUP` status, or `InvalidArgument`. **Any transport error, Unavailable
    or timeout counts as "might have applied"**, because gRPC reports a connection that broke after
    the request was sent with the same code as one that never connected.
  - **Unknown is sticky:** once any attempt might have applied, the request's result stays unknown,
    even if later attempts get `NOT_LEADER`.
  - **When retries run out (10 attempts, or the client's deadline, whichever comes first):** if any attempt might have applied → gRPC
    `Unavailable` (or `DeadlineExceeded` if the client's deadline ran out). If every attempt was
    definitely not applied → status `NOT_LEADER` with an empty hint (D11's meaning: not applied).
  - **Deadlines:** each attempt gets min(1 s, time left on the client's deadline), so the router
    never answers after the client has given up. No client deadline → 5 s in total. Backoff waits
    stop early when the client's deadline expires.
  - **Reads** use their own loop with the same node choice; they change nothing, so they have no
    unknown outcome, and a read that gives up returns `Unavailable` (or `DeadlineExceeded`).
  - **Compose:** two routers, `r1` and `r2`, on the `quorum` network (D13). No `NET_ADMIN`, no
    volume; the shard map mounted read-only; gRPC on 50051, host debug ports 50071/50072.
- **Rejected:** always returning `Unavailable` when retries run out (every exhausted request would
  be unknown, weakening the Phase 6 history); treating a gRPC `Unavailable` as "never connected"
  (can't be told apart from a broken connection after sending); mapping `WRONG_GROUP` to `Internal`
  (says nothing about whether the write applied); splitting the client's deadline evenly across
  attempts (200 ms attempts under a 1 s deadline are too short during a failover).
- **Trade-off:** the router tracks one more variable per request, and a node that is merely slow
  makes the outcome unknown. In exchange, every status the client sees means exactly one thing.

**D16 addition (2026-12-26): skip timed-out nodes; 10 attempts.**
- **Chose:**
  - **Failed set per request:** a node whose attempt used up the whole per-attempt timeout
    (`DeadlineExceeded` while the client's context is still alive) is skipped for the rest of that
    request, and a `NOT_LEADER` hint naming it is ignored. If every node has failed, round-robin
    falls back to skipping only the node just tried. Fast errors (a not-ready leader's
    `Unavailable`) are not recorded, since that node may be the new leader the next hints name.
  - **`maxAttempts` = 10** (was 5), so the client's deadline, not the attempt count, ends a
    request during a failover.
- **Why:** during an election an attempt on the dead leader costs the full 1 s, and followers'
  hints keep naming it for about a second. Measured 2026-12-26 (kill A's leader, 5 s deadline):
  before the failed set, a read used up 5 attempts in 3.7 s; with the failed set but 5 attempts,
  6 of 10 requests still gave up after 1.5-2.4 s, before the ~1.4 s election plus barrier finished.
- **Rejected:** not counting a hintless `NOT_LEADER` as an attempt (more precise, but "how many
  times can it retry?" no longer has a simple answer); leaving it (about 60% of in-flight
  requests would fail on every leader kill); marking a node failed on any error (would skip the
  new leader while its barrier runs).
- **Trade-off:** a total outage now makes more attempts before giving up (still bounded by the
  deadline), and a node that is only slow is skipped for the rest of that request.

## D17. Client side through the routers: outcomes, load test and its records

- **Chose:**
  - **Routers from the client:** scripts talk only to `r1`/`r2` (`chaos/quorum.py`). Each caller
    starts at one at random and switches to the other after `UNAVAILABLE` or `DEADLINE_EXCEEDED`.
    No hint-following in the client: that is the router's job (D16).
  - **Outcomes of a router reply (writes):** `OK` (and `NOT_FOUND`/`CAS_FAILED`) → **ok**;
    `NOT_LEADER` → **failed** (the router gave up with nothing in flight); `WRONG_GROUP` →
    **failed**, logged loudly (maps disagree); `INVALID_ARGUMENT` → **failed**; `UNAVAILABLE`,
    `DEADLINE_EXCEEDED`, `ABORTED`, `INTERNAL` and any other error → **unknown**. One function,
    `quorum.classify`, used by every script.
  - **write_loop.py** retries the same seq on the other router after a transport error (unknown is
    sticky; a later OK makes it ok), and keeps the read-back verify.
  - **Load test (`make load`, `chaos/load.py`):** N threads (default 20), each with its own
    `client_id` and seq counter and one request in flight; unique keys; no client-side retries
    (each request is recorded exactly once). `--group A` writes only group A keys, for 1 vs 2 groups.
  - **Records:** one JSON line per request in `chaos/out/load-<run>.jsonl`: client, seq, router,
    key, value, group, start, end (wall clock), latency_ms (monotonic), outcome, detail.
  - **Report:** throughput (ok/s), p50/p95/p99 latency of ok requests and outcome counts per group
    and overall, then every key read back through the routers: lost (ok but missing/wrong) and
    phantom (failed but found) writes.
  - **Plumbing:** the client container mounts the shard map read-only and `chaos/out` writable (the
    rest of `chaos/` stays read-only), and runs as the host user so result files are yours.
- **Rejected:** client-side hint-following (duplicates D16 in a second place); retries inside the
  load test (would hide the router's own outcome and record one request as several); a shared seq
  counter across threads (needs a lock, and one in-flight request per client_id keeps dedupe
  simple); latency over all outcomes (failed/unknown requests often end at the deadline and would
  swamp the percentiles).
- **Trade-off:** the load test measures one request per thread at a time (closed loop), so
  throughput depends on latency, not on an offered rate; good for comparing setups, not for
  finding the breaking point.

**D16 addition 2 (2026-12-27): ignore hints naming a node that had any transport error.**
- **Chose:** a second per-request set, `suspect`: any `Unavailable` or `DeadlineExceeded` from a
  node puts it there, and a `NOT_LEADER` hint naming a suspect is ignored. Round-robin is
  unchanged: it still skips only nodes in `failed` (full timeouts).
- **Why:** once a container is gone, dialing it fails instantly (`connection refused`), so it
  never reached `failed`. Followers kept hinting at it and the router bounced hint -> refused ->
  hint, using up 10 attempts in 0.5-1.6 s, before the ~2 s election ended. Measured: 13-14 writes
  in flight at each leader kill ended unknown. After the fix: 0 unknown and 0 router give-ups in
  2 leader kills under load.
- **Rejected:** putting every `Unavailable` into `failed` (round-robin would skip a not-ready new
  leader for the rest of the request); telling "connection refused" from a handler's
  `Unavailable` by the error message (fragile string matching).
- **Trade-off:** a hint naming a not-ready new leader is ignored once it has answered
  `Unavailable`, so reaching it takes one round-robin step plus a backoff instead of an immediate
  retry.

## D18. Chaos history format and outcomes

- **Chose:**
  - **Op record** (one JSON line per operation, `type: "op"`): `id`, `client`, `seq` (writes only),
    `f` (`put` / `get` / `cas`), `key`, `value` (unique per write: the new value for put and CAS),
    `expected` / `expect_absent` (CAS), `start_ns` and `end_ns` (monotonic clock; `end_ns` is
    `null` when the outcome is unknown), `outcome`, `result`, `status`, `wall` (wall clock, for
    lining up with logs only).
  - **Outcomes:** a completed operation is `ok` with its result: a Get's value, or `null` for
    `NOT_FOUND`; a CAS's `"ok"` or `"cas_failed"`. `NOT_LEADER` and `WRONG_GROUP` are `failed`. A
    write (put or CAS) that timed out, or got `Unavailable` or `Aborted`, is `unknown` with
    `end_ns: null`: it stays open, so the checker may apply it at any time after `start_ns`, or
    never. A Get that timed out or failed is `failed`: it changed nothing and returned nothing.
  - **No client-side retries:** one record per operation.
  - **Faults:** a separate `<run>.faults.jsonl`, written by the injector on the host, with `start`
    and `heal` events carrying the fault name, targets, `mono_ns` and `wall`. Both sides use the
    monotonic clock, which a Linux container shares with the host (verified once). Fault times are
    for explaining a history; the checker doesn't need them.
- **Rejected:** giving unknown writes the time the client gave up as `end_ns` (that would claim
  the write took effect before then, which nobody knows); recording a timed-out Get as unknown
  (it constrains nothing, and an open read would only slow the checker down); client retries
  (several attempts would blur what one operation saw); one file for ops and faults (two writers,
  on two sides of the container boundary).
- **Trade-off:** every unknown write is an open operation, which makes the Porcupine search more
  expensive, so fault experiments must keep unknowns few (short faults, ~10 keys). In exchange the
  history claims nothing the client didn't see.

## D19. Fault injector: experiments as code, run next to the harness, always healed

- **Chose:**
  - **Experiments are host-side Python scripts** (`chaos/experiments/<name>.py`, Tier 1) using a
    small library, `chaos/faults.py` (Tier 3): find a group's leader, wait for a new one, and
    start/heal faults (kill, pause, network disconnect, `tc netem`, iptables isolation in a
    dedicated chain, per D13). Each start and heal is logged to `<exp>-<run>.faults.jsonl` (D18).
  - **`make chaos EXP=<name>`** makes one run id, starts the injector on the host in the background
    and the harness in the container. The injector waits for the harness's history file, then
    runs its schedule. `EXP=baseline` runs no injector. `make chaos` exits non-zero if either
    side fails.
  - **The schedule heals every fault a few seconds before the harness ends**, so the tail of the
    run is on a healthy cluster.
  - **Healing is guaranteed and idempotent:** the library heals everything on exit (normal end,
    error, Ctrl-C), logging each automatic heal with a reason. Heal never touches volumes: it
    starts stopped containers, unpauses, reconnects to the network, removes `tc` rules and
    flushes the iptables chain. `make heal` does the same by hand, for when the injector was
    killed outright and its handler never ran.
- **Rejected:** a declarative schedule file (Phase 7 needs "wait for a new leader, then act",
  which wants real code); running the two sides by hand in two terminals (run ids and timing
  drift); healing only what the experiment heals explicitly (a crash would leave the next run on a
  broken cluster).
- **Trade-off:** experiments are code, so each one needs reading, not just a glance at a table,
  and the automatic heal can mask a fault that an experiment forgot to heal itself (the faults
  file shows it as an automatic heal with its reason).

## D20. `--unsafe-reads` for Phase 7 only (2026-12-28)

**Chosen (user's spec, Claude wrote it):**
- `store.Config.UnsafeReads` skips only `VerifyLeader` in `Read`. The group check, the
  ready-term check (the node must believe it leads the current term, with its barrier done) and
  `fsm.Get` stay.
- The node flag `--unsafe-reads` defaults to the env var `QKV_UNSAFE_READS`. Compose passes
  `QKV_UNSAFE_READS_A` to group A only (default 0).
- `make up-unsafe` recreates a1-a3 with it on. `make up` always sets it to 0, so a normal start
  (even right after an experiment) is safe. The node logs a warning at startup when it's on.

**Rejected:**
- Skipping the ready-term check too: any follower would answer reads. That's a different and
  less realistic bug than a deposed leader trusting its own belief.
- A second Compose file repeating every node's command: two copies to keep in sync.

**Trade-off:**
- An env var can be left exported in a shell. `make up` overrides it explicitly, but a raw
  `docker compose up` with `QKV_UNSAFE_READS_A=1` exported would start unsafe nodes; the startup
  warning is the guard.
- The flag ships in the production binary, off by default.


## D21. Checker fixtures: exact histories, gzipped (2026-12-28)

**Chosen (user):**
- `checker/testdata/stale-read.jsonl` (must fail) and `checker/testdata/kill-two.jsonl.gz` (must
  pass) are exact copies of real runs. The passing one is gzipped (8.2 MB → 752 KB, `gzip -9 -n`,
  so recompressing gives the same bytes). The checker reads `.gz` with `compress/gzip`.

**Rejected:**
- Trimming by time window: a kept read may have seen a write that was dropped, and would then look
  like a phantom. That's a false failure caused by the fixture, not the system.
- Committing the 8.2 MB plain file: it stays in git history for good.

**Fallback:** if the checker is too slow on 25k ops, trim by **whole keys** only. Every key is
checked independently (P-compositionality), so dropping a key never changes another key's verdict.

**Trade-off:** the checker needs a gzip branch, and the fixture can't be read with plain `grep`
(`zgrep` works).

## D22. The Porcupine KV model (2026-12-29)

**Decision:** the Phase 8 checker tests each key's history against this model.
- **State per key:** absent, or present(value). **Every key starts absent.**
- **get:** `OK v` is legal only if present(v); `NOT_FOUND` only if absent. No state change.
- **put:** always legal; sets present(v).
- **CAS** (output carries `status`, not just the harness's `result`):
  - `OK` is legal only if the condition holds (present(expected), or absent when
    `expect_absent`); sets present(new).
  - `NOT_FOUND` is legal only if the key is absent and `expect_absent` is false.
  - `CAS_FAILED` is legal only if the key exists with a different value, or
    `expect_absent` is true and the key exists. No state change in either case.
- **Unknown writes** (end_ns null) get return time `math.MaxInt64`, and their output is
  not checked. **Deterministic step, plain `porcupine.Model`:** if the write reached the
  FSM, the state at that point decided its result; if it didn't, Porcupine places it
  last, where nothing observes it.
- **Failed operations are dropped:** a failed write definitely didn't apply, and a failed
  read observed nothing.
- **Partition by key:** each operation touches one key, and linearizability is local
  (Herlihy & Wing), so the history is linearizable iff each key's sub-history is.

**Rules this depends on (experiments must keep them):**
1. **Never reuse keys from an earlier run.** Keys include the run id; that's what makes
   "starts absent" true even though volumes aren't wiped between runs.
2. **Every write has a unique value** (`client-seq`). That's what makes a "failed" write
   that actually landed visible: a later read returns a value no kept write produced.

**Rejected:**
- *Unknown starting state:* would let a phantom read pass as leftover data.
- *CAS checked on `result` only:* the harness records NOT_FOUND as `cas_failed`, so a
  NOT_FOUND on a key that holds a value (a real bug) would pass.
- *Nondeterministic unknown CAS (`NondeterministicModel`):* same verdict, bigger search.

**Trade-off:** the two rules above are invisible constraints on every future
experiment; breaking either gives false alarms or misses phantoms, not an error.

## D23. Prometheus metrics and Grafana annotations (2026-12-29)

**Decision:**
- **Node metrics:**
  - `qkv_requests_total{method,status}` and `qkv_request_duration_seconds{method}` (histogram);
  - `qkv_raft_state`, `qkv_raft_term`, `qkv_raft_commit_index`, `qkv_raft_applied_index`,
    `qkv_read_ready` (gauges), polled from `raft.Stats()` / `State()` every 1–2 s;
  - `qkv_raft_leader_changes_total`: counted inside `watchLeadership` or from state/term
    changes, **never by reading `LeaderCh`** (it must keep exactly one reader, D2).
- **Router metrics:** `qkv_router_requests_total{method,group,outcome}`,
  `qkv_router_request_duration_seconds{method,group}`, `qkv_router_attempts{method,group}`
  (histogram), `qkv_router_retries_total{group,reason}`.
- **Labels allowed:** method, status/outcome, group, reason, node/router id. **Never** keys,
  client ids, seqs, request ids, values, leader addresses or error text.
- **Buckets:** latency 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5 s,
  the same on nodes and routers (so the two can be compared). Attempts: 1, 2, 3, 4, 5, 7, 10.
- **Annotations:** the fault injector posts a Grafana annotation at each fault start and heal,
  so the dashboard shows exactly when each fault was active.

**Why the label rule:** every distinct label value creates a new time series. Keys, ids or
error text are unbounded, so Prometheus would create series without limit (memory, slow
queries). Per-request detail belongs in the history file and logs, not metrics.

**Trade-off:** polled Raft gauges can miss a change that comes and goes within one poll
interval (the leader-change counter doesn't, since it counts events). Metrics can't answer
"which key"; the history file and logs do that.

**D23 details (2026-12-29, chosen when implementing):**
- **Leader changes** come from a Raft observer (`RegisterObserver` with a `LeaderObservation`
  filter): a separate channel from `LeaderCh`, so D2's single reader is kept, and no Tier 1
  store code changed. A change to "no leader" isn't counted. Each node counts what it saw, so
  the dashboard uses `max by (group)`.
- **Router metrics come from gRPC interceptors**, not code in the D16 retry loops: a server
  interceptor records each client request (outcome, latency, attempts); a client interceptor
  on the node connections counts each attempt sent and, for a non-final reply, its reason.
  `qkv_router_retries_total` therefore means "attempts that ended in a retryable failure",
  including the last attempt of a request that gave up. Reasons: `not_leader`,
  `not_leader_hint`, or the gRPC code name. Attempts to an address not in the pool aren't
  counted (no RPC is sent).
- **Outcome/status labels** are the API status name, or the gRPC code name on an error,
  never the error text (`internal/metrics.Outcome`).
- **Node/router ids** are attached by Prometheus per scrape target (`deploy/prometheus.yml`),
  not by the Go code.
- **Compose:** `prom/prometheus:v3.5.0` and `grafana/grafana:12.1.0`, pinned; UIs published on
  127.0.0.1 only (9090, 3000); metrics on :9100 inside the network only. Grafana is
  **anonymous admin, localhost only**, so the host-side injector posts annotations without
  credentials. No Prometheus volume: metrics history is lost on `make down`.
- **Annotations** are best-effort: if Grafana is down, the injector prints one line and stops
  posting; the run continues. `QKV_GRAFANA=""` turns them off.
- **`make chaos` also runs the checker** and fails on a violation or no verdict.
- Prometheus 3 writes bucket labels as floats (`le="1.0"`), so queries match `le=~"1|1.0"`.

**D23 addition (2026-12-30): series created at startup.** Labelled counters only exist after
their first increment, so on a healthy cluster the error and retry panels showed "No data".
Nodes and routers now create every expected series with `Add(0)` at startup:
- routers: requests for 4 methods x each group x 11 outcomes (5 API statuses + InvalidArgument,
  Unavailable, DeadlineExceeded, Aborted, Internal, Canceled), plus retries for 4 reasons per
  group; the duration and attempts histograms for each method and group;
- nodes: requests for 5 methods (KV + Join) x the same 11 outcomes.
That's 88 series per router and 55 per node (measured: 176 and 330 in Prometheus). Values
outside the lists (group "none", rare codes) still appear on first use. The six counter-based
panels end in `or on() vector(0)`, which adds a 0 only when the left side is empty (plain
`or vector(0)` would always add an extra unlabelled series). Latency and the gauges get no
fallback: a fake 0 there would mean "0 ms" or "follower", which is false.

## D24. README content and what docs are public (2026-12-30)

- **Chose:**
  - The guarantee, worded as: "quorumkv is linearizable per key: an acknowledged write is never
    lost, and every read returns the latest acknowledged value. It keeps serving requests while 2
    of 3 nodes in each group are up and connected." Safety (linearizable) is stated without
    conditions; only *availability* depends on a majority being up and connected.
  - Architecture as `assets/quorumkv-architecture.svg`, drawn in Excalidraw, with the editable
    source committed next to it as `assets/quorumkv-architecture.excalidraw.svg` (an SVG with
    the Excalidraw scene embedded, so it opens again in Excalidraw).
  - Six key decisions in the README itself, one or two sentences each with the trade-off: dedupe,
    VerifyLeader plus the barrier, unknown ≠ failed, the router's retry rules, the checker model,
    the label rule. Each links to its D-number.
  - `docs/DECISIONS.md` and `docs/chaos-journal.md` are committed (un-ignored with `docs/*` plus
    two `!` rules) so the README can link to the full reasoning. PLAN.md, PROGRESS.md and the
    snapshot listing stay local.
  - No credits section.
- **Rejected:** a Mermaid diagram (renders only on GitHub, and is harder to lay out); listing all
  24 decisions in the README (too long to read; the full file is linked instead).
- **Trade-off:** the two docs become public as they are, written as working notes; any later edit
  to them is a commit. An SVG diagram must be re-exported by hand after every change.
- **Note:** `.gitignore` must use `docs/*`, not `docs/`: git never looks inside an ignored
  directory, so a `!` rule for a file in it would have no effect.

## D25. Browser console for the experiments (2026-12-30)

- **Chose:**
  - **Python stdlib** (`http.server`, `chaos/console.py` + one static `console.html`), run on the host
    with `make console`, listening on 127.0.0.1:8080 only. It uses the chaos venv's grpc and kvpb, so
    there's no new dependency, and it's the same language as the injector it drives.
  - **Polling with a cursor:** the page asks `/api/cluster` and `/api/job?since=N` once a second and
    gets only the lines after N. The cluster view is polled once a second in the background, so
    several tabs cost no extra RPCs.
  - **Progress = `make chaos` + tailing its files:** the console runs the same `make chaos EXP=<name>
    RUN=<id>` (new optional `RUN`, lowercase hex only), forwards its output, and counts ok / failed /
    unknown per group from the history file as it grows. Fault events come from the faults file. The
    harness now flushes each record. The verdict is the checker's exit code from `make chaos`.
  - **`Admin.Status` RPC** (read-only: node id, group, Raft state, term, commit / applied / last
    index, leader id, read-ready), called on each node's host port with a 0.5 s deadline. A paused
    node shows as "no answer", a stopped one as "unreachable".
  - **Safety:**
    - the page picks from fixed actions only: the 8 experiment names, the stale-read demo, stop, heal
      and KV calls. No text from the page reaches a shell; every command is a fixed argument list.
    - one job at a time. A job counts as running until its cleanup has finished, so nothing can start
      while the cluster is still being restored.
    - every job ends with `make heal`. Stop sends SIGTERM to the job's process group (the injector's
      handler heals) and `docker stop`s the run's harness container (named `qkv-harness-<run>`).
    - the stale-read demo always runs `make heal` and then `make up` (safe reads) in a `finally`.
    - nothing deletes volumes, and no container gets the Docker socket.
    - POSTs need the `X-QKV-Console: 1` header and a JSON body (another website can't send that
      without a CORS preflight, which is never approved), and every request needs a 127.0.0.1 or
      localhost `Host` header (blocks DNS rebinding).
  - Python code for `admin.proto` is generated too. protoc writes `import kv_pb2`, so `make proto`
    rewrites it to `from kvpb import kv_pb2` with sed.
- **Rejected:**
  - Go for the console: typed, and reuses `internal/shard`, but it would still shell out to the
    Python injector and harness;
  - server-sent events: instant, but each tab holds a thread, and a dropped stream needs replay;
  - parsing stdout only: counts would appear only at the end;
  - a separate progress channel: a second reporting path to keep in step with the history;
  - reading node state from Prometheus: lags 2-4 s, and the view dies with Prometheus.
- **Trade-off:** updates lag up to ~1 s, and there's a poll every second even when nothing changes.
  The console is only for a single local user; it has no login, so it must never listen on anything
  but 127.0.0.1.

**D25 addition (2026-12-30): verdicts and the one-screen layout.**
- **Verdict from this run only.** The console reads the line `chaos <exp>-<run>: checker exit N`
  for its own run id; 0 is LINEARIZABLE, 1 NOT LINEARIZABLE, anything else (or no line) NO VERDICT.
  `make chaos` used to print a legend `(0 linearizable, 1 violation, 3 no verdict)` after every run,
  which read like a violation; it now prints the verdict word.
- **The checker is built, then run** (`bin/checker`, git-ignored), never `go run`: `go run` turns
  every non-zero exit into 1, so "no verdict" (3) came out as "violation" (1). Found by the new
  Python tests (`chaos/console_test.py`, part of `make test`), which run the real checker on the
  fixtures for all three cases.
- **Layout:** one screen at 1920x1080 and 1366x768 (checked: page height = window height).
  Experiment tiles with predictions in a tooltip on hover *and* keyboard focus; tiles use
  `aria-disabled` during a run, not `disabled`, since disabled buttons can't be focused or hovered.
  The stale-read tile needs an inline confirm. Node cards: red = down, yellow = paused, cut off or
  degraded (from the run's open faults), a star and a pulse for the leader; details in a tooltip.
- **Run panel:** an SVG chart of ok/s per group with each fault shaded from start to heal, not-ok
  bars and leader-change dots; events in plain words timed from the injector's `begin` (faults file
  + leader changes seen by the 1 s status poll, so their times are good to ~1 s); a large verdict;
  the raw log behind a toggle. While running, the chart runs to the last whole second, so seconds
  with no completed op show as 0.
- **Plumbing:** `make console CONSOLE_PORT=8081` for another port (not `ARGS`: command-line make
  variables reach every sub-make, and `make chaos` passes `$(ARGS)` to the harness). Child commands
  run without make's inherited variables, as if typed.

**D25 addition 2 (2026-12-30): terminal style, three columns.** Catppuccin Mocha colours, one
monospace font (JetBrains Mono if installed, else ui-monospace; nothing bundled), 1 px borders with
the title set into the top border, outlined buttons, no shadows or gradients. Left: experiments with
key pills (1-8, 9 = stale_read with a y/n confirm, S stop, H heal; ignored while typing), then KV.
Middle: cluster, then recent runs as cards that reopen a run on click (`/api/job?id=`; the server
keeps the last 5 finished jobs whole). Right: the run, with chart, counts, events and the log always
visible (log pinned to the bottom), and the verdict last. A heal is never sent to the checker and
shows HEALED. `/api/experiments` carries an `api` version; the page shows a banner when the server
is older than the page. That is what caused the empty chart and missing events: a console started
before the chart existed was serving the new page.

**D25 addition 3 (2026-12-30): back to the first layout.** The three-column terminal layout
(addition 2) is replaced by the first two-column layout: cluster cards, experiments and KV on the
left; run (counts, verdict, fault list, log) and recent runs on the right. Kept from the later
versions: Catppuccin Mocha colours and the monospace font; the verdict from this run's checker line
only (green LINEARIZABLE, red NOT LINEARIZABLE, grey NO VERDICT / STOPPED); heals never checked and
shown as HEALED; real ok/failed/unknown counts in recent runs; the API-version warning. Changed from
the first layout: one line per experiment (name, short fault, Run), predictions and journal results
in a tooltip on hover and keyboard focus, the intro reduced to one line in the panel header, and
stale_read below a divider with a confirm step. The page is one screen; only the experiments list
may scroll (it doesn't at 1920x1080 or 1366x768). Recent runs are no longer reopenable from the page
(the server still supports `?id=`).

**D20 addition (2026-12-30): the demo touches group A only, and waits before it starts.**
`make up-unsafe` and the new `make up-safe-a` recreate only a1-a3 (`--no-deps --no-build`); `make up`
is no longer part of the demo, because it rebuilds and can recreate group B and the routers. The
console checks QKV_UNSAFE_READS on a1-a3 after each step and fails the job if it's wrong. It waits
30 s after the restart and allows 10 attempts, since freshly started nodes almost never lose the
wake-up race (chaos journal, 2026-12-30). Trade-off: the demo takes ~30 s longer; each attempt is
unchanged from Phase 7. A demo that catches nothing is "didn't trigger" (yellow), not a verdict on
the system.

