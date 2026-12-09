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
