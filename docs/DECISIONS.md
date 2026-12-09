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
