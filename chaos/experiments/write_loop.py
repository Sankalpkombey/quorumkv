"""Phase 3 write loop: measure failover, then check no acknowledged write was lost.

Run inside the cluster network:   make exp NAME=write_loop [ARGS="--duration 60"]
While it runs, kill the leader in another terminal:   docker kill <leader>

Writes unique keys one at a time for --duration seconds. Each write is retried
with the SAME client_id + seq until it gets an answer, so dedupe makes retries
safe (D4). Outcomes follow D11/D12:
  ok       the leader said OK
  failed   definitely not applied (only NOT_LEADER answers, or INVALID_ARGUMENT)
  unknown  some attempt may have been applied (UNAVAILABLE, DEADLINE_EXCEEDED,
           ABORTED, ...) and no later retry got an answer
Failover time = the longest gap between two successful writes.
Afterwards every key is read back and compared with its outcome.
"""

import argparse
import random
import sys
import time
import uuid

import grpc

from kvpb import kv_pb2, kv_pb2_grpc

NODES = ["a1:50051", "a2:50051", "a3:50051"]
CALL_TIMEOUT = 1.0   # deadline for one gRPC call, seconds
BACKOFF_BASE = 0.05  # first retry waits up to 50 ms...
BACKOFF_CAP = 1.0    # ...doubling each time, never more than 1 s
GIVE_UP_AFTER = 30.0  # stop retrying one write after this long
SLOW_GAP = 0.5       # log a recovery line when a gap is longer than this

START = time.monotonic()


def log(msg):
    print(f"t={time.monotonic() - START:7.2f}s  {msg}")


def backoff(attempt):
    """Capped exponential backoff with full jitter (same shape as join.go)."""
    time.sleep(random.uniform(0, min(BACKOFF_CAP, BACKOFF_BASE * 2**attempt)))


class Cluster:
    """The node we currently think is leader, plus one stub per address."""

    def __init__(self, nodes):
        self.nodes = nodes
        self.addr = nodes[0]
        self.stubs = {}

    def stub(self):
        if self.addr not in self.stubs:  # hints may name a node we haven't used yet
            self.stubs[self.addr] = kv_pb2_grpc.KVStub(grpc.insecure_channel(self.addr))
        return self.stubs[self.addr]

    def follow(self, hint):
        self.addr = hint

    def next_node(self):
        """No usable hint: try the next node in the list."""
        i = self.nodes.index(self.addr) if self.addr in self.nodes else -1
        self.addr = self.nodes[(i + 1) % len(self.nodes)]


def put_until_done(cluster, client_id, seq, key, value):
    """Send one Put until it has an answer. Returns (outcome, reason)."""
    req = kv_pb2.PutRequest(header=kv_pb2.WriteHeader(client_id=client_id, seq=seq), key=key, value=value)
    outcome = "failed"  # becomes "unknown" once any attempt might have been applied
    attempt = 0
    followed_hint = False
    deadline = time.monotonic() + GIVE_UP_AFTER
    while time.monotonic() < deadline:
        addr = cluster.addr
        try:
            resp = cluster.stub().Put(req, timeout=CALL_TIMEOUT)
        except grpc.RpcError as e:
            code = e.code()
            if code == grpc.StatusCode.INVALID_ARGUMENT:
                return "failed", f"invalid argument: {e.details()}"  # D12: never applied, retry won't help
            outcome = "unknown"  # sticky: only a later OK for this seq can clear it
            if code == grpc.StatusCode.ABORTED:
                return outcome, "stale seq"  # retrying the same seq stays stale
            log(f"{key}: {addr} {code.name} (outcome unknown, retrying elsewhere)")
            cluster.next_node()
            backoff(attempt)
            attempt += 1
            followed_hint = False
            continue

        if resp.status == kv_pb2.OK:
            return "ok", ""
        if resp.status == kv_pb2.NOT_LEADER:  # definitely not applied (D11)
            if resp.leader_hint and resp.leader_hint != addr and not followed_hint:
                cluster.follow(resp.leader_hint)  # follow once right away
                followed_hint = True
                continue
            # No hint, or hints going in circles during an election: back off.
            log(f"{key}: {addr} NOT_LEADER hint={resp.leader_hint or '-'}")
            if resp.leader_hint and resp.leader_hint != addr:
                cluster.follow(resp.leader_hint)
            else:
                cluster.next_node()
            backoff(attempt)
            attempt += 1
            followed_hint = False
            continue
        return outcome, f"unexpected status {kv_pb2.Status.Name(resp.status)}"
    return outcome, "gave up"


def get_until_done(cluster, key):
    """Read one key from the leader. Returns ("found", value) or ("missing", None)."""
    attempt = 0
    while True:  # reads change nothing, so retrying is always safe
        try:
            resp = cluster.stub().Get(kv_pb2.GetRequest(key=key), timeout=CALL_TIMEOUT)
        except grpc.RpcError:
            cluster.next_node()
            backoff(attempt)
            attempt += 1
            continue
        if resp.status == kv_pb2.OK:
            return "found", resp.value
        if resp.status == kv_pb2.NOT_FOUND:
            return "missing", None
        if resp.status == kv_pb2.NOT_LEADER and resp.leader_hint:
            cluster.follow(resp.leader_hint)
        else:
            cluster.next_node()
        backoff(attempt)
        attempt += 1


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--duration", type=float, default=60.0, help="seconds to keep writing")
    parser.add_argument("--interval", type=float, default=0.02, help="pause between writes, seconds")
    args = parser.parse_args()

    run = uuid.uuid4().hex[:8]  # new client_id and key prefix each run: no clash with old data
    client_id = f"loop-{run}"
    cluster = Cluster(NODES)
    outcomes = {}  # key -> (value, outcome)

    log(f"writing for {args.duration:.0f}s as {client_id}; kill the leader now")
    last_ok = None
    max_gap, max_gap_key = 0.0, None
    seq = 0
    stop_at = time.monotonic() + args.duration
    while time.monotonic() < stop_at:
        seq += 1
        key, value = f"{run}-k{seq:05d}", f"v{seq}"
        outcome, reason = put_until_done(cluster, client_id, seq, key, value)
        outcomes[key] = (value, outcome)
        now = time.monotonic()
        if outcome == "ok":
            if last_ok is not None:  # the clock starts at the first OK
                gap = now - last_ok
                if gap > max_gap:
                    max_gap, max_gap_key = gap, key
                if gap > SLOW_GAP:
                    log(f"{key}: OK on {cluster.addr} after {gap:.2f}s without a successful write")
            last_ok = now
        else:
            log(f"{key}: {outcome} ({reason})")
        if seq % 100 == 0:
            log(f"{seq} writes, leader {cluster.addr}, longest gap so far {max_gap:.2f}s")
        time.sleep(args.interval)

    log(f"done: {seq} writes. Longest gap between successful writes: {max_gap:.2f}s (ended at {max_gap_key})")

    # Verify: read every key back and compare with what we recorded.
    log("verifying every key...")
    counts = {}
    problems = []
    for key, (value, outcome) in outcomes.items():
        state, got = get_until_done(cluster, key)
        if state == "found" and got != value:
            state = "wrong value"
        counts[(outcome, state)] = counts.get((outcome, state), 0) + 1
        if (outcome == "ok" and state != "found") or (outcome == "failed" and state != "missing") \
                or state == "wrong value":
            problems.append(f"{key}: recorded {outcome}, now {state} ({got!r})")

    print()
    print(f"{'outcome':<9} {'found':>7} {'missing':>8} {'wrong value':>12}")
    for outcome in ("ok", "failed", "unknown"):
        row = [counts.get((outcome, s), 0) for s in ("found", "missing", "wrong value")]
        print(f"{outcome:<9} {row[0]:>7} {row[1]:>8} {row[2]:>12}")
    lost = counts.get(("ok", "missing"), 0) + counts.get(("ok", "wrong value"), 0)
    phantom = counts.get(("failed", "found"), 0)
    print(f"\nlost writes: {lost}   phantom writes: {phantom}   failover (longest gap): {max_gap:.2f}s")
    for p in problems[:20]:
        print("  PROBLEM", p)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
