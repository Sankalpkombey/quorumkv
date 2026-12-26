"""Write loop through the routers: measure failover, then check no acknowledged write was lost.

Run inside the cluster network:   make exp NAME=write_loop [ARGS="--duration 60"]
While it runs, kill a leader in another terminal:   docker kill <leader>

Writes unique keys one at a time for --duration seconds through r1 or r2 (the
routers find each key's group and leader, D16). Keys spread over both groups.
Outcomes follow D17 (see quorum.classify):
  ok       the router said OK
  failed   definitely not applied: NOT_LEADER, WRONG_GROUP (logged loudly), INVALID_ARGUMENT
  unknown  might have applied: UNAVAILABLE, DEADLINE_EXCEEDED, ABORTED, INTERNAL, ...
On UNAVAILABLE or DEADLINE_EXCEEDED the script switches to the other router and
retries the SAME client_id + seq (dedupe makes that safe, D4); a later OK makes
the write ok, anything else leaves it unknown (sticky).
Failover time = the longest gap between two successful writes.
Afterwards every key is read back through the routers and compared with its outcome.
"""

import argparse
import random
import sys
import time
import uuid

import grpc

from kvpb import kv_pb2
from quorum import TRANSPORT_CODES, Routers, ShardMap, classify

CALL_TIMEOUT = 5.0    # deadline for one call to a router, seconds (the router retries inside it)
BACKOFF_BASE = 0.05   # first retry waits up to 50 ms...
BACKOFF_CAP = 1.0     # ...doubling each time, never more than 1 s
GIVE_UP_AFTER = 30.0  # stop retrying one write after this long
SLOW_GAP = 0.5        # log a recovery line when a gap is longer than this

START = time.monotonic()


def log(msg):
    print(f"t={time.monotonic() - START:7.2f}s  {msg}")


def backoff(attempt):
    """Capped exponential backoff with full jitter (same shape as join.go)."""
    time.sleep(random.uniform(0, min(BACKOFF_CAP, BACKOFF_BASE * 2**attempt)))


def put_until_done(routers, client_id, seq, key, value):
    """Send one Put through the routers until it has an outcome. Returns (outcome, reason)."""
    req = kv_pb2.PutRequest(header=kv_pb2.WriteHeader(client_id=client_id, seq=seq), key=key, value=value)
    outcome = "failed"  # becomes "unknown" once any attempt might have been applied
    attempt = 0
    deadline = time.monotonic() + GIVE_UP_AFTER
    while time.monotonic() < deadline:
        addr = routers.addr
        try:
            resp = routers.stub().Put(req, timeout=CALL_TIMEOUT)
        except grpc.RpcError as e:
            result, detail = classify(err=e)
            if result == "failed":
                return "failed", detail  # INVALID_ARGUMENT: retrying won't help
            outcome = "unknown"  # sticky: only a later OK for this seq can clear it
            if e.code() not in TRANSPORT_CODES:
                return outcome, detail  # ABORTED, INTERNAL, ...: retrying the same seq won't help
            log(f"{key}: {addr} {detail} (outcome unknown, switching router)")
            routers.switch()
            backoff(attempt)
            attempt += 1
            continue

        result, detail = classify(resp=resp)
        if result == "ok":
            return "ok", ""
        if resp.status == kv_pb2.WRONG_GROUP:
            log(f"!!! {key}: WRONG_GROUP from {addr}: router and node shard maps disagree")
        return outcome if outcome == "unknown" else result, detail
    return outcome, "gave up"


def get_until_done(routers, key):
    """Read one key through the routers. Returns ("found", value), ("missing", None) or ("error", detail)."""
    attempt = 0
    deadline = time.monotonic() + GIVE_UP_AFTER
    while time.monotonic() < deadline:  # reads change nothing, so retrying is always safe
        try:
            resp = routers.stub().Get(kv_pb2.GetRequest(key=key), timeout=CALL_TIMEOUT)
        except grpc.RpcError:
            routers.switch()
            backoff(attempt)
            attempt += 1
            continue
        if resp.status == kv_pb2.OK:
            return "found", resp.value
        if resp.status == kv_pb2.NOT_FOUND:
            return "missing", None
        if resp.status == kv_pb2.WRONG_GROUP:
            log(f"!!! {key}: WRONG_GROUP on read: router and node shard maps disagree")
            return "error", "WRONG_GROUP"
        backoff(attempt)
        attempt += 1
    return "error", "gave up"


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--duration", type=float, default=60.0, help="seconds to keep writing")
    parser.add_argument("--interval", type=float, default=0.02, help="pause between writes, seconds")
    args = parser.parse_args()

    run = uuid.uuid4().hex[:8]  # new client_id and key prefix each run: no clash with old data
    client_id = f"loop-{run}"
    routers = Routers()
    shards = ShardMap()
    outcomes = {}  # key -> (value, outcome)

    log(f"writing for {args.duration:.0f}s as {client_id}; kill the leader now")
    last_ok = None
    max_gap, max_gap_key = 0.0, None
    seq = 0
    stop_at = time.monotonic() + args.duration
    while time.monotonic() < stop_at:
        seq += 1
        key, value = f"{run}-k{seq:05d}", f"v{seq}"
        outcome, reason = put_until_done(routers, client_id, seq, key, value)
        outcomes[key] = (value, outcome)
        now = time.monotonic()
        if outcome == "ok":
            if last_ok is not None:  # the clock starts at the first OK
                gap = now - last_ok
                if gap > max_gap:
                    max_gap, max_gap_key = gap, key
                if gap > SLOW_GAP:
                    log(f"{key}: OK via {routers.addr} (group {shards.group_of(key)}) after {gap:.2f}s without a successful write")
            last_ok = now
        else:
            log(f"{key}: {outcome} ({reason})")
        if seq % 100 == 0:
            log(f"{seq} writes, router {routers.addr}, longest gap so far {max_gap:.2f}s")
        time.sleep(args.interval)

    log(f"done: {seq} writes. Longest gap between successful writes: {max_gap:.2f}s (ended at {max_gap_key})")

    # Verify: read every key back and compare with what we recorded.
    log("verifying every key...")
    counts = {}
    problems = []
    for key, (value, outcome) in outcomes.items():
        state, got = get_until_done(routers, key)
        if state == "found" and got != value:
            state = "wrong value"
        g = shards.group_of(key)
        counts[(g, outcome, state)] = counts.get((g, outcome, state), 0) + 1
        if (outcome == "ok" and state != "found") or (outcome == "failed" and state != "missing") \
                or state in ("wrong value", "error"):
            problems.append(f"{key}: recorded {outcome}, now {state} ({got!r})")

    states = ("found", "missing", "wrong value", "error")
    print()
    print(f"{'group':<6} {'outcome':<9} {'found':>7} {'missing':>8} {'wrong value':>12} {'error':>6}")
    for g in shards.groups:
        for outcome in ("ok", "failed", "unknown"):
            row = [counts.get((g, outcome, st), 0) for st in states]
            print(f"{g:<6} {outcome:<9} {row[0]:>7} {row[1]:>8} {row[2]:>12} {row[3]:>6}")
    total = lambda outcome, st: sum(counts.get((g, outcome, st), 0) for g in shards.groups)
    lost = total("ok", "missing") + total("ok", "wrong value")
    phantom = total("failed", "found")
    print(f"\nlost writes: {lost}   phantom writes: {phantom}   failover (longest gap): {max_gap:.2f}s")
    for p in problems[:20]:
        print("  PROBLEM", p)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
