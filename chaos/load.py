"""Load test through the routers (D17).

Run inside the cluster network:   make load [ARGS="--threads 20 --duration 30 --group A"]

N threads each send Puts of unique keys, one request in flight per thread, each
with its own client_id and seq counter. A thread starts at r1 or r2 at random
and switches to the other after UNAVAILABLE or DEADLINE_EXCEEDED. No client-side
retries: the router already retries inside the deadline, and each request is
recorded exactly once with its outcome (quorum.classify).

Writes one JSON line per request to chaos/out/load-<run>.jsonl, then reads every
key back through the routers and reports throughput, p50/p95/p99 latency and
outcome counts per group, plus lost/phantom writes.
"""

import argparse
import json
import math
import os
import random
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import grpc

from kvpb import kv_pb2
from quorum import TRANSPORT_CODES, Routers, ShardMap, classify

VERIFY_TIMEOUT = 5.0  # per read-back call, seconds
VERIFY_GIVE_UP = 30.0  # stop retrying one read-back after this long


def make_key(run, thread, seq, shards, group):
    """A unique key; with --group, add a suffix until the key lands in that group."""
    base = f"{run}-t{thread:02d}-{seq:06d}"
    if group is None:
        return base
    n = 0
    key = base
    while shards.group_of(key) != group:
        n += 1
        key = f"{base}-{n}"
    return key


def worker(i, args, run, shards, stop, out, out_lock, records):
    """One thread: send Puts until stop is set, one at a time."""
    routers = Routers()
    client_id = f"load-{run}-t{i:02d}"
    seq = 0
    while not stop.is_set():
        seq += 1
        key = make_key(run, i, seq, shards, args.group)
        value = f"v{seq}"
        req = kv_pb2.PutRequest(header=kv_pb2.WriteHeader(client_id=client_id, seq=seq), key=key, value=value)
        router = routers.addr
        start = time.time()            # wall clock: lines up with container logs
        t0 = time.perf_counter()       # monotonic: used for the latency itself
        code = None
        try:
            resp = routers.stub().Put(req, timeout=args.timeout)
            outcome, detail = classify(resp=resp)
            if resp.status == kv_pb2.WRONG_GROUP:
                print(f"!!! {key}: WRONG_GROUP via {router}: router and node shard maps disagree", flush=True)
        except grpc.RpcError as e:
            code = e.code()
            outcome, detail = classify(err=e)
        latency = time.perf_counter() - t0
        rec = {
            "client": client_id, "seq": seq, "router": router, "key": key, "value": value,
            "group": shards.group_of(key), "start": round(start, 6), "end": round(start + latency, 6),
            "latency_ms": round(latency * 1000, 3), "outcome": outcome, "detail": detail,
        }
        with out_lock:  # one writer at a time, so lines never interleave
            out.write(json.dumps(rec) + "\n")
            records.append(rec)
        if code in TRANSPORT_CODES:
            routers.switch()


def read_back(routers, key):
    """Read one key through the routers: ("found", value), ("missing", None) or ("error", detail)."""
    deadline = time.monotonic() + VERIFY_GIVE_UP
    attempt = 0
    while time.monotonic() < deadline:  # reads change nothing, so retrying is always safe
        try:
            resp = routers.stub().Get(kv_pb2.GetRequest(key=key), timeout=VERIFY_TIMEOUT)
        except grpc.RpcError:
            routers.switch()
            time.sleep(random.uniform(0, min(1.0, 0.05 * 2**attempt)))
            attempt += 1
            continue
        if resp.status == kv_pb2.OK:
            return "found", resp.value
        if resp.status == kv_pb2.NOT_FOUND:
            return "missing", None
        return "error", kv_pb2.Status.Name(resp.status)
    return "error", "gave up"


def percentile(sorted_vals, p):
    """Nearest-rank percentile of an already sorted list (None if empty)."""
    if not sorted_vals:
        return None
    k = max(0, math.ceil(p / 100 * len(sorted_vals)) - 1)
    return sorted_vals[k]


def fmt_ms(v):
    return "-" if v is None else f"{v:.1f}"


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--threads", type=int, default=20, help="concurrent clients, one request in flight each")
    parser.add_argument("--duration", type=float, default=30.0, help="seconds to send load")
    parser.add_argument("--group", default=None, help="only write keys owned by this group (e.g. A)")
    parser.add_argument("--timeout", type=float, default=5.0, help="deadline per request, seconds")
    parser.add_argument("--out", default="/chaos/out", help="folder for the JSON-lines file")
    args = parser.parse_args()

    shards = ShardMap()
    if args.group is not None and args.group not in shards.groups:
        sys.exit(f"--group {args.group!r}: not in the shard map (groups: {shards.groups})")

    run = uuid.uuid4().hex[:8]  # new client_ids and keys each run: no clash with old data
    os.makedirs(args.out, exist_ok=True)
    path = os.path.join(args.out, f"load-{run}.jsonl")
    scope = f"group {args.group}" if args.group else "all groups"
    print(f"run {run}: {args.threads} threads for {args.duration:.0f}s, {scope}, writing {path}", flush=True)

    stop = threading.Event()
    out_lock = threading.Lock()
    records = []
    with open(path, "w") as out:
        threads = [threading.Thread(target=worker, args=(i, args, run, shards, stop, out, out_lock, records))
                   for i in range(args.threads)]
        t_start = time.perf_counter()
        for t in threads:
            t.start()
        time.sleep(args.duration)
        stop.set()
        for t in threads:
            t.join()  # each thread finishes its in-flight request first
        elapsed = time.perf_counter() - t_start

    # Report: per group, then all groups together.
    groups = sorted({r["group"] for r in records})
    print(f"\n{len(records)} requests in {elapsed:.1f}s\n")
    print(f"{'group':<6} {'requests':>8} {'ok':>7} {'failed':>7} {'unknown':>8} {'ok/s':>8} "
          f"{'p50 ms':>8} {'p95 ms':>8} {'p99 ms':>8}")
    for g in groups + ["all"]:
        rs = records if g == "all" else [r for r in records if r["group"] == g]
        n = {o: sum(1 for r in rs if r["outcome"] == o) for o in ("ok", "failed", "unknown")}
        lat = sorted(r["latency_ms"] for r in rs if r["outcome"] == "ok")
        print(f"{g:<6} {len(rs):>8} {n['ok']:>7} {n['failed']:>7} {n['unknown']:>8} {n['ok'] / elapsed:>8.1f} "
              f"{fmt_ms(percentile(lat, 50)):>8} {fmt_ms(percentile(lat, 95)):>8} {fmt_ms(percentile(lat, 99)):>8}")
    print("(latency is for ok requests only)")

    # Verify: every key read back through the routers, in parallel.
    print(f"\nverifying {len(records)} keys...", flush=True)
    local = threading.local()

    def check(rec):
        if not hasattr(local, "routers"):
            local.routers = Routers()  # one Routers per verify thread, like the workers
        return rec, read_back(local.routers, rec["key"])

    counts = {}
    problems = []
    with ThreadPoolExecutor(max_workers=args.threads) as pool:
        for rec, (state, got) in pool.map(check, records):
            if state == "found" and got != rec["value"]:
                state = "wrong value"
            counts[(rec["outcome"], state)] = counts.get((rec["outcome"], state), 0) + 1
            if (rec["outcome"] == "ok" and state != "found") or (rec["outcome"] == "failed" and state != "missing") \
                    or state in ("wrong value", "error"):
                problems.append(f"{rec['key']} ({rec['group']}): recorded {rec['outcome']}, now {state} ({got!r})")

    states = ("found", "missing", "wrong value", "error")
    print(f"{'outcome':<9} {'found':>7} {'missing':>8} {'wrong value':>12} {'error':>6}")
    for o in ("ok", "failed", "unknown"):
        row = [counts.get((o, st), 0) for st in states]
        print(f"{o:<9} {row[0]:>7} {row[1]:>8} {row[2]:>12} {row[3]:>6}")
    lost = counts.get(("ok", "missing"), 0) + counts.get(("ok", "wrong value"), 0)
    phantom = counts.get(("failed", "found"), 0)
    print(f"\nlost writes: {lost}   phantom writes: {phantom}   results: {path}")
    for p in problems[:20]:
        print("  PROBLEM", p)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
