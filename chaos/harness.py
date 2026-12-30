"""Chaos harness: concurrent clients doing random Put/Get/CAS on a few keys, through the routers.

Run inside the cluster network:   make chaos EXP=<name> [ARGS="--clients 10 --duration 60"]

Writes a history file (D18) to chaos/out/<exp>-<run>.history.jsonl: one JSON line
per operation, with start_ns/end_ns on the monotonic clock the host shares, so a
fault injector's timestamps (<exp>-<run>.faults.jsonl) line up with it.

Few keys and many clients on purpose: operations on the same key overlap, which
is what a linearizability check needs. Each client has its own client_id and seq
counter, one operation in flight, and no client-side retries (one record per op).
"""

import argparse
import json
import os
import random
import sys
import threading
import time
import uuid

import grpc

from kvpb import kv_pb2
from quorum import TRANSPORT_CODES, Routers, ShardMap


def pick_keys(run, n, shards):
    """n keys, split as evenly as possible between the groups, so faults in one group
    show up next to a healthy one."""
    per_group = {g: [] for g in shards.groups}
    want = {g: n // len(shards.groups) + (1 if i < n % len(shards.groups) else 0)
            for i, g in enumerate(shards.groups)}
    i = 0
    while any(len(per_group[g]) < want[g] for g in shards.groups):
        key = f"{run}-k{i}"
        g = shards.group_of(key)
        if len(per_group[g]) < want[g]:
            per_group[g].append(key)
        i += 1
    return sorted(k for ks in per_group.values() for k in ks)


def write_outcome(resp=None, err=None):
    """D18 for put and CAS: (outcome, result, status)."""
    if err is not None:
        code = err.code()
        if code == grpc.StatusCode.INVALID_ARGUMENT:
            return "failed", None, code.name
        return "unknown", None, code.name  # timeout, Unavailable, Aborted, Internal, ...
    st = resp.status
    name = kv_pb2.Status.Name(st)
    if st == kv_pb2.OK:
        return "ok", "ok", name
    if st == kv_pb2.CAS_FAILED:
        return "ok", "cas_failed", name
    if st == kv_pb2.NOT_FOUND:
        return "ok", "cas_failed", name  # CAS on a missing key without expect_absent: did not apply
    if st in (kv_pb2.NOT_LEADER, kv_pb2.WRONG_GROUP):
        return "failed", None, name
    return "unknown", None, name  # STATUS_UNSPECIFIED or a status newer than this script


def get_outcome(resp=None, err=None):
    """D18 for Get: (outcome, result, status). A failed read changed nothing."""
    if err is not None:
        return "failed", None, err.code().name
    st = resp.status
    name = kv_pb2.Status.Name(st)
    if st == kv_pb2.OK:
        return "ok", resp.value, name
    if st == kv_pb2.NOT_FOUND:
        return "ok", None, name
    return "failed", None, name


def client_loop(i, args, run, keys, stop, out, out_lock, counts, crashed):
    """Run one client; a crash is recorded, so the run can't look clean without it."""
    try:
        _client_loop(i, args, run, keys, stop, out, out_lock, counts)
    except Exception as e:
        crashed.append(f"client {i}: {type(e).__name__}: {e}")
        raise


def _client_loop(i, args, run, keys, stop, out, out_lock, counts):
    routers = Routers()
    client = f"h-{run}-c{i:02d}"
    seen = {}  # key -> last value this client read or wrote (to give CAS a plausible expected value)
    seq = 0
    n = 0
    rnd = random.Random(f"{run}-{i}")
    while not stop.is_set():
        n += 1
        key = rnd.choice(keys)
        r = rnd.random()
        f = "get" if r < args.get_ratio else ("put" if r < args.get_ratio + args.put_ratio else "cas")
        rec = {"type": "op", "id": f"{client}:{n}", "client": client, "seq": None, "f": f, "key": key,
               "value": None, "expected": None, "expect_absent": None}
        if f != "get":
            seq += 1
            rec["seq"] = seq
            rec["value"] = f"{client}-{seq}"  # unique per write (D18)
            header = kv_pb2.WriteHeader(client_id=client, seq=seq)
        if f == "cas":
            if seen.get(key) is not None and rnd.random() < 0.8:  # None = last seen missing
                rec["expected"] = seen[key]
                rec["expect_absent"] = False
            else:
                rec["expect_absent"] = True

        stub = routers.stub()
        err = resp = None
        rec["wall"] = time.time()
        start = time.monotonic_ns()
        try:
            if f == "get":
                resp = stub.Get(kv_pb2.GetRequest(key=key), timeout=args.timeout)
            elif f == "put":
                resp = stub.Put(kv_pb2.PutRequest(header=header, key=key, value=rec["value"]), timeout=args.timeout)
            else:
                req = kv_pb2.CompareAndSetRequest(header=header, key=key, new_value=rec["value"])
                if rec["expect_absent"]:
                    req.expect_absent = True
                else:
                    req.expected = rec["expected"]
                resp = stub.CompareAndSet(req, timeout=args.timeout)
        except grpc.RpcError as e:
            err = e
        end = time.monotonic_ns()

        outcome, result, status = (get_outcome if f == "get" else write_outcome)(resp=resp, err=err)
        rec.update(start_ns=start, end_ns=None if outcome == "unknown" else end,
                   outcome=outcome, result=result, status=status)
        if outcome == "ok":
            if f == "get":
                seen[key] = result
            elif result == "ok":
                seen[key] = rec["value"]
        if status == "WRONG_GROUP":
            print(f"!!! {key}: WRONG_GROUP via {routers.addr}: router and node shard maps disagree", flush=True)

        with out_lock:  # one writer at a time, so lines never interleave
            out.write(json.dumps(rec) + "\n")
            out.flush()  # whole lines reach the file at once, so the console can count live (D25)
            counts[(f, outcome)] = counts.get((f, outcome), 0) + 1
        if err is not None and err.code() in TRANSPORT_CODES:
            routers.switch()


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--exp", default="baseline", help="experiment name, used in the file name")
    parser.add_argument("--run", default=None, help="run id (make chaos passes one, shared with the fault log)")
    parser.add_argument("--clients", type=int, default=10, help="concurrent clients, one op in flight each")
    parser.add_argument("--keys", type=int, default=10, help="number of keys, split between the groups")
    parser.add_argument("--duration", type=float, default=60.0, help="seconds to run")
    parser.add_argument("--timeout", type=float, default=3.0, help="deadline per operation, seconds")
    parser.add_argument("--get-ratio", type=float, default=0.4, help="share of operations that are Get")
    parser.add_argument("--put-ratio", type=float, default=0.4, help="share that are Put (the rest are CAS)")
    parser.add_argument("--out", default="/chaos/out", help="folder for the history file")
    args = parser.parse_args()

    shards = ShardMap()
    run = args.run or uuid.uuid4().hex[:8]
    keys = pick_keys(run, args.keys, shards)
    os.makedirs(args.out, exist_ok=True)
    path = os.path.join(args.out, f"{args.exp}-{run}.history.jsonl")
    groups = {g: [k for k in keys if shards.group_of(k) == g] for g in shards.groups}
    print(f"run {run} ({args.exp}): {args.clients} clients for {args.duration:.0f}s on {len(keys)} keys "
          f"({', '.join(f'{g}: {len(ks)}' for g, ks in groups.items())}), writing {path}", flush=True)

    stop = threading.Event()
    out_lock = threading.Lock()
    counts = {}
    crashed = []
    with open(path, "w") as out:
        threads = [threading.Thread(target=client_loop, args=(i, args, run, keys, stop, out, out_lock, counts, crashed))
                   for i in range(args.clients)]
        for t in threads:
            t.start()
        time.sleep(args.duration)
        stop.set()
        for t in threads:
            t.join()  # each client finishes its in-flight operation first

    total = sum(counts.values())
    print(f"\n{total} operations")
    print(f"{'op':<5} {'ok':>7} {'failed':>7} {'unknown':>8}")
    for f in ("get", "put", "cas"):
        print(f"{f:<5} " + " ".join(f"{counts.get((f, o), 0):>7}" if o != "unknown" else f"{counts.get((f, o), 0):>8}"
                                    for o in ("ok", "failed", "unknown")))
    bad = sum(v for (f, o), v in counts.items() if o != "ok")
    for c in crashed:
        print(f"  CRASHED {c}")
    clean = not bad and not crashed
    print(f"\nhistory: {path}" + ("   (clean: every operation ok)" if clean else ""))
    return 1 if crashed else 0


if __name__ == "__main__":
    sys.exit(main())
