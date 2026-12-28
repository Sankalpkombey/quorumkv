"""Sanity check and summary for one chaos run (a stopgap until the Porcupine checker, Phase 8).

Usage (on the host, after make chaos):
    PYTHONPATH=chaos chaos/.venv/bin/python chaos/check_history.py chaos/out/<exp>-<run>

Reads <prefix>.history.jsonl (harness, D18) and <prefix>.faults.jsonl (injector, D19),
does one final Get per key through the routers, and reports:
  - op counts per group and outcome, and when the non-ok ops happened relative to the faults;
  - the longest stretch per group with no ok operation (the outage seen by clients);
  - violations of three necessary conditions for linearizability (not a full check):
      phantom: a read returned a value no write could have produced (never written,
               written by a failed op, or written by an op that started after the read ended);
      stale:   a read returned a value whose write was definitely overwritten before the read
               started (writer W ended, then an ok write W2 started and ended, then the read began);
      lost:    the same rule for the final read of each key: the final value must not be one that
               an acknowledged write definitely overwrote.
The harness never deletes and every write's value is unique, so "absent" can only mean
"no write has landed yet", and each value names exactly one write.
Exit code 1 if any violation is found or a final read fails.
"""

import bisect
import json
import os
import sys
import time
from collections import defaultdict

import grpc

from kvpb import kv_pb2, kv_pb2_grpc
from quorum import ShardMap

SHARDS_FILE = os.path.join(os.path.dirname(__file__), "..", "deploy", "shards.docker.json")
ROUTER_PORTS = ["127.0.0.1:50071", "127.0.0.1:50072"]   # r1, r2 published on the host
INF = float("inf")


def load(path):
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def final_read(key):
    """Read key through either router; retries for a few seconds (the cluster may still be settling)."""
    deadline = time.monotonic() + 15
    last = None
    while time.monotonic() < deadline:
        for addr in ROUTER_PORTS:
            try:
                with grpc.insecure_channel(addr) as ch:
                    resp = kv_pb2_grpc.KVStub(ch).Get(kv_pb2.GetRequest(key=key), timeout=3)
                if resp.status == kv_pb2.OK:
                    return True, resp.value
                if resp.status == kv_pb2.NOT_FOUND:
                    return True, None
                last = kv_pb2.Status.Name(resp.status)
            except grpc.RpcError as e:
                last = e.code().name
        time.sleep(0.5)
    return False, last


def check_key(key, ops, final):
    """Returns a list of violation strings for one key."""
    writes = {}                           # value -> write op that could have produced it
    acked = []                            # (end_ns, start_ns) of ok writes that took effect
    for o in ops:
        if o["f"] == "get":
            continue
        writes[o["value"]] = o
        if o["outcome"] == "ok" and o["result"] == "ok":
            acked.append((o["end_ns"], o["start_ns"]))
    acked.sort()
    ends = [e for e, _ in acked]
    prefix_max_start = []
    m = -INF
    for _, s in acked:
        m = max(m, s)
        prefix_max_start.append(m)

    def latest_start_of_acked_ending_before(t):
        i = bisect.bisect_left(ends, t)   # acked writes with end < t
        return prefix_max_start[i - 1] if i else -INF

    def judge(value, r_start, r_end, what):
        if value is None:                 # absent: wrong once any acked write has finished before the read
            if latest_start_of_acked_ending_before(r_start) > -INF:
                return f"stale {what}: read absent, but an acknowledged write had already finished"
            return None
        w = writes.get(value)
        if w is None:
            return f"phantom {what}: value {value!r} was never written"
        if w["outcome"] == "failed" or w["result"] == "cas_failed":
            return f"phantom {what}: value {value!r} came from a write that did not apply ({w['status']})"
        if w["start_ns"] > r_end:
            return f"phantom {what}: value {value!r} was written after the read ended"
        if w["end_ns"] is not None and latest_start_of_acked_ending_before(r_start) > w["end_ns"]:
            return f"stale {what}: value {value!r} ({w['id']}) was overwritten by an acknowledged write before the read"
        return None

    bad = []
    for o in ops:
        if o["f"] == "get" and o["outcome"] == "ok":
            v = judge(o["result"], o["start_ns"], o["end_ns"], f"read {o['id']}")
            if v:
                bad.append(v)
    ok, val = final
    if not ok:
        bad.append(f"final read failed: {val}")
    else:
        v = judge(val, INF, INF, "final read")
        if v:
            bad.append("LOST WRITE: " + v)
    return bad


def main():
    arg = sys.argv[1]                 # <prefix>, <prefix>.history.jsonl, or any other .jsonl history
    if arg.endswith(".history.jsonl"):
        hist, prefix = arg, arg.removesuffix(".history.jsonl")
    elif arg.endswith(".jsonl"):
        hist, prefix = arg, arg.removesuffix(".jsonl")   # e.g. chaos/out/stale-read.jsonl (Phase 7)
    else:
        hist, prefix = arg + ".history.jsonl", arg
    ops = [o for o in load(hist) if o.get("type") == "op"]
    faults = load(prefix + ".faults.jsonl") if os.path.exists(prefix + ".faults.jsonl") else []
    shards = ShardMap(SHARDS_FILE)
    t0 = next((f["mono_ns"] for f in faults if f["event"] == "begin"), min(o["start_ns"] for o in ops))
    rel = lambda ns: (ns - t0) / 1e9

    # ---- faults ----
    print(f"== {os.path.basename(prefix)}: {len(ops)} ops; times are seconds after the injector's begin")
    for f in faults:
        if f["event"] == "note":       # experiments log observations, e.g. "new leader a2"
            print(f"  t={rel(f['mono_ns']):6.2f}  note  {f['name']}")
        elif f["event"] in ("start", "heal"):
            print(f"  t={rel(f['mono_ns']):6.2f}  {f['event']:<5} {f['name']} {f['targets']}"
                  + (f"  ({f.get('reason')})" if f["event"] == "heal" and f.get("reason") != "schedule" else ""))

    # ---- counts per group ----
    by_group = defaultdict(list)
    for o in ops:
        by_group[shards.group_of(o["key"])].append(o)
    print(f"\n{'group':<5} {'op':<4} {'ok':>7} {'failed':>7} {'unknown':>8}")
    for g in sorted(by_group):
        for f in ("get", "put", "cas"):
            c = defaultdict(int)
            for o in by_group[g]:
                if o["f"] == f:
                    c[o["outcome"]] += 1
            print(f"{g:<5} {f:<4} {c['ok']:>7} {c['failed']:>7} {c['unknown']:>8}")

    # ---- when the non-ok ops happened, and the longest outage ----
    for g in sorted(by_group):
        gops = by_group[g]
        nonok = sorted((o for o in gops if o["outcome"] != "ok"), key=lambda o: o["start_ns"])
        ok_ends = sorted(o["end_ns"] for o in gops if o["outcome"] == "ok")
        gap, at = 0.0, None
        for a, b in zip(ok_ends, ok_ends[1:]):
            if (b - a) / 1e9 > gap:
                gap, at = (b - a) / 1e9, rel(a)
        lat = sorted((o["end_ns"] - o["start_ns"]) / 1e6 for o in gops if o["outcome"] == "ok")
        p99 = lat[int(0.99 * (len(lat) - 1))] if lat else 0
        print(f"\ngroup {g}: longest gap between ok ops {gap:.2f}s (from t={at:.2f}); "
              f"ok latency p99 {p99:.0f} ms, max {lat[-1] if lat else 0:.0f} ms")
        if nonok:
            kinds = defaultdict(int)
            for o in nonok:
                kinds[(o["f"], o["outcome"], o["status"])] += 1
            print(f"  non-ok ops started between t={rel(nonok[0]['start_ns']):.2f} and t={rel(nonok[-1]['start_ns']):.2f}:")
            for (f, out, st), n in sorted(kinds.items()):
                print(f"    {n:>5} {f} {out} ({st})")

    # ---- correctness ----
    keys = sorted({o["key"] for o in ops})
    per_key = defaultdict(list)
    for o in ops:
        per_key[o["key"]].append(o)
    violations = []
    unknown_landed = unknown_total = 0
    for k in keys:
        fin = final_read(k)
        violations += [f"{k}: {v}" for v in check_key(k, per_key[k], fin)]
        # Did any unknown write land? Visible only if some read (or the final read) saw its value.
        seen = {o["result"] for o in per_key[k] if o["f"] == "get" and o["outcome"] == "ok"} | {fin[1]}
        for o in per_key[k]:
            if o["f"] != "get" and o["outcome"] == "unknown":
                unknown_total += 1
                unknown_landed += o["value"] in seen
    print(f"\nunknown writes: {unknown_total}, of which seen applied by a later read: {unknown_landed}")
    print(f"final reads: {len(keys)} keys; violations (phantom / stale / lost): {len(violations)}")
    for v in violations[:20]:
        print("  !!! " + v)
    sys.exit(1 if violations else 0)


if __name__ == "__main__":
    main()
