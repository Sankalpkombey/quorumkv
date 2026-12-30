"""Phase 7: produce a real stale read from a deposed leader (needs make up-unsafe).

Runs on the host, on its own (not through make chaos), because it needs an exact
sequence rather than random load:

  1. write k = v1 through the routers
  2. open several connections straight to A's leader, and read k on each (sees v1)
  3. docker pause the leader; wait until the other two elect a new one
  4. write k = v2 through the routers (goes to the new leader, which commits it)
  5. while the old leader is still paused, send a Get k on each open connection:
     the requests wait in its socket buffer
  6. unpause it. On waking, its gRPC handlers race Raft's step-down. With --unsafe-reads
     a handler that wins answers from the old state: v1, a stale read.

The connections are opened before the pause on purpose: gRPC sends a request only
after the server's HTTP/2 handshake, which a frozen process can't answer.

Up to --attempts tries, each on a fresh key; stops at the first stale read.
Writes D18 op records to --out, and pause/heal/note events to <out minus .jsonl>.faults.jsonl.

    make up-unsafe
    PYTHONPATH=chaos chaos/.venv/bin/python chaos/experiments/stale_read.py --out chaos/out/stale-read.jsonl
"""

import argparse
import json
import os
import threading
import time
import uuid

import grpc

from faults import Experiment, host_port
from harness import get_outcome, write_outcome
from kvpb import kv_pb2, kv_pb2_grpc
from quorum import Routers

HOST_ROUTERS = ["127.0.0.1:50071", "127.0.0.1:50072"]   # r1, r2 published on the host
WRITE_TIMEOUT = 5.0
READ_TIMEOUT = 15.0       # longer than the pause, so queued reads are still wanted when it wakes


class History:
    """D18 op records, one JSON line each; thread-safe."""

    def __init__(self, path, client):
        self.f = open(path, "w")
        self.lock = threading.Lock()
        self.client = client
        self.seq = 0
        self.n = 0

    def _write(self, rec):
        with self.lock:
            self.f.write(json.dumps(rec) + "\n")
            self.f.flush()

    def _base(self, f, key, client):
        with self.lock:
            self.n += 1
            n = self.n
        return {"type": "op", "id": f"{client}:{n}", "client": client, "seq": None, "f": f, "key": key,
                "value": None, "expected": None, "expect_absent": None}

    def put(self, routers, key, value):
        self.seq += 1
        rec = self._base("put", key, self.client)
        rec.update(seq=self.seq, value=value, via="router")
        header = kv_pb2.WriteHeader(client_id=self.client, seq=self.seq)
        resp = err = None
        rec["wall"], start = time.time(), time.monotonic_ns()
        for _ in range(2):                     # one router switch on a transport error, same seq (D17)
            try:
                resp = routers.stub().Put(kv_pb2.PutRequest(header=header, key=key, value=value),
                                          timeout=WRITE_TIMEOUT)
                err = None
                break
            except grpc.RpcError as e:
                err = e
                routers.switch()
        end = time.monotonic_ns()
        outcome, result, status = write_outcome(resp=resp, err=err)
        rec.update(start_ns=start, end_ns=None if outcome == "unknown" else end,
                   outcome=outcome, result=result, status=status)
        self._write(rec)
        return rec

    def get(self, stub, key, client, via):
        rec = self._base("get", key, client)
        rec["via"] = via
        resp = err = None
        rec["wall"], start = time.time(), time.monotonic_ns()
        try:
            resp = stub.Get(kv_pb2.GetRequest(key=key), timeout=READ_TIMEOUT)
        except grpc.RpcError as e:
            err = e
        end = time.monotonic_ns()
        outcome, result, status = get_outcome(resp=resp, err=err)
        rec.update(start_ns=start, end_ns=end, outcome=outcome, result=result, status=status)
        if err is not None:                 # the full reason, for the journal (the checker ignores it)
            rec["error"] = f"{err.code().name}: {err.details()}"
        self._write(rec)
        return rec


def group_a_key(ex, run, i):
    j = 0
    while ex.shards.group_of(f"stale-{run}-{i}-{j}") != "A":
        j += 1
    return f"stale-{run}-{i}-{j}"


def attempt(ex, hist, routers, run, i, readers):
    key = group_a_key(ex, run, i)
    v1, v2 = f"v1-{run}-{i}", f"v2-{run}-{i}"
    old = ex.leader_of("A")
    note(ex, f"attempt {i}: key {key}, leader {old}")

    w1 = hist.put(routers, key, v1)
    if w1["outcome"] != "ok":
        note(ex, f"attempt {i}: write v1 not ok ({w1['status']}); skipping")
        return False

    # Open the connections now, while the leader can still finish the HTTP/2 handshake.
    addr = host_port(old)
    chans = [grpc.insecure_channel(addr) for _ in range(readers)]
    stubs = [kv_pb2_grpc.KVStub(c) for c in chans]
    for r, stub in enumerate(stubs):
        hist.get(stub, key, f"reader-{run}-{r}", f"{old} direct (before pause)")

    f = ex.pause(old)
    new = ex.wait_new_leader("A", old)
    note(ex, f"attempt {i}: new leader {new}")

    w2 = hist.put(routers, key, v2)
    note(ex, f"attempt {i}: write v2 via router: {w2['status']}")

    results = [None] * readers

    def read(r):
        results[r] = hist.get(stubs[r], key, f"reader-{run}-{r}", f"{old} direct (sent while paused)")

    threads = [threading.Thread(target=read, args=(r,)) for r in range(readers)]
    for t in threads:
        t.start()
    time.sleep(1.0)                         # let every request reach the paused node's socket
    unpause = time.monotonic_ns()           # docker unpause is called now; the process wakes during it
    ex.heal(f)                              # unpause
    for t in threads:
        t.join()
    for c in chans:
        c.close()

    got = [(r["status"], r["result"]) for r in results]
    stale = sum(1 for st, val in got if st == "OK" and val == v1)
    note(ex, f"attempt {i}: reads from {old} after unpause: {got}; stale reads: {stale}")
    # When each reply came back, counted from the unpause, and why the refused ones were refused.
    after = sorted((r["end_ns"] - unpause) / 1e6 for r in results)
    note(ex, f"attempt {i}: replies {after[0]:.1f}-{after[-1]:.1f} ms after docker unpause was called")
    for why in sorted({r["error"] for r in results if r.get("error")}):
        note(ex, f"attempt {i}: refused: {why}")
    return stale > 0


def note(ex, text):
    ex.log({"event": "note", "name": text, "targets": []})
    print("note:", text, flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--out", default="chaos/out/stale-read.jsonl")
    p.add_argument("--attempts", type=int, default=5)
    p.add_argument("--readers", type=int, default=8, help="reads queued at the paused leader per attempt")
    args = p.parse_args()

    run = uuid.uuid4().hex[:8]
    ex = Experiment("stale-read", run, 0, os.path.dirname(args.out) or ".")
    ex.faults_path = args.out.removesuffix(".jsonl") + ".faults.jsonl"
    hist = History(args.out, f"stale-{run}-w")
    routers = Routers(HOST_ROUTERS)
    with open(ex.faults_path, "w") as ex.faults_file:
        ex.log({"event": "begin", "name": "stale-read", "targets": []})
        found = False
        try:
            for i in range(1, args.attempts + 1):
                if attempt(ex, hist, routers, run, i, args.readers):
                    found = True
                    break
                time.sleep(3)               # let the old leader rejoin before the next try
        finally:
            for f in list(ex.active):       # never leave a node paused
                ex.heal(f, reason="automatic: end of experiment")
            ex.log({"event": "end", "name": "stale-read", "targets": []})
    print(f"history: {args.out}; stale read {'FOUND' if found else 'not found'}")


if __name__ == "__main__":
    main()
