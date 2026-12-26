"""Shared plumbing for chaos scripts that talk to the cluster through the routers.

- the shard hash and map, so a script knows which group a key belongs to (D15)
- the two routers and a small helper to switch between them
- classify(): how a router's reply becomes ok / failed / unknown (D17)

Runs inside the client container (make exp / make load), where /chaos is on
PYTHONPATH and the shard map is mounted at SHARDS_PATH.
"""

import json
import os
import random

import grpc

from kvpb import kv_pb2, kv_pb2_grpc

ROUTERS = ["r1:50051", "r2:50051"]
SHARDS_PATH = os.environ.get("QUORUM_SHARDS", "/etc/quorumkv/shards.json")


def fnv1a32(key: str) -> int:
    """32-bit FNV-1a, the same hash as Go's hash/fnv New32a (D15)."""
    h = 0x811C9DC5
    for b in key.encode():
        h = ((h ^ b) * 0x01000193) & 0xFFFFFFFF
    return h


class ShardMap:
    """The cluster's shard map file: shard number -> group name."""

    def __init__(self, path=SHARDS_PATH):
        with open(path) as f:
            data = json.load(f)
        self.owner = {int(s): g for s, g in data["shards"].items()}
        self.num_shards = len(self.owner)
        self.groups = sorted(set(self.owner.values()))

    def shard_of(self, key: str) -> int:
        return fnv1a32(key) % self.num_shards

    def group_of(self, key: str) -> str:
        return self.owner[self.shard_of(key)]


class Routers:
    """One stub per router, and which router this caller currently uses.

    Each caller (one per thread in the load test) gets its own Routers, so
    switching never needs a lock. Starts at a random router.
    """

    def __init__(self, addrs=ROUTERS):
        self.addrs = list(addrs)
        self.i = random.randrange(len(self.addrs))
        self.stubs = {a: kv_pb2_grpc.KVStub(grpc.insecure_channel(a)) for a in self.addrs}

    @property
    def addr(self) -> str:
        return self.addrs[self.i]

    def stub(self):
        return self.stubs[self.addr]

    def switch(self):
        """Use the other router next (after a transport error)."""
        self.i = (self.i + 1) % len(self.addrs)


# Codes that mean the router could not be reached or did not answer in time.
# A script switches routers after one of these (D17).
TRANSPORT_CODES = {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED}


def classify(resp=None, err=None):
    """Turn one router reply into (outcome, detail) for a write (D17).

    ok       status OK (also NOT_FOUND / CAS_FAILED: the operation was applied and answered)
    failed   definitely not applied: NOT_LEADER (the router gave up with nothing in flight),
             WRONG_GROUP (maps disagree; the caller should log it loudly), INVALID_ARGUMENT
    unknown  might have applied: UNAVAILABLE, DEADLINE_EXCEEDED, ABORTED, INTERNAL, and any
             other gRPC error (a code this script doesn't know is treated as "might have")
    """
    if err is not None:
        code = err.code()
        if code == grpc.StatusCode.INVALID_ARGUMENT:
            return "failed", code.name
        return "unknown", code.name
    status = kv_pb2.Status.Name(resp.status)
    if resp.status in (kv_pb2.OK, kv_pb2.NOT_FOUND, kv_pb2.CAS_FAILED):
        return "ok", status
    if resp.status in (kv_pb2.NOT_LEADER, kv_pb2.WRONG_GROUP):
        return "failed", status
    return "unknown", status  # STATUS_UNSPECIFIED or a status newer than this script
