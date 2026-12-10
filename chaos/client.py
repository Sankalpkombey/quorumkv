"""Call one quorumkv method by hand.

Examples (run from the repo root):
  chaos/.venv/bin/python chaos/client.py get k1
  chaos/.venv/bin/python chaos/client.py put k1 v1
  chaos/.venv/bin/python chaos/client.py delete k1
  chaos/.venv/bin/python chaos/client.py cas k1 v1 v2
  chaos/.venv/bin/python chaos/client.py cas k1 --absent v1
"""

import argparse
import sys
import uuid

import grpc

from kvpb import kv_pb2, kv_pb2_grpc


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--addr", default="localhost:50051", help="node or router address")
    parser.add_argument("--timeout", type=float, default=2.0, help="deadline per call, seconds")
    parser.add_argument("--client-id", default=None, help="default: a new random ID per run")
    parser.add_argument("--seq", type=int, default=1, help="write sequence number (reuse it to test dedupe)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("get")
    p.add_argument("key")

    p = sub.add_parser("put")
    p.add_argument("key")
    p.add_argument("value")

    p = sub.add_parser("delete")
    p.add_argument("key")

    p = sub.add_parser("cas")
    p.add_argument("key")
    p.add_argument("expected", nargs="?", default="", help="omit when using --absent")
    p.add_argument("new_value")
    p.add_argument("--absent", action="store_true", help="succeed only if the key does not exist")

    args = parser.parse_args()
    if args.cmd == "cas" and args.absent and args.expected:
        # With --absent, the single positional is the new value.
        parser.error("cas --absent takes KEY NEW_VALUE only")

    header = kv_pb2.WriteHeader(client_id=args.client_id or str(uuid.uuid4()), seq=args.seq)

    with grpc.insecure_channel(args.addr) as channel:
        stub = kv_pb2_grpc.KVStub(channel)
        try:
            if args.cmd == "get":
                resp = stub.Get(kv_pb2.GetRequest(key=args.key), timeout=args.timeout)
            elif args.cmd == "put":
                resp = stub.Put(kv_pb2.PutRequest(header=header, key=args.key, value=args.value), timeout=args.timeout)
            elif args.cmd == "delete":
                resp = stub.Delete(kv_pb2.DeleteRequest(header=header, key=args.key), timeout=args.timeout)
            else:
                resp = stub.CompareAndSet(
                    kv_pb2.CompareAndSetRequest(
                        header=header,
                        key=args.key,
                        expected=args.expected,
                        expect_absent=args.absent,
                        new_value=args.new_value,
                    ),
                    timeout=args.timeout,
                )
        except grpc.RpcError as e:
            # The call itself failed: for a write we cannot know whether it was applied.
            print(f"RPC ERROR {e.code().name}: {e.details()}  (outcome unknown)")
            return 2

    line = kv_pb2.Status.Name(resp.status)
    if args.cmd == "get" and resp.status == kv_pb2.OK:
        line += f" value={resp.value!r}"
    if resp.leader_hint:
        line += f" leader_hint={resp.leader_hint}"
    if args.cmd != "get":
        line += f"  (client_id={header.client_id} seq={header.seq})"
    print(line)
    return 0 if resp.status == kv_pb2.OK else 1


if __name__ == "__main__":
    sys.exit(main())
