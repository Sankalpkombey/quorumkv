"""Fault injection from the host, for chaos experiments (D13, D19).

Runs on the host (not in a container) with the Docker CLI, so the Docker socket
is never mounted into a container. An experiment looks like:

    from faults import Experiment

    def schedule(ex):
        ex.sleep(10)                               # let the harness warm up
        leader = ex.leader_of("A")
        f = ex.kill(leader)                        # logged as a "start" event
        ex.sleep(10)                               # hold the fault
        ex.heal(f)                                 # logged as a "heal" event

    if __name__ == "__main__":
        Experiment.main(schedule)

Experiment.main parses the arguments make chaos passes (--exp --run --duration
--out), waits for the harness's history file, runs the schedule, and always
heals everything a few seconds before the harness ends, on an error, or on
Ctrl-C. `make heal` runs heal_all() by hand.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request

import grpc

from kvpb import kv_pb2, kv_pb2_grpc
from quorum import ShardMap

NETWORK = "quorumkv_quorum"           # Compose network name (project "quorumkv", network "quorum")
NODES = ["a1", "a2", "a3", "b1", "b2", "b3"]
ROUTERS = ["r1", "r2"]
CHAIN = "QKV"                         # dedicated iptables chain: heal = flush it (D13)
SHARDS_FILE = os.path.join(os.path.dirname(__file__), "..", "deploy", "shards.docker.json")
TAIL = 5.0                            # seconds of healthy cluster at the end of every run
WAIT_FOR_HISTORY = 180.0              # the harness image may need building first


class TimeUp(Exception):
    """The schedule ran into the healthy tail of the run; everything gets healed."""


def docker(*args, check=True):
    """Run one docker CLI command; returns stdout."""
    r = subprocess.run(["docker", *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout.strip()


def state(name):
    """Container state: running, paused, exited, ... ('missing' if it doesn't exist)."""
    out = docker("inspect", "-f", "{{.State.Status}}", name, check=False)
    return out or "missing"


def ip_of(name):
    """The container's IP on the cluster network, looked up now (D13: never cached)."""
    fmt = "{{(index .NetworkSettings.Networks \"" + NETWORK + "\").IPAddress}}"
    ip = docker("inspect", "-f", fmt, name)
    if not ip:
        raise RuntimeError(f"{name} has no IP on {NETWORK} (stopped or disconnected?)")
    return ip


def host_port(name):
    """127.0.0.1:<port> for a container's gRPC port, or None if it isn't running."""
    out = docker("port", name, "50051", check=False)
    for line in out.splitlines():
        if line.startswith("127.0.0.1:"):
            return line
    return None


def heal_all(log=None, reason="heal_all"):
    """Undo every fault on every container. Idempotent; never touches volumes.

    log(event_dict) is called for each thing actually healed.
    """
    healed = []
    for name in NODES + ROUTERS:
        st = state(name)
        if st == "missing":
            continue
        if st == "paused":
            docker("unpause", name, check=False)
            healed.append((name, "unpause"))
        elif st in ("exited", "created", "dead"):
            docker("start", name, check=False)
            healed.append((name, "start"))
        nets = docker("inspect", "-f", "{{json .NetworkSettings.Networks}}", name, check=False)
        if nets and NETWORK not in nets:
            docker("network", "connect", NETWORK, name, check=False)
            healed.append((name, "network connect"))
        if name in NODES and state(name) == "running":
            # tc: removing the root qdisc fails harmlessly when there is none.
            r = subprocess.run(["docker", "exec", name, "tc", "qdisc", "del", "dev", "eth0", "root"],
                               capture_output=True, text=True)
            if r.returncode == 0:
                healed.append((name, "tc qdisc del"))
            # iptables: `-S CHAIN` prints "-N CHAIN" plus one line per rule; flush only if it has rules.
            rules = subprocess.run(["docker", "exec", name, "iptables", "-S", CHAIN], capture_output=True, text=True)
            if rules.returncode == 0 and len(rules.stdout.strip().splitlines()) > 1:
                docker("exec", name, "iptables", "-F", CHAIN, check=False)
                healed.append((name, "iptables -F " + CHAIN))
    for name, what in healed:
        print(f"heal: {name}: {what} ({reason})", flush=True)
        if log:
            log({"event": "heal", "name": what, "targets": [name], "reason": reason})
    return healed


class Grafana:
    """Posts fault events as Grafana annotations (D23), best-effort.

    A fault becomes a region annotation: created at its start, closed (timeEnd)
    at its heal, so the dashboard shades exactly when it was active. Other events
    (begin, end, sweep heals) are single-point annotations. All carry the tag
    "qkv-fault", which the dashboard's annotation query shows.

    Grafana being down must never break an experiment: the first failure prints
    one line and turns annotations off for the rest of the run. QKV_GRAFANA=""
    turns them off from the start.
    """

    TAG = "qkv-fault"

    def __init__(self, exp, run, url=None):
        self.url = os.environ.get("QKV_GRAFANA", "http://127.0.0.1:3000") if url is None else url
        self.exp, self.run = exp, run
        self.open = {}  # (name, targets) -> annotation id of a fault not yet healed

    def _call(self, method, path, body):
        if not self.url:
            return None
        req = urllib.request.Request(self.url + path, data=json.dumps(body).encode(), method=method,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=1.0) as resp:
                return json.load(resp)
        except Exception as e:  # never let Grafana break a run
            print(f"grafana annotations off: {type(e).__name__}: {e}", flush=True)
            self.url = ""
            return None

    def on_event(self, ev, wall):
        ms = int(wall * 1000)
        name, targets = ev.get("name", ""), ev.get("targets", [])
        key = (name, tuple(targets))
        tags = [self.TAG, self.exp, f"run-{self.run}", name]
        what = f"{name} {' '.join(targets)}".strip()
        if ev["event"] == "start":
            r = self._call("POST", "/api/annotations",
                           {"time": ms, "tags": tags, "text": f"{self.exp}: {what}"})
            if r and "id" in r:
                self.open[key] = r["id"]
        elif ev["event"] == "heal" and key in self.open:
            self._call("PATCH", f"/api/annotations/{self.open.pop(key)}",
                       {"timeEnd": ms, "text": f"{self.exp}: {what} (healed: {ev.get('reason', '')})"})
        else:
            label = ev["event"] if ev["event"] != "heal" else f"heal {what} ({ev.get('reason', '')})"
            self._call("POST", "/api/annotations",
                       {"time": ms, "tags": tags, "text": f"{self.exp}-{self.run}: {label}"})


class Fault:
    """One started fault and how to undo it."""

    def __init__(self, name, targets, undo):
        self.name, self.targets, self.undo, self.healed = name, targets, undo, False


class Experiment:
    def __init__(self, exp, run, duration, out):
        self.exp, self.run, self.duration = exp, run, duration
        self.history = os.path.join(out, f"{exp}-{run}.history.jsonl")
        self.faults_path = os.path.join(out, f"{exp}-{run}.faults.jsonl")
        self.faults_file = None
        self.active = []
        self.end_at = None
        self.shards = ShardMap(SHARDS_FILE)
        self.grafana = Grafana(exp, run)

    # ---- logging -------------------------------------------------------
    def log(self, event):
        rec = {"type": "fault", **event, "mono_ns": time.monotonic_ns(), "wall": time.time()}
        self.faults_file.write(json.dumps(rec) + "\n")
        self.faults_file.flush()  # the file is useful even if the injector dies
        self.grafana.on_event(event, rec["wall"])

    # ---- time ----------------------------------------------------------
    def remaining(self):
        """Seconds until the healthy tail starts."""
        return self.end_at - time.monotonic()

    def sleep(self, seconds):
        """Sleep, but never into the healthy tail: raises TimeUp instead."""
        if seconds > self.remaining():
            time.sleep(max(0.0, self.remaining()))
            raise TimeUp()
        time.sleep(seconds)

    # ---- finding nodes -------------------------------------------------
    def _group_key(self, group):
        """Any key owned by group, to ask its nodes who leads."""
        i = 0
        while self.shards.group_of(f"probe-{i}") != group:
            i += 1
        return f"probe-{i}"

    def leader_of(self, group, exclude=(), timeout=15.0):
        """Name of group's current leader (e.g. "a2"), waiting up to timeout for one.

        Asks each running node a Get: the leader answers OK/NOT_FOUND, a follower
        NOT_LEADER with a hint. exclude skips nodes (e.g. a leader just killed).
        """
        key = self._group_key(group)
        nodes = [n for n in NODES if n[0] == group.lower() and n not in exclude]  # a1-a3 are A, b1-b3 are B
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for n in nodes:
                addr = host_port(n)
                if addr is None or state(n) != "running":
                    continue
                try:
                    with grpc.insecure_channel(addr) as ch:
                        resp = kv_pb2_grpc.KVStub(ch).Get(kv_pb2.GetRequest(key=key), timeout=1.0)
                except grpc.RpcError:
                    continue
                if resp.status in (kv_pb2.OK, kv_pb2.NOT_FOUND):
                    return n
            time.sleep(0.2)
        raise RuntimeError(f"no leader for group {group} within {timeout:.0f}s (excluding {list(exclude)})")

    def followers_of(self, group):
        leader = self.leader_of(group)
        return [n for n in NODES if n[0] == group.lower() and n != leader]

    def wait_new_leader(self, group, old, timeout=15.0):
        """Wait until group has a leader other than old; returns its name."""
        return self.leader_of(group, exclude=(old,), timeout=timeout)

    # ---- faults ---------------------------------------------------------
    def _start(self, name, targets, do, undo):
        do()
        f = Fault(name, list(targets), undo)
        self.active.append(f)
        self.log({"event": "start", "name": name, "targets": f.targets})
        print(f"fault start: {name} {f.targets}", flush=True)
        return f

    def heal(self, f, reason="schedule"):
        if f.healed:
            return
        f.undo()
        f.healed = True
        self.active.remove(f)
        self.log({"event": "heal", "name": f.name, "targets": f.targets, "reason": reason})
        print(f"fault heal: {f.name} {f.targets} ({reason})", flush=True)

    def kill(self, target):
        return self._start("kill", [target], lambda: docker("kill", target), lambda: docker("start", target))

    def pause(self, target):
        return self._start("pause", [target], lambda: docker("pause", target), lambda: docker("unpause", target))

    def disconnect(self, target):
        return self._start("disconnect", [target], lambda: docker("network", "disconnect", NETWORK, target),
                           lambda: docker("network", "connect", NETWORK, target))

    def netem(self, target, spec):
        """tc netem on the target's eth0, e.g. spec="delay 200ms 50ms" or "loss 10%"."""
        args = spec.split()
        return self._start(f"netem {spec}", [target],
                           lambda: docker("exec", target, "tc", "qdisc", "replace", "dev", "eth0", "root", "netem", *args),
                           lambda: docker("exec", target, "tc", "qdisc", "del", "dev", "eth0", "root"))

    def isolate(self, target, peers):
        """Drop traffic between target and each peer, on target's side (iptables, chain QKV).

        Peers' IPs are resolved now (D13). Heal flushes the chain.
        """
        ips = [ip_of(p) for p in peers]

        def do():
            docker("exec", target, "sh", "-c",
                   f"iptables -N {CHAIN} 2>/dev/null; "
                   f"iptables -C INPUT -j {CHAIN} 2>/dev/null || iptables -I INPUT -j {CHAIN}; "
                   f"iptables -C OUTPUT -j {CHAIN} 2>/dev/null || iptables -I OUTPUT -j {CHAIN}")
            for ip in ips:
                docker("exec", target, "iptables", "-A", CHAIN, "-s", ip, "-j", "DROP")
                docker("exec", target, "iptables", "-A", CHAIN, "-d", ip, "-j", "DROP")

        def undo():
            docker("exec", target, "iptables", "-F", CHAIN)

        return self._start("isolate", [target, *peers], do, undo)

    # ---- running --------------------------------------------------------
    def _wait_for_history(self):
        deadline = time.monotonic() + WAIT_FOR_HISTORY
        while not os.path.exists(self.history):
            if time.monotonic() > deadline:
                raise RuntimeError(f"harness never started: {self.history} did not appear")
            time.sleep(0.2)

    def execute(self, schedule):
        os.makedirs(os.path.dirname(self.faults_path), exist_ok=True)
        with open(self.faults_path, "w") as self.faults_file:
            print(f"injector {self.exp}-{self.run}: waiting for the harness ({self.history})", flush=True)
            self._wait_for_history()
            self.end_at = time.monotonic() + self.duration - TAIL
            self.log({"event": "begin", "name": self.exp, "targets": []})
            status = 0
            try:
                schedule(self)
            except TimeUp:
                print("schedule reached the healthy tail; healing", flush=True)
            except Exception as e:
                print(f"schedule failed: {type(e).__name__}: {e}", flush=True)
                status = 1
            finally:
                for f in list(self.active):
                    try:
                        self.heal(f, reason="automatic: end of schedule")
                    except Exception as e:
                        print(f"heal of {f.name} {f.targets} failed: {e}", flush=True)
                        status = 1
                heal_all(log=self.log, reason="automatic: final sweep")
                self.log({"event": "end", "name": self.exp, "targets": []})
            return status

    @staticmethod
    def main(schedule):
        parser = argparse.ArgumentParser(description="chaos experiment (run by make chaos)")
        parser.add_argument("--exp", required=True)
        parser.add_argument("--run", required=True)
        parser.add_argument("--duration", type=float, required=True)
        parser.add_argument("--out", default="chaos/out")
        args = parser.parse_args()
        ex = Experiment(args.exp, args.run, args.duration, args.out)
        # Ctrl-C or `kill` (SIGTERM): turn into KeyboardInterrupt so the finally-heal runs.
        signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
        try:
            sys.exit(ex.execute(schedule))
        except KeyboardInterrupt:
            print("interrupted; healed", flush=True)
            sys.exit(130)


if __name__ == "__main__":
    # `make heal`: undo every fault by hand (e.g. after the injector was killed with -9).
    if sys.argv[1:] == ["heal"]:
        healed = heal_all(reason="make heal")
        print(f"{len(healed)} thing(s) healed" if healed else "nothing to heal")
    else:
        sys.exit("usage: python chaos/faults.py heal")
