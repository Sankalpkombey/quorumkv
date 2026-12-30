"""quorumkv console: run and watch the chaos experiments from a browser (D25).

    make up && make console      # then open http://127.0.0.1:8080

It runs on the host, because experiments use the Docker CLI (D13, D19). No container ever
gets the Docker socket. The page can only choose from fixed actions:
  - run one of the 8 Phase 6 experiments: the same `make chaos EXP=<name> RUN=<id>` you
    would type, with live lines from its output and live counts from its history file;
  - the Phase 7 stale-read demo: `make up-unsafe`, chaos/experiments/stale_read.py, the
    checker, then always `make heal` and `make up` (safe reads again), even on failure;
  - stop the current run (SIGTERM: the injector heals what it broke), and `make heal`;
  - Put / Get / Delete through the routers.
Nothing from the page is ever passed to a shell: experiment names come from a fixed list,
and keys and values only go into gRPC requests. One job runs at a time, every job ends
with `make heal`, and nothing here deletes volumes.

Live updates are polled (D25): the page asks for /api/cluster and /api/job?since=N about
once a second, and gets only the lines after N. The node cards come from Admin.Status on
each node's host port.
"""

import concurrent.futures
import http.server
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import threading
import time

import grpc

from faults import NODES, ROUTERS, SHARDS_FILE
from kvpb import admin_pb2, admin_pb2_grpc, kv_pb2, kv_pb2_grpc
from quorum import ShardMap, classify

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OUT = os.path.join(ROOT, "chaos", "out")
PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "console.html")
PYTHON = sys.executable

ADDR, PORT = "127.0.0.1", 8080
ALLOWED_HOSTS = {f"127.0.0.1:{PORT}", f"localhost:{PORT}"}
GRAFANA = "http://127.0.0.1:3000/d/quorumkv"
DURATION = 40                  # seconds per experiment, as in the chaos journal
STALE_SETTLE = 30              # seconds between restarting group A and the first stale-read attempt
STALE_ATTEMPTS = 10            # stale-read attempts before giving up (the script stops at the first hit)
API = 3                        # bump when the JSON the page reads changes; the page warns on a mismatch
STATUS_TIMEOUT = 0.5           # per Admin.Status call; a paused node shows as unreachable
KV_TIMEOUT = 3.0
MAX_BODY = 4096
MAX_LINES = 5000               # per job; older lines are dropped from memory, not from disk

# Host ports from deploy/compose.yml (published on 127.0.0.1 only).
NODE_PORTS = {"a1": 50051, "a2": 50052, "a3": 50053, "b1": 50061, "b2": 50062, "b3": 50063}
ROUTER_PORTS = {"r1": 50071, "r2": 50072}

# The only experiments the page can start. Prediction and result are from docs/chaos-journal.md.
EXPERIMENTS = {
    "kill_leader": ("kill A's leader for 10 s",
                    "docker kill group A's leader for 10 s, then start it again.",
                    "New leader in ~2 s. 0-5 unknown writes and 0-3 failed gets, all in flight at the kill. B: 0 errors.",
                    "5 unknown + 4 failed, all started at the kill; 2.4 s gap; no violations."),
    "kill_follower": ("kill an A follower for 10 s",
                      "docker kill one group A follower for 10 s.",
                      "No election: the leader keeps a majority. 0 unknown, 0 failed in both groups.",
                      "0 non-ok; longest gap 0.27 s; leader unchanged."),
    "kill_two": ("kill 2 of 3 A nodes for 10 s",
                 "Kill group A's leader and a follower for 10 s.",
                 "No majority, so A stops: ~30-40 non-ok A ops. B: no errors, but slows (one harness drives both groups).",
                 "19 unknown + 21 failed; 12.2 s gap; none of the unknown writes landed."),
    "pause_leader": ("pause A's leader for 5 s",
                     "docker pause group A's leader for 5 s.",
                     "Election in ~2 s; 3-10 unknown writes. The old leader steps down on waking and serves no stale read.",
                     "0 non-ok (the router skips the hung node after one 1 s timeout); 1.8 s gap."),
    "disconnect_leader": ("cut A's leader off for 10 s",
                          "Disconnect group A's leader from the network for 10 s.",
                          "It steps down by itself; the others elect a leader in ~2 s; a few unknown writes early on.",
                          "0 non-ok; 1.9 s gap; reconnecting caused no election."),
    "netem_delay": ("200 ms delay on A's leader for 15 s",
                    "Add 200 ms ± 50 ms delay to group A leader's traffic for 15 s.",
                    "No election. A latency rises to ~400-500 ms, still inside the deadlines: 0 unknown, 0 failed.",
                    "0 non-ok; A put p50 464 ms."),
    "netem_loss": ("10% packet loss on A's leader for 15 s",
                   "Drop 10% of group A leader's packets for 15 s.",
                   "No election. A's p99 rises to several hundred ms; 0-3 unknown A writes.",
                   "6 non-ok in one burst; p99 ~225 ms; no election."),
    "kill_router": ("kill router r1 for 10 s",
                    "docker kill router r1 for 10 s.",
                    "2-5 non-ok ops in both groups at the kill, then clients switch to r2.",
                    "4 unknown + 2 failed; 2 of the 4 unknown writes had landed."),
}
STALE_DESC = ("Restart group A with --unsafe-reads, pause its leader, write a newer value through the "
              "new leader, and read from the old one. The checker must catch the stale read. "
              "Safe reads are always restored afterwards.")

# Docker build and Compose progress lines: not useful in the page.
NOISE = re.compile(r"^\s*(make\[\d+\]: (Entering|Leaving) directory|#\d+ |=> |\[\+\]|Container |Network |Volume |.*\b(Creating|Created|Starting|Started|"
                   r"Recreate|Recreated|Running|Built|Building|Waiting|Healthy|Pulling)\b\s*$)")

# Child commands run as if typed in a fresh shell: when the console itself was started by make,
# make's variables (MAKEFLAGS carries command-line ones like CONSOLE_PORT) would reach them.
CLEAN_ENV = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL", "MAKEOVERRIDES")}

SHARDS = ShardMap(SHARDS_FILE)
GROUP_OF_NODE = {n: g for g, nodes in json.load(open(SHARDS_FILE))["groups"].items() for n in nodes}

# Reconnect quickly after a restart; gRPC's default backoff can wait up to 2 minutes.
CHANNEL_OPTS = [("grpc.initial_reconnect_backoff_ms", 300), ("grpc.min_reconnect_backoff_ms", 300),
                ("grpc.max_reconnect_backoff_ms", 1000)]


FAULT_WORDS = {  # fault name -> (start, heal); {t} is the target list
    "kill": ("killed {t}", "started {t} again"),
    "pause": ("paused {t}", "unpaused {t}"),
    "disconnect": ("cut {t} off the network", "reconnected {t}"),
    "isolate": ("isolated {t} from its peers", "removed {t}'s isolation"),
}


def fault_text(ev):
    """A faults-file event in plain words, or None for events the page doesn't list."""
    name, targets = ev.get("name") or "", ", ".join(ev.get("targets") or [])
    kind = ev.get("event")
    if kind in ("start", "heal"):
        if name.startswith("netem "):
            spec = name[len("netem "):].replace("delay ", "delay ").replace("ms ", "ms ± ")
            return f"added {spec} on {targets}" if kind == "start" else f"removed {spec} on {targets}"
        start, heal = FAULT_WORDS.get(name, (f"{name} on {{t}}", f"healed {name} on {{t}}"))
        return (start if kind == "start" else heal).format(t=targets)
    if kind == "note":
        return name
    return None


def verdict_of(exit_code):
    """The checker's exit code as a verdict (checker/main.go): 0 linearizable, 1 a violation
    on at least one key, anything else (2 bad input, 3 timed out, None: never ran) no verdict."""
    return {0: "linearizable", 1: "violation"}.get(exit_code, "no verdict")


def stale_reads_in(lines):
    """Stale reads caught by stale_read.py, summed over its "attempt N: ... stale reads: K" notes."""
    return sum(int(m.group(1)) for line in lines for m in [re.search(r"stale reads: (\d+)$", line)] if m)


def checker_exit_for(lines, exp, run):
    """The checker's exit code for this run only, from make chaos's line
    "chaos <exp>-<run>: checker exit N: ...". None if that line never appeared."""
    pat = re.compile(rf"^chaos {re.escape(exp)}-{re.escape(run)}: checker exit (\d+)\b")
    for line in reversed(lines):
        m = pat.match(line)
        if m:
            return int(m.group(1))
    return None


# ---------------------------------------------------------------- cluster view

class Cluster:
    """Polls every node's Admin.Status and the routers once a second, in the background,
    so any number of page polls cost no extra RPCs."""

    def __init__(self):
        self.channels = {n: grpc.insecure_channel(f"127.0.0.1:{p}", options=CHANNEL_OPTS)
                         for n, p in {**NODE_PORTS, **ROUTER_PORTS}.items()}
        self.admin = {n: admin_pb2_grpc.AdminStub(self.channels[n]) for n in NODE_PORTS}
        self.pool = concurrent.futures.ThreadPoolExecutor(len(self.channels))
        self.lock = threading.Lock()
        self.snapshot = {"nodes": [], "routers": [], "at": 0}
        self.leaders = {}  # group -> (leader id, term), or None while it has none
        self.events = []   # leader changes: {"wall", "group", "text"}; the last 500

    def _note_leaders(self, nodes, now):
        for g in sorted({n["group"] for n in nodes}):
            claims = [n for n in nodes if n["group"] == g and n["reachable"] and n.get("state") == "Leader"]
            cur = max(claims, key=lambda n: n["term"]) if claims else None
            new = (cur["id"], cur["term"]) if cur else None
            if g in self.leaders and new != self.leaders[g]:
                if new and (self.leaders[g] or (None,))[0] == new[0]:
                    text = None  # same leader, higher term: not news on its own
                elif new:
                    text = f"{new[0]} elected leader of {g}, term {new[1]}"
                else:
                    text = f"group {g} has no leader"
                if text:
                    self.events.append({"wall": now, "group": g, "text": text})
                    del self.events[:-500]
            self.leaders[g] = new

    def _node(self, n):
        card = {"id": n, "group": GROUP_OF_NODE[n], "reachable": False}
        try:
            s = self.admin[n].Status(admin_pb2.StatusRequest(), timeout=STATUS_TIMEOUT)
            card.update(reachable=True, state=s.state, term=s.term, commit=s.commit_index,
                        applied=s.applied_index, last=s.last_index, leader=s.leader_id, ready=s.read_ready)
        except grpc.RpcError as e:
            card["error"] = e.code().name  # UNAVAILABLE: down or not started; DEADLINE_EXCEEDED: paused
        return card

    def _router(self, r):
        try:
            grpc.channel_ready_future(self.channels[r]).result(timeout=STATUS_TIMEOUT)
            return {"id": r, "reachable": True}
        except grpc.FutureTimeoutError:
            return {"id": r, "reachable": False}

    def poll_forever(self, stop):
        while not stop.is_set():
            nodes = list(self.pool.map(self._node, NODE_PORTS))
            routers = list(self.pool.map(self._router, ROUTER_PORTS))
            now = time.time()
            with self.lock:
                self.snapshot = {"nodes": nodes, "routers": routers, "at": now}
                self._note_leaders(nodes, now)
            stop.wait(1.0)

    def get(self):
        with self.lock:
            return self.snapshot

    def leader_events(self, lo, hi):
        with self.lock:
            return [e for e in self.events if lo <= e["wall"] <= hi]

    def ready_leader(self, group):
        """The node of `group` that is leader and read-ready, or None."""
        for c in self.get()["nodes"]:
            if c["group"] == group and c.get("state") == "Leader" and c.get("ready"):
                return c["id"]
        return None


# ---------------------------------------------------------------- jobs

class Job:
    """One run: its output lines, live counts, fault events and verdict."""

    def __init__(self, kind, name):
        self.id = secrets.token_hex(4)  # also the run id: lowercase hex, as make chaos requires
        self.kind, self.name = kind, name
        self.state = "running"          # running, passed, failed, error, stopped
        self.result = "error"           # what state becomes, set only once cleanup has finished
        self.lines, self.dropped = [], 0
        self.started, self.ended = time.time(), None
        self.counts = {g: {"ok": 0, "failed": 0, "unknown": 0} for g in SHARDS.groups}
        self.faults = []
        self.verdict = None             # None while running, then "linearizable", "violation" or "no verdict";
                                        # the stale-read demo uses "not triggered" for a clean history
        self.stale = None               # stale-read demo: stale reads caught, from the script's notes
        self.summary = ""
        self.first_wall = self.last_wall = None
        self.t0 = None                  # the run's t = 0: the injector's "begin", else the first op
        self.series = {}                # second since t0 -> {group: [ok, not ok]}
        self.proc = None
        self.stopping = threading.Event()
        self.lock = threading.Lock()

    def say(self, line):
        line = line.rstrip("\r\n").split("\r")[-1]
        if not line.strip() or NOISE.match(line):
            return
        with self.lock:
            self.lines.append(line)
            if len(self.lines) > MAX_LINES:
                del self.lines[:1000]
                self.dropped += 1000

    def view(self, since, cluster):
        with self.lock:
            start = max(since - self.dropped, 0)
            t0 = self.t0 or self.started
            end = self.ended or time.time()
            # Up to the last whole second while running (the current one is still filling up), so
            # seconds in which nothing completed show as 0 instead of being cut off; after the
            # run, up to the last op.
            if self.first_wall is None:
                last = 0
            elif self.ended:
                last = int(self.last_wall - t0) + 1
            else:
                last = int(time.time() - t0)
            empty = {g: [0, 0] for g in SHARDS.groups}
            series = [{"t": sec, **{g: v[0] for g, v in self.series.get(sec, empty).items()},
                       "bad": sum(v[1] for v in self.series.get(sec, empty).values())}
                      for sec in range(0, max(last, 0))]
            events = []
            for f in self.faults:
                text = fault_text(f) if (f["event"] != "note" or self.kind == "stale") else None
                if text and f.get("wall"):
                    events.append({"t": f["wall"] - t0, "text": text, "kind": f["event"]})
            for e in cluster.leader_events(self.started, end):
                events.append({"t": e["wall"] - t0, "text": e["text"], "kind": "leader"})
            events.sort(key=lambda e: e["t"])
            windows, open_ = [], {}
            for f in self.faults:  # shaded spans on the chart: start to heal, per fault
                key = (f["name"], tuple(f.get("targets") or []))
                if f["event"] == "start":
                    open_[key] = f["wall"] - t0
                elif f["event"] == "heal" and key in open_:
                    windows.append({"from": open_.pop(key), "to": f["wall"] - t0, "name": fault_text(f)})
            for key, frm in open_.items():
                windows.append({"from": frm, "to": None, "name": key[0]})
            return {
                "id": self.id, "kind": self.kind, "name": self.name, "state": self.state,
                "started": self.started, "ended": self.ended, "duration": DURATION,
                "elapsed": end - t0, "lines": self.lines[start:], "next": self.dropped + len(self.lines),
                "counts": self.counts, "faults": self.faults, "verdict": self.verdict, "stale": self.stale,
                "summary": self.summary, "grafana": self.grafana(),
                "series": series, "events": events, "windows": windows,
            }

    def grafana(self):
        """Dashboard link for this run's exact time range, with 10 s either side."""
        lo = self.first_wall or self.started
        hi = self.last_wall or self.ended or time.time()
        return f"{GRAFANA}?from={int((lo - 10) * 1000)}&to={int((hi + 10) * 1000)}"

    # --- subprocesses

    def run(self, args, env=None, cleanup=False):
        """Run a fixed command (a list, never a shell string), streaming its output.
        Returns its exit code, or None if the job was stopped before it started.
        cleanup=True (make heal, make up) runs even after a stop, and stop() never kills it."""
        if self.stopping.is_set() and not cleanup:
            return None
        self.say("$ " + " ".join(args))
        p = subprocess.Popen(args, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                             text=True, bufsize=1, start_new_session=True,  # own process group, for stop()
                             env={**CLEAN_ENV, **(env or {})})
        self.proc = None if cleanup else p
        for line in p.stdout:
            self.say(line)
        code = p.wait()
        self.proc = None
        return code

    def stop(self):
        """SIGTERM the running command's whole process group. The injector's handler heals
        what it broke; the job's own cleanup (make heal, make up) still runs afterwards."""
        self.stopping.set()
        p = self.proc
        if p and p.poll() is None:
            self.say("stop requested: sending SIGTERM")
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        if self.kind == "chaos":
            # SIGTERM stops `docker compose run`, not the container it started, which would keep
            # sending load. make chaos names it qkv-harness-<run>, so stop exactly that one.
            subprocess.run(["docker", "stop", "-t", "2", f"qkv-harness-{self.id}"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    # --- live counts from the files the run writes

    def tail(self, history_path, faults_path, stop):
        offsets = {history_path: 0, faults_path: 0}
        rest = {history_path: "", faults_path: ""}

        def read_new(path):
            try:
                with open(path) as f:
                    f.seek(offsets[path])
                    data = f.read()
                    offsets[path] = f.tell()
            except FileNotFoundError:
                return []
            data = rest[path] + data
            lines = data.split("\n")
            rest[path] = lines.pop()  # an incomplete last line waits for the next read
            recs = []
            for l in lines:
                try:
                    recs.append(json.loads(l))
                except json.JSONDecodeError:
                    pass  # not ours to judge; the checker reads the file itself
            return recs

        while True:
            done = stop.is_set()
            for rec in read_new(history_path):
                if rec.get("type") != "op" or rec.get("outcome") not in ("ok", "failed", "unknown"):
                    continue
                g = SHARDS.group_of(rec["key"])
                with self.lock:
                    self.counts[g][rec["outcome"]] += 1
                    w = rec.get("wall")
                    if w:
                        self.first_wall = min(self.first_wall or w, w)
                        self.last_wall = max(self.last_wall or w, w)
                        if self.t0 is None:
                            self.t0 = w
                        sec = int(w - self.t0)
                        if sec >= 0:
                            b = self.series.setdefault(sec, {x: [0, 0] for x in SHARDS.groups})
                            b[g][0 if rec["outcome"] == "ok" else 1] += 1
            for ev in read_new(faults_path):
                with self.lock:
                    self.faults.append({k: ev.get(k) for k in ("event", "name", "targets", "wall", "reason")})
                    if ev.get("event") == "begin" and ev.get("wall"):
                        # the injector's t = 0, which the journal's times use; ops already counted
                        # before it are shifted to match
                        shift = int((self.t0 or ev["wall"]) - ev["wall"])
                        self.t0 = ev["wall"]
                        if shift:
                            self.series = {k + shift: v for k, v in self.series.items() if k + shift >= 0}
            if done:
                return
            stop.wait(0.5)


class Jobs:
    """At most one job at a time; keeps the current job and a short list of finished ones."""

    def __init__(self, cluster):
        self.cluster = cluster
        self.lock = threading.Lock()
        self.current = None
        self.thread = None
        self.recent = []   # finished jobs, newest first; the last 5 (Job objects, so they can be opened)

    def start(self, kind, name):
        with self.lock:
            if self.current and self.current.state == "running":
                return None, f"{self.current.name} is still running"
            job = Job(kind, name)
            self.current = job
            target = {"chaos": self._chaos, "stale": self._stale, "heal": self._heal}[kind]
            self.thread = threading.Thread(target=self._wrap, args=(target, job), name=f"job-{job.id}")
            self.thread.start()
            return job, None

    def _wrap(self, target, job):
        # The job counts as running until target has returned, cleanup (make heal, make up)
        # included, so no new job can start while the cluster is still being restored.
        try:
            target(job)
        except Exception as e:  # report it in the page; cleanup already ran in target's finally
            job.say(f"console error: {type(e).__name__}: {e}")
            job.result = "error"
        finally:
            job.ended = time.time()
            if job.stopping.is_set() and job.result != "error":
                job.result = "stopped"
            with self.lock:
                job.state = job.result
                self.recent.insert(0, job)
                del self.recent[5:]

    def _heal(self, job):
        code = job.run(["make", "heal"])
        job.result = "passed" if code == 0 else "failed"
        job.summary = "everything healed" if code == 0 else f"make heal exited {code}"

    def _chaos(self, job):
        exp = job.name
        history = os.path.join(OUT, f"{exp}-{job.id}.history.jsonl")
        faults = os.path.join(OUT, f"{exp}-{job.id}.faults.jsonl")
        done = threading.Event()
        tailer = threading.Thread(target=job.tail, args=(history, faults, done))
        tailer.start()
        try:
            code = job.run(["make", "chaos", f"EXP={exp}", f"DURATION={DURATION}", f"RUN={job.id}"])
            with job.lock:
                checker = checker_exit_for(job.lines, exp, job.id)
            job.verdict = verdict_of(checker)
            job.result = "passed" if code == 0 else "failed"
            c = job.counts
            job.summary = (f"{job.verdict}; " +
                           "; ".join(f"{g}: {v['ok']} ok, {v['failed']} failed, {v['unknown']} unknown"
                                     for g, v in c.items()))
        finally:
            done.set()
            tailer.join()
            self._always_heal(job)

    def _stale(self, job):
        out = os.path.join(OUT, f"stale-read-{job.id}.jsonl")
        done = threading.Event()
        tailer = threading.Thread(target=job.tail, args=(out, out.removesuffix(".jsonl") + ".faults.jsonl", done))
        tailer.start()
        try:
            job.say("1/4 restarting group A (only a1-a3) with --unsafe-reads (reads skip VerifyLeader)")
            code = job.run(["make", "up-unsafe"])
            if code is None:
                return
            if code != 0:
                raise RuntimeError("make up-unsafe failed")
            if not self._check_unsafe(job, "1"):
                raise RuntimeError("group A is not running with QKV_UNSAFE_READS=1")
            self._wait_ready(job, "A")
            # Freshly started nodes almost always win the wake-up race against the queued reads
            # (0 of 13 attempts within 30 s of a restart, 5 of 6 later; chaos journal 2026-12-30),
            # so let them settle first. Each attempt's steps and timing are Phase 7's, unchanged.
            job.say(f"waiting {STALE_SETTLE} s for the restarted nodes to settle")
            if job.stopping.wait(STALE_SETTLE):
                return
            job.say("2/4 running the Phase 7 scenario")
            job.run([PYTHON, "chaos/experiments/stale_read.py", "--out", out, "--attempts", str(STALE_ATTEMPTS)],
                    env={"PYTHONPATH": "chaos"})
            if job.stopping.is_set():
                return
            with job.lock:
                job.stale = stale_reads_in(job.lines)
            job.say("3/4 checking the history with Porcupine")
            # built, then run: `go run` would turn every non-zero exit into 1
            code = job.run(["go", "build", "-o", "bin/checker", "./checker"])
            if code == 0:
                code = job.run(["bin/checker", out])
            else:
                code = None
            job.verdict = verdict_of(code)
            if code == 1:
                job.result, job.summary = "passed", (f"expected: the checker caught {job.stale} stale "
                                                     f"read{'s' if job.stale != 1 else ''} (not linearizable)")
            elif code == 0:
                job.verdict = "not triggered"
                job.result, job.summary = "failed", (f"no stale read in {STALE_ATTEMPTS} attempts: the old leader "
                                                     "stepped down before answering; run it again")
            else:
                job.result, job.summary = "failed", f"checker exited {code}"
        finally:
            done.set()
            tailer.join()
            job.say("4/4 restoring safe reads: make heal, then make up-safe-a (only a1-a3)")
            self._always_heal(job)
            if job.run(["make", "up-safe-a"], cleanup=True) != 0 or not self._check_unsafe(job, "0"):
                job.say("!!! group A may still have unsafe reads. Run `make up-safe-a` yourself.")
                job.result = "error"
            else:
                self._wait_ready(job, "A")
                job.say("safe reads restored")

    def _check_unsafe(self, job, want):
        """Log QKV_UNSAFE_READS on a1-a3, and say whether all three are set to want."""
        ok = True
        for n in ("a1", "a2", "a3"):
            r = subprocess.run(["docker", "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", n],
                               capture_output=True, text=True, timeout=10)
            val = next((l.split("=", 1)[1] for l in r.stdout.splitlines() if l.startswith("QKV_UNSAFE_READS=")), "?")
            job.say(f"{n}: QKV_UNSAFE_READS={val}")
            ok = ok and val == want
        return ok

    def _always_heal(self, job):
        job.run(["make", "heal"], cleanup=True)

    def _wait_ready(self, job, group, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            leader = self.cluster.ready_leader(group)
            if leader:
                job.say(f"group {group}: {leader} is leader and read-ready")
                return
            time.sleep(1)
        job.say(f"group {group}: no read-ready leader after {timeout} s")

    def find(self, job_id):
        with self.lock:
            for j in [self.current, *self.recent]:
                if j and j.id == job_id:
                    return j
        return None

    def recent_view(self):
        with self.lock:
            jobs = list(self.recent)
        return [{"id": j.id, "name": j.name, "kind": j.kind, "state": j.state, "verdict": j.verdict, "stale": j.stale,
                 "counts": j.counts, "grafana": j.grafana(), "started": j.started, "ended": j.ended,
                 "took": (j.ended or j.started) - j.started} for j in jobs]

    def stop_and_wait(self, timeout=180):
        with self.lock:
            job, t = self.current, self.thread
        if job and t and t.is_alive():
            job.stop()
            t.join(timeout)


# ---------------------------------------------------------------- KV panel

class KV:
    """Put / Get / Delete through the routers, as one client with its own client_id."""

    def __init__(self):
        self.client = "console-" + secrets.token_hex(4)
        self.seq = 0
        self.lock = threading.Lock()
        self.stubs = [kv_pb2_grpc.KVStub(grpc.insecure_channel(f"127.0.0.1:{p}", options=CHANNEL_OPTS))
                      for p in ROUTER_PORTS.values()]

    def call(self, op, key, value):
        if op not in ("put", "get", "delete"):
            return {"error": "op must be put, get or delete"}
        if not key or len(key) > 256 or len(value) > 4096:
            return {"error": "key must be 1-256 characters, value at most 4096"}
        header = None
        if op != "get":
            with self.lock:
                self.seq += 1
                header = kv_pb2.WriteHeader(client_id=self.client, seq=self.seq)
        resp = err = None
        for stub in self.stubs:  # the other router after a transport error, same seq (D17)
            try:
                if op == "get":
                    resp = stub.Get(kv_pb2.GetRequest(key=key), timeout=KV_TIMEOUT)
                elif op == "put":
                    resp = stub.Put(kv_pb2.PutRequest(header=header, key=key, value=value), timeout=KV_TIMEOUT)
                else:
                    resp = stub.Delete(kv_pb2.DeleteRequest(header=header, key=key), timeout=KV_TIMEOUT)
                err = None
                break
            except grpc.RpcError as e:
                err = e
        res = {"op": op, "key": key, "group": SHARDS.group_of(key)}
        if err is not None:
            res["status"] = err.code().name
        else:
            res["status"] = kv_pb2.Status.Name(resp.status)
            if op == "get" and resp.status == kv_pb2.OK:
                res["value"] = resp.value
        if op != "get":
            res["outcome"] = classify(resp=resp, err=err)[0]  # ok / failed / unknown, as in D17
            res["seq"] = header.seq
        return res


# ---------------------------------------------------------------- HTTP

class Handler(http.server.BaseHTTPRequestHandler):
    server_version = "quorumkv-console"

    def log_message(self, fmt, *args):  # quiet: the page polls every second
        pass

    def _send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(data)

    def _host_ok(self):
        # Rejects DNS rebinding: a page on another domain that resolves to 127.0.0.1.
        return self.headers.get("Host") in ALLOWED_HOSTS

    def do_GET(self):
        if not self._host_ok():
            return self._send(403, {"error": "bad Host header"})
        path, _, query = self.path.partition("?")
        app = self.server.app
        if path == "/":
            with open(PAGE, "rb") as f:
                return self._send(200, f.read(), "text/html; charset=utf-8")
        if path == "/api/hold":
            # Only for headless screenshots (firefox --screenshot fires at the load event): the
            # page adds this image while it parses when the URL has ?shot, so load waits for it.
            time.sleep(2.5)
            return self._send(200, b"GIF89a\x01\x00\x01\x00\x00\x00\x00;", "image/gif")
        if path == "/api/cluster":
            return self._send(200, app["cluster"].get())
        if path == "/api/experiments":
            return self._send(200, {
                "experiments": [{"name": n, "fault": f, "desc": d, "prediction": p, "result": r}
                                for n, (f, d, p, r) in EXPERIMENTS.items()],
                "stale": STALE_DESC, "duration": DURATION, "api": API})
        if path == "/api/job":
            # ?since=N[&id=<8 hex>]: the current job (or the finished one with that id), lines after N
            m = re.fullmatch(r"since=(\d+)(?:&id=([0-9a-f]{8}))?", query)
            since = int(m.group(1)) if m else 0
            jobs = app["jobs"]
            job = jobs.find(m.group(2)) if m and m.group(2) else jobs.current
            return self._send(200, {"job": job.view(since, app["cluster"]) if job else None,
                                    "current": jobs.current.id if jobs.current else None,
                                    "recent": jobs.recent_view()})
        return self._send(404, {"error": "not found"})

    def do_POST(self):
        # Cross-site requests can't set a custom header without a CORS preflight, which this
        # server never approves, so another website can't start a run in your browser.
        if (not self._host_ok() or self.headers.get("X-QKV-Console") != "1"
                or not self.headers.get("Content-Type", "").startswith("application/json")):
            return self._send(403, {"error": "forbidden"})
        n = int(self.headers.get("Content-Length") or 0)
        if n > MAX_BODY:
            return self._send(413, {"error": "body too large"})
        try:
            body = json.loads(self.rfile.read(n) or b"{}")
        except json.JSONDecodeError:
            return self._send(400, {"error": "bad JSON"})
        if not isinstance(body, dict):
            return self._send(400, {"error": "bad JSON"})
        app, path = self.server.app, self.path
        jobs = app["jobs"]

        if path == "/api/run":
            name = body.get("exp")
            if name not in EXPERIMENTS:
                return self._send(400, {"error": "unknown experiment"})
            job, err = jobs.start("chaos", name)
        elif path == "/api/stale-read":
            job, err = jobs.start("stale", "stale_read")
        elif path == "/api/heal":
            job, err = jobs.start("heal", "heal")
        elif path == "/api/stop":
            if jobs.current and jobs.current.state == "running":
                jobs.current.stop()
                return self._send(200, {"stopping": jobs.current.id})
            return self._send(409, {"error": "nothing is running"})
        elif path == "/api/kv":
            res = app["kv"].call(str(body.get("op", "")), str(body.get("key", "")), str(body.get("value", "")))
            return self._send(400 if "error" in res else 200, res)
        else:
            return self._send(404, {"error": "not found"})
        if err:
            return self._send(409, {"error": err})
        return self._send(200, {"started": job.id})


def main():
    global PORT, ALLOWED_HOSTS
    import argparse
    ap = argparse.ArgumentParser(description="quorumkv browser console (D25)")
    ap.add_argument("--port", type=int, default=PORT, help="port on 127.0.0.1 (default 8080)")
    PORT = ap.parse_args().port
    ALLOWED_HOSTS = {f"127.0.0.1:{PORT}", f"localhost:{PORT}"}
    stop = threading.Event()
    cluster = Cluster()
    threading.Thread(target=cluster.poll_forever, args=(stop,), daemon=True).start()
    jobs = Jobs(cluster)
    server = http.server.ThreadingHTTPServer((ADDR, PORT), Handler)
    server.daemon_threads = True
    server.app = {"cluster": cluster, "jobs": jobs, "kv": KV()}

    def on_term(*_):
        raise KeyboardInterrupt
    # Both set explicitly: a process started in the background inherits SIGINT as ignored.
    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)

    print(f"quorumkv console on http://{ADDR}:{PORT}  (Ctrl-C stops; a running job is stopped and healed first)",
          flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopping: waiting for the current job to stop and heal...", flush=True)
        jobs.stop_and_wait()
    finally:
        stop.set()
        server.server_close()


if __name__ == "__main__":
    main()
