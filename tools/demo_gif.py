"""Record the README's demo GIF: one kill_leader run in the console, start to finish.

    make demo-gif        (needs make up, and: make demo-gif-deps, once)

What it does:
  1. starts its own console on 127.0.0.1:8090 (current code, no clash with yours on 8080)
  2. opens it in headless Chromium at 1440x900 and screenshots the page every ~0.5 s:
     the healthy cluster, the Run click, the run, the verdict
  3. refuses the run unless it is LINEARIZABLE and within the kill_leader band (JOURNAL_MAX)
  4. times the frames: the leader change, the heal and the verdict at real speed, quiet parts
     sped up, so the ~60 s job becomes a 15-25 s GIF
  5. builds the GIF with gifski if installed, else ffmpeg (palettegen + paletteuse), ~1200 px wide

Only the page is captured: no browser frame, paths or terminal.
"""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request

from playwright.sync_api import sync_playwright

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT = 8090
BASE = f"http://127.0.0.1:{PORT}"
VIEW = {"width": 1440, "height": 900}
EXP = "kill_leader"
FRAME_EVERY = 0.5                       # seconds between screenshots
# Accept a run only within the band seen across linearizable kill_leader runs (journal: 5 unknown +
# 4 failed; 2026-12-30 runs: 4-8 unknown, 1-7 failed in A). Group B, the control, must be clean.
JOURNAL_MAX = {"A": {"failed": 7, "unknown": 8}, "B": {"failed": 0, "unknown": 0}}

# Playback speed per part of the run (1 = real time).
SPEED_SETUP = 8                         # building images, harness starting: nothing moves
SPEED_QUIET = 5.5                       # load running, nothing changing
SPEED_KEY = 1                           # the kill, the election, the heal, the rejoin, the verdict
HOLD_START, HOLD_END = 1.0, 2.0         # seconds on the first and last frame


def api(path, body=None, timeout=5):
    req = urllib.request.Request(BASE + path, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json", "X-QKV-Console": "1"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)


def start_console():
    if subprocess.run(["docker", "ps", "-q", "--filter", "name=qkv-harness-"], capture_output=True,
                      text=True).stdout.strip():
        sys.exit("a chaos run is already in progress (a qkv-harness container is running); try again after it")
    env = dict(os.environ, PYTHONPATH=os.path.join(ROOT, "chaos"))
    for k in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL", "MAKEOVERRIDES"):
        env.pop(k, None)
    proc = subprocess.Popen([sys.executable, os.path.join(ROOT, "chaos", "console.py"), "--port", str(PORT)],
                            cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    for _ in range(50):
        try:
            api("/api/experiments")
            return proc
        except OSError:
            time.sleep(0.2)
    proc.terminate()
    sys.exit(f"the console didn't start on {BASE}")


def leaders(cluster):
    out = {}
    for n in cluster["nodes"]:
        if n["reachable"] and n["state"] == "Leader":
            out[n["group"]] = n["id"]
    return out


def capture(page, frames_dir):
    """Screenshot the page every FRAME_EVERY s through one run. Returns (frames, job)."""
    frames = []

    def snap(note):
        path = os.path.join(frames_dir, f"{len(frames):04d}.png")
        page.screenshot(path=path)
        job = api("/api/job")["job"]
        frames.append({"path": path, "t": time.time(), "note": note, "job": job,
                       "cluster": api("/api/cluster")})
        return job

    page.goto(BASE + "/")
    page.wait_for_selector(".card .top")              # cluster cards drawn
    page.wait_for_function("document.querySelectorAll('.runBtn').length >= 8")
    time.sleep(1.2)
    c = api("/api/cluster")
    if any(not n["reachable"] for n in c["nodes"]) or set(leaders(c)) != {"A", "B"}:
        sys.exit("the cluster isn't healthy (every node up, a leader in A and B); run make heal or make up")
    print(f"healthy cluster, leaders {leaders(c)}", flush=True)
    snap("healthy")

    btn = page.locator(".exp", has_text=EXP).locator("button")
    btn.hover()
    time.sleep(0.3)
    snap("hover")
    btn.click()
    time.sleep(0.25)
    snap("clicked")

    deadline = time.time() + 240
    while time.time() < deadline:
        t0 = time.time()
        job = snap("run")
        if job and job["name"] == EXP and job["state"] != "running":
            break
        time.sleep(max(0, FRAME_EVERY - (time.time() - t0)))
    else:
        sys.exit("the run didn't finish in 4 minutes")
    time.sleep(1.0)                                   # let the verdict render
    job = snap("verdict")
    return frames, job


def check_run(job):
    counts = job["counts"]
    print(f"run {job['id']}: {job['state']}, verdict {job['verdict']}, counts {counts}", flush=True)
    if job["verdict"] != "linearizable":
        return f"the run ended {job['verdict']!r}, not linearizable"
    for g, lim in JOURNAL_MAX.items():
        for k, mx in lim.items():
            if counts.get(g, {}).get(k, 0) > mx:
                return f"group {g} had {counts[g][k]} {k}, more than the allowed {mx}"
    return None


def timeline(frames):
    """How long each frame is shown, in seconds of GIF time."""
    fault_start = heal = None
    for f in frames:
        for ev in (f["job"] or {}).get("faults", []):
            if ev["event"] == "start" and fault_start is None:
                fault_start = ev["wall"]
            if ev["event"] == "heal" and heal is None:
                heal = ev["wall"]
    # the new leader: the first frame after the kill whose cluster shows a different A leader
    first = leaders(frames[0]["cluster"]).get("A")
    elected = rejoined = None
    for f in frames:
        if fault_start and f["t"] > fault_start and elected is None:
            a = leaders(f["cluster"]).get("A")
            if a and a != first:
                elected = f["t"]
        if heal and f["t"] > heal and rejoined is None:
            n = next(n for n in f["cluster"]["nodes"] if n["id"] == first)
            if n["reachable"] and n["state"] == "Follower":
                rejoined = f["t"]
    key = []                                          # real-time windows
    if fault_start:
        key.append((fault_start - 1.5, (elected or fault_start + 4) + 2.0))
    if heal:
        key.append((heal - 1.0, (rejoined or heal + 3) + 1.5))
    loading = next((f["t"] for f in frames if f["job"] and f["job"].get("series")), None)

    out = []
    for i, f in enumerate(frames):
        nxt = frames[i + 1]["t"] if i + 1 < len(frames) else f["t"]
        real = max(nxt - f["t"], 0.05)
        if f["note"] in ("healthy",):
            out.append(HOLD_START)
            continue
        if f["note"] in ("hover", "clicked"):
            out.append(0.5)
            continue
        if f["note"] == "verdict" or (f["job"] and f["job"]["state"] != "running"):
            out.append(HOLD_END if f["note"] == "verdict" else real)
            continue
        if any(a <= f["t"] <= b for a, b in key):
            speed = SPEED_KEY
        elif loading is None or f["t"] < loading:
            speed = SPEED_SETUP
        else:
            speed = SPEED_QUIET
        out.append(real / speed)
    marks = {"kill": fault_start, "new leader": elected, "heal": heal, "rejoined": rejoined}
    return out, {k: (round(v - frames[0]["t"], 1) if v else None) for k, v in marks.items()}


def build_gif(frames, durations, out, width, fps):
    tmp = tempfile.mkdtemp(prefix="qkv-gif-")
    try:
        if shutil.which("gifski"):
            # gifski takes frames at a fixed rate: repeat each frame for its duration
            seq, k = [], 0
            for f, d in zip(frames, durations):
                for _ in range(max(1, round(d * fps))):
                    dst = os.path.join(tmp, f"{k:05d}.png")
                    os.link(f["path"], dst)
                    seq.append(dst)
                    k += 1
            subprocess.run(["gifski", "--fps", str(fps), "--width", str(width), "--quality", "80",
                            "-o", out, *seq], check=True)
            return "gifski"
        concat = os.path.join(tmp, "frames.txt")
        with open(concat, "w") as fh:
            for f, d in zip(frames, durations):
                fh.write(f"file '{f['path']}'\nduration {d:.3f}\n")
            fh.write(f"file '{frames[-1]['path']}'\n")   # the concat demuxer drops the last duration otherwise
        vf = (f"fps={fps},scale={width}:-1:flags=lanczos,split[a][b];"
              "[a]palettegen=max_colors=128:stats_mode=diff[p];"
              "[b][p]paletteuse=dither=bayer:bayer_scale=4:diff_mode=rectangle")
        subprocess.run(["ffmpeg", "-loglevel", "error", "-y", "-f", "concat", "-safe", "0", "-i", concat,
                        "-vf", vf, "-t", f"{sum(durations):.2f}", "-loop", "0", out], check=True)
        return "ffmpeg"
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--out", default=os.path.join(ROOT, "assets", "quorumkv-demo.gif"))
    p.add_argument("--width", type=int, default=1200)
    p.add_argument("--fps", type=int, default=12)
    p.add_argument("--keep-frames", help="also copy the raw screenshots to this directory")
    args = p.parse_args()

    console = start_console()
    frames_dir = tempfile.mkdtemp(prefix="qkv-frames-")
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch()
            page = browser.new_page(viewport=VIEW, device_scale_factor=1)
            frames, job = capture(page, frames_dir)
            browser.close()
        why = check_run(job)
        if why:
            sys.exit(f"not using this run: {why}")
        durations, marks = timeline(frames)
        print(f"{len(frames)} frames over {frames[-1]['t'] - frames[0]['t']:.0f} s; events at {marks}", flush=True)
        tmp_out = args.out + ".tmp.gif"
        tool = build_gif(frames, durations, tmp_out, args.width, args.fps)
        os.replace(tmp_out, args.out)
        size = os.path.getsize(args.out)
        probe = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                                "-of", "default=nw=1:nk=1", args.out], capture_output=True, text=True).stdout.strip()
        length = float(probe) if probe else sum(durations)
        print(f"{args.out}: {size / 1e6:.1f} MB, {length:.1f} s, {args.width} px wide, "
              f"{args.fps} fps (built with {tool})")
        if args.keep_frames:
            shutil.copytree(frames_dir, args.keep_frames, dirs_exist_ok=True)
    finally:
        shutil.rmtree(frames_dir, ignore_errors=True)
        console.send_signal(signal.SIGTERM)           # the console heals first if a run is still going
        try:
            console.wait(60)
        except subprocess.TimeoutExpired:
            console.kill()


if __name__ == "__main__":
    main()
