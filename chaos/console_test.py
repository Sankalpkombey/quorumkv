"""Tests for the console's verdict (D25): it must come from the checker's result for this
run only, and show a violation or a missing verdict as such, never as linearizable.

    make test        (or: PYTHONPATH=chaos chaos/.venv/bin/python -m unittest chaos/console_test.py)

The three verdict cases run the real checker on the committed fixtures.
"""

import os
import subprocess
import unittest

import time

from console import ROOT, Cluster, Job, Jobs, checker_exit_for, stale_reads_in, fault_text, verdict_of

KILL_TWO = "checker/testdata/kill-two.jsonl.gz"     # must pass (D21)
STALE = "checker/testdata/stale-read.jsonl"         # must fail (D21)


def setUpModule():
    # Built, then run: `go run` turns every non-zero exit into 1, hiding "no verdict" (3).
    subprocess.run(["go", "build", "-o", "bin/checker", "./checker"], cwd=ROOT, check=True)


def checker(*args):
    return subprocess.run([os.path.join(ROOT, "bin", "checker"), *args], cwd=ROOT,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode


class Verdict(unittest.TestCase):
    def test_linearizable(self):
        self.assertEqual(verdict_of(checker(KILL_TWO)), "linearizable")

    def test_violation(self):
        self.assertEqual(verdict_of(checker(STALE)), "violation")

    def test_no_verdict(self):
        # The checker gives up before it finishes (exit 3) ...
        self.assertEqual(verdict_of(checker("-timeout", "1ns", KILL_TWO)), "no verdict")
        # ... or never ran, or the history was unreadable (exit 2).
        self.assertEqual(verdict_of(None), "no verdict")
        self.assertEqual(verdict_of(checker("checker/testdata/README.md")), "no verdict")


class ThisRunOnly(unittest.TestCase):
    LINES = [
        "chaos kill_leader-aaaa0000: checker exit 0: LINEARIZABLE",   # an older run's line
        "LINEARIZABLE",
        "chaos kill_leader-bbbb1111: checker exit 1: NOT LINEARIZABLE",
    ]

    def test_reads_this_runs_line(self):
        self.assertEqual(checker_exit_for(self.LINES, "kill_leader", "bbbb1111"), 1)
        self.assertEqual(checker_exit_for(self.LINES, "kill_leader", "aaaa0000"), 0)

    def test_other_run_or_experiment_is_ignored(self):
        self.assertIsNone(checker_exit_for(self.LINES, "kill_leader", "cccc2222"))
        self.assertIsNone(checker_exit_for(self.LINES, "kill_follower", "bbbb1111"))

    def test_old_legend_is_not_a_verdict(self):
        # The legend make chaos used to print mentions "1 violation" after every run.
        old = ["chaos x-dd: checker exit 0 (0 linearizable, 1 violation, 3 no verdict)"]
        self.assertEqual(verdict_of(checker_exit_for(old, "x", "dd")), "linearizable")


class Events(unittest.TestCase):
    def test_fault_words(self):
        self.assertEqual(fault_text({"event": "start", "name": "kill", "targets": ["a1"]}), "killed a1")
        self.assertEqual(fault_text({"event": "heal", "name": "pause", "targets": ["a2"]}), "unpaused a2")
        self.assertEqual(fault_text({"event": "start", "name": "netem delay 200ms 50ms", "targets": ["a3"]}),
                         "added delay 200ms ± 50ms on a3")
        self.assertIsNone(fault_text({"event": "begin", "name": "kill_leader", "targets": []}))

    def test_leader_changes(self):
        c = Cluster.__new__(Cluster)  # no channels needed: only the bookkeeping
        c.leaders, c.events = {}, []
        node = lambda i, state, term, up=True: {"id": i, "group": "A", "reachable": up, "state": state, "term": term}
        c._note_leaders([node("a1", "Leader", 5), node("a2", "Follower", 5)], 1.0)
        self.assertEqual(c.events, [])                       # the first poll is the baseline
        c._note_leaders([node("a1", "Leader", 5, up=False), node("a2", "Follower", 5)], 2.0)
        c._note_leaders([node("a2", "Leader", 6)], 3.0)
        self.assertEqual([e["text"] for e in c.events], ["group A has no leader", "a2 elected leader of A, term 6"])


class Chart(unittest.TestCase):
    class NoCluster:
        def leader_events(self, lo, hi):
            return []

    def test_outage_shows_as_zero_while_running(self):
        # ops completed in seconds 0-4, then nothing for 6 s (a group with no majority)
        j = Job("chaos", "kill_two")
        now = time.time()
        j.t0, j.first_wall, j.last_wall = now - 10.5, now - 10.5, now - 6
        j.series = {sec: {"A": [100, 0], "B": [100, 0]} for sec in range(5)}
        pts = j.view(0, self.NoCluster())["series"]
        self.assertEqual(len(pts), 10)                        # up to the last whole second
        self.assertEqual([p["A"] for p in pts[5:]], [0] * 5)  # the outage is drawn, not cut off


class Recent(unittest.TestCase):
    def test_heal_is_never_checked_and_runs_can_be_reopened(self):
        jobs = Jobs.__new__(Jobs)
        jobs.lock, jobs.current = __import__("threading").Lock(), None
        heal, run = Job("heal", "heal"), Job("chaos", "kill_leader")
        heal.state, heal.ended = "passed", heal.started + 3
        run.state, run.verdict, run.ended = "passed", "linearizable", run.started + 60
        run.counts = {"A": {"ok": 10, "failed": 1, "unknown": 2}, "B": {"ok": 9, "failed": 0, "unknown": 0}}
        jobs.recent = [heal, run]
        view = jobs.recent_view()
        self.assertEqual((view[0]["kind"], view[0]["verdict"]), ("heal", None))   # the page shows HEALED
        self.assertEqual(view[1]["counts"]["A"], {"ok": 10, "failed": 1, "unknown": 2})
        self.assertIs(jobs.find(run.id), run)
        self.assertIsNone(jobs.find("00000000"))


class StaleCount(unittest.TestCase):
    def test_sums_the_attempt_notes_only(self):
        lines = ["note: attempt 1: reads from a3 after unpause: [('UNAVAILABLE', None)]; stale reads: 0",
                 "note: attempt 1: refused: UNAVAILABLE: leader term 108, ready term 0: not ready",
                 "note: attempt 2: reads from a2 after unpause: [('OK', 'v1-x-2')]; stale reads: 7",
                 "fault start: pause ['a2']"]
        self.assertEqual(stale_reads_in(lines), 7)
        self.assertEqual(stale_reads_in(["history: chaos/out/x.jsonl; stale read not found"]), 0)


if __name__ == "__main__":
    unittest.main()
