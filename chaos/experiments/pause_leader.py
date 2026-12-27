"""docker pause group A's leader for 5 s, then unpause it."""

import time

from faults import Experiment


def note(ex, text):
    """Record an observation in the faults file (printed by check_history.py)."""
    ex.log({"event": "note", "name": text, "targets": []})
    print("note:", text, flush=True)


def schedule(ex):
    ex.sleep(10)
    old = ex.leader_of("A")
    f = ex.pause(old)
    t = time.monotonic()
    new = ex.wait_new_leader("A", old)
    note(ex, f"new leader {new} (old {old} paused)")
    ex.sleep(max(0.0, 5 - (time.monotonic() - t)))   # 5 s paused in total, counting the wait above
    ex.heal(f)
    ex.sleep(3)
    note(ex, f"leader after unpause: {ex.leader_of('A')}")


if __name__ == "__main__":
    Experiment.main(schedule)
