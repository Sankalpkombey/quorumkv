"""docker network disconnect group A's leader for 10 s, then reconnect it."""

from faults import Experiment


def note(ex, text):
    """Record an observation in the faults file (printed by check_history.py)."""
    ex.log({"event": "note", "name": text, "targets": []})
    print("note:", text, flush=True)


def schedule(ex):
    ex.sleep(10)
    old = ex.leader_of("A")
    f = ex.disconnect(old)
    new = ex.wait_new_leader("A", old)
    note(ex, f"new leader {new} (old {old} disconnected)")
    ex.sleep(10)
    ex.heal(f)
    ex.sleep(5)
    note(ex, f"leader after reconnect: {ex.leader_of('A')}")


if __name__ == "__main__":
    Experiment.main(schedule)
