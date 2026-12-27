"""Kill group A's leader 10 s in, keep it down 10 s, then start it again. B is the control."""

from faults import Experiment


def note(ex, text):
    """Record an observation in the faults file (printed by check_history.py)."""
    ex.log({"event": "note", "name": text, "targets": []})
    print("note:", text, flush=True)


def schedule(ex):
    ex.sleep(10)
    old = ex.leader_of("A")
    f = ex.kill(old)
    new = ex.wait_new_leader("A", old)
    note(ex, f"new leader {new} (old {old} killed)")
    ex.sleep(10)
    ex.heal(f)
    ex.sleep(5)
    note(ex, f"leader after restart: {ex.leader_of('A')}")


if __name__ == "__main__":
    Experiment.main(schedule)
