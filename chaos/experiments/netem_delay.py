"""tc netem delay 200ms 50ms on group A's leader for 15 s (its outgoing traffic only)."""

from faults import Experiment


def note(ex, text):
    """Record an observation in the faults file (printed by check_history.py)."""
    ex.log({"event": "note", "name": text, "targets": []})
    print("note:", text, flush=True)


def schedule(ex):
    ex.sleep(10)
    leader = ex.leader_of("A")
    f = ex.netem(leader, "delay 200ms 50ms")
    ex.sleep(15)
    ex.heal(f)
    note(ex, f"leader before {leader}, after {ex.leader_of('A')}")


if __name__ == "__main__":
    Experiment.main(schedule)
