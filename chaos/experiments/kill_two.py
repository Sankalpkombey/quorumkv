"""Kill group A's leader and one follower (no majority) for 10 s, then start both."""

from faults import Experiment


def note(ex, text):
    """Record an observation in the faults file (printed by check_history.py)."""
    ex.log({"event": "note", "name": text, "targets": []})
    print("note:", text, flush=True)


def schedule(ex):
    ex.sleep(10)
    leader = ex.leader_of("A")
    follower = [n for n in ex.followers_of("A") if n != leader][0]
    survivor = [n for n in ("a1", "a2", "a3") if n not in (leader, follower)][0]
    note(ex, f"killing leader {leader} and follower {follower}; {survivor} survives alone")
    f1 = ex.kill(leader)
    f2 = ex.kill(follower)
    ex.sleep(10)
    ex.heal(f1)
    ex.heal(f2)
    note(ex, f"leader after restart: {ex.leader_of('A', timeout=20)}")


if __name__ == "__main__":
    Experiment.main(schedule)
