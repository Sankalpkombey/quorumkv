"""Kill one of group A's followers 10 s in, keep it down 10 s, then start it again."""

from faults import Experiment


def note(ex, text):
    """Record an observation in the faults file (printed by check_history.py)."""
    ex.log({"event": "note", "name": text, "targets": []})
    print("note:", text, flush=True)


def schedule(ex):
    ex.sleep(10)
    leader = ex.leader_of("A")
    victim = [n for n in ex.followers_of("A") if n != leader][0]
    note(ex, f"leader {leader}; killing follower {victim}")
    f = ex.kill(victim)
    ex.sleep(10)
    ex.heal(f)
    ex.sleep(5)
    note(ex, f"leader after restart: {ex.leader_of('A')}")


if __name__ == "__main__":
    Experiment.main(schedule)
