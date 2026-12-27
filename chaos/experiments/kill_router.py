"""Kill router r1 mid-run for 10 s, then start it again. Clients switch to r2 on a transport error."""

from faults import Experiment


def note(ex, text):
    """Record an observation in the faults file (printed by check_history.py)."""
    ex.log({"event": "note", "name": text, "targets": []})
    print("note:", text, flush=True)


def schedule(ex):
    ex.sleep(10)
    f = ex.kill("r1")
    ex.sleep(10)
    ex.heal(f)


if __name__ == "__main__":
    Experiment.main(schedule)
