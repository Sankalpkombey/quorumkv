# Checker fixtures

Real histories (D18 format, one JSON op per line), copied from `chaos/out/` (git-ignored) so the
Phase 8 checker has fixed inputs. Each `<name>.faults.jsonl` holds that run's fault events, for
explanation only.

| File | From | Ops | Checker must |
|---|---|---|---|
| `stale-read.jsonl` | Phase 7, `stale_read.py` with `--unsafe-reads` (run c3523446) | 18 | **fail**: 6 reads of k return v1 after v2's Put was acknowledged |
| `kill-two.jsonl.gz` | Phase 6b, `kill_two` (run 867e2c57) | 25,330 | **pass**: 19 unknown writes (end_ns null) and 21 failed gets during a 12 s outage of group A |

Both also give the same verdict with `chaos/check_history.py` (6 stale reads; 0 violations).

`kill-two.jsonl.gz` is gzipped (8.2 MB → about 1 MB) but otherwise the exact original: the checker
reads `.gz` files with `compress/gzip`. Don't trim histories by time window: a kept read could have
seen a dropped write and look like a phantom. If one is ever too slow to check, trim by **whole
keys** only, which is always safe because keys are checked independently.

