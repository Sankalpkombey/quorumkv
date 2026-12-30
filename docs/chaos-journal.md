# Chaos journal

One entry per experiment. Write "Expected" **before** running it.

<!-- Template:
## <experiment name>, Phase N
- **Setup:** clients, keys, duration, fault and its timing
- **Expected:**
- **Actual:**
- **Checker result:** pass / fail (history file: chaos/out/<name>.jsonl)
- **Why:**
- **Fix (if any):**
- **Screenshot:**
-->

Q. a1 restarts with an old log and an old term. What does it do when it hears from a2? - Phase 3

--> Say a1 was leader in term 3. While it was down, a2 won an election in term 4 and has been leading since.
What a1 does:
- It starts as a follower. Every Raft node does on startup, even a former leader. It doesn't assume it's still in charge.
- It hears from a2. a2 sends a heartbeat, an append-entries message carrying term 4.
- It sees a higher term and updates. Raft's rule is that if you see a term higher than yours, adopt it and become a follower. So a1 moves to term 4 and accepts a2 as leader.
- It catches up

Q. a1 missed over 1,000 writes. How does a2 send them? Hint: either a2 resends the missing log entries, or it sends a whole snapshot. hashicorp/raft only takes a snapshot after 8,192 new entries by default, so which one happens here?

--> 1,000 entries is below the snapshot threshold, so a2 still has them and resends the log entries, using the consistency check to find where a1's log diverges. A snapshot is only sent when the needed entries were already deleted.


Marker written while a1 is down. Prediction: a1 restarts as a follower, adopts the current term, and a2 sends it the missing entries as log entries. Once a1 becomes leader, get marker returns "written-while-a1-down".

## Restarted node catches up, then wins an election — Phase 3

- **Setup:** Group A (a1, a2, a3) in Docker. a1 was stopped from the previous
  run and missed ~849 log entries. While a1 was down, wrote
  `put marker written-while-a1-down` (client m1, seq 1) via the leader a2.
  Restarted a1, then killed the leader to force a new election, keeping at
  most one node down at a time.

- **Expected:**
  - a1 restarts as a follower, adopts the current term, and does not disrupt
    the cluster (pre-vote).
  - The leader sends a1 the missing entries as log entries, not a snapshot
    (849 entries is below the snapshot threshold).
  - If a1 later wins an election, `get marker` on a1 returns
    `written-while-a1-down`, possibly after a brief `Unavailable` while the
    read barrier (D2) completes.

- **Actual:**
  - a1 restarted as a follower at 21:00:32.57 UTC with its saved membership
    (a1, a2, a3) intact.
  - While a1 was down, a2 logged `dial tcp: lookup a1 ... no such host` every
    ~1 s: Docker removes a stopped container's DNS name.
  - First contact came ~6 s after a1 started. a2's first append was rejected
    (a1's log ended at index 380; a2 assumed 1229). a2 jumped straight back
    to index 381 and streamed the missing entries. `pipelining replication`
    resumed ~40 ms later. No snapshot was installed.
  - Election: killed a2 [→ winner: ___]; [started a2 again, waited ~10 s,]
    killed a3 → **a1 won** [after N rounds].
  - `get marker` on a1 → [paste result, e.g. `OK value='written-while-a1-down'`]
    [first attempt returned `Unavailable`: yes / no].
  - Mistake along the way: queried a3 after killing it, which gave "Domain name
    not found". Lesson: only query running nodes, and check `docker ps` before
    each kill so two nodes are never down at once.

- **Checker result:** n/a (manual experiment). Verified by reading the marker.

- **Why:**
  - **Catch-up by log entries:** Raft's log consistency check (§5.3). The
    leader includes the index and term of the entry before the ones it sends.
    a1 rejected because it didn't have #1229; hashicorp/raft used a1's last
    index to jump straight to 381 instead of stepping back one at a time.
  - **~6 s to first contact:** most likely a2's retry backoff after many
    failed dials, plus Docker re-registering a1's DNS name. The catch-up
    itself took only ~40 ms.
  - **"no such host" while a1 was down:** confirms our transport re-resolves
    names on every dial (D13), which is why it found a1 again after restart.
  - **a1 winning already proves it had the marker (election restriction,
    §5.4.1):** with the leader killed, a1 needed a3's vote to reach 2 of 3.
    The marker was committed on a2 and a3 while a1 was down, so a3 had it,
    and a3 only votes for a candidate whose log is at least as up to date as
    its own. The marker read then confirms it was also applied to a1's FSM.

- **Fix (if any):** none needed. Possible follow-up: see whether the ~6 s
  rejoin delay can be shortened (leader's retry backoff for unreachable peers).

- **Screenshot:** n/a

## Two nodes down — Phase 3

**Case A (leader alone) — expected:**
- Writes: unknown (DeadlineExceeded or Unavailable). Probably end as ok after
  recovery, because the lone leader commits its stuck entry and dedupe
  returns the cached result to the retry.
- Leader steps down after LeaderLeaseTimeout.
- Reads: NOT_LEADER (VerifyLeader can't reach a majority).

**Case B (follower alone) — expected:**
- NOT_LEADER; hint points at the dead leader at first, then empty.
- Keeps attempting elections; term stays the same thanks to pre-vote.

**Both:** no ok write missing.

**Case A — actual:**
- Killed both followers at t≈25 s. The in-flight write (k01039) got
  UNAVAILABLE from a1: it was in a1's log but couldn't commit → recorded unknown.
- ~0.3 s later (t=25.42) a1 answered NOT_LEADER with an empty hint: it had
  stepped down after its leader lease expired. No node knew a leader.
- The loop retried with the same seq every 0.2–1 s (backoff + jitter) for ~25 s.
- After restarting one follower, a1 won again (its log was longer, holding the
  stuck entry, so the follower couldn't win), and k01039 returned OK at t=50.66.
- Final: 1434 writes, 1434 ok, 0 missing, 0 wrong, 0 unknown, 0 phantom.
  Longest gap 26.07 s ≈ 20 s outage + ~6 s rejoin delay.

**Matched predictions:** writes became unknown, not failed; leader stepped down
quickly; the unknown write ended as ok via same-seq retry; no ok write lost.
**Not checked:** reads during the outage (try in case B).

**Case B — actual:**
- Killed the leader (a1) and a2 at t≈15.3 s. The in-flight write k00645 got
  UNAVAILABLE from a1 → unknown.
- Survivor a3 answered NOT_LEADER with an empty hint from its first reply
  (t=16.74, 1.45 s after the kill — already past its heartbeat timeout, so the
  stale-hint window was missed).
- The loop retried the same seq for 30 s, then gave up: k00645 ended unknown.
- After restarting a1, a3 won the election (t=48.50) and writes resumed.
- Final: 1132 writes, 1131 ok (all found), 1 unknown (missing), 0 lost,
  0 phantom. Longest gap 33.23 s.
- Why k00645 is missing: a3 needed a1's vote to win. By the election
  restriction, a1 would have refused if its log held k00645. a3 won, so a1
  never logged it → never committed → missing. Allowed: the cluster never
  acknowledged it.
- Contrast with case A: there the stuck entry was in the surviving leader's
  log and ended up found. "Unknown" genuinely goes both ways.

**Matched:** NOT_LEADER from survivor; unknown not failed; no ok write lost.
**Differed:** never saw a stale hint (first query came after the heartbeat timeout).
**Pending:** term behaviour (from a3's logs); reads during outage (untested).

**Case B — survivor (a3) logs:**
- 12:38:47.43 UTC: heartbeat timeout reached (last leader: a1) → started an
  election. Until then a3 still followed a1, so a ~1 s stale-hint window
  existed; the loop's first query just missed it.
- Then 17 attempts in ~26 s, every 1.1–1.9 s (randomized election timeout):
  requestVote dials failed ("no such host" for a1 and a2), and
  "pre-vote campaign failed, tally 1, votesNeeded 2".
- **Term stayed at 13 on every attempt** → prediction confirmed. Pre-vote kept
  the lone node from inflating its term, so it rejoined cleanly once a1 was
  back, with no extra disruptive election.

## Snapshots — Phase 3

**Variant 1 (restart with own snapshot) — expected:**
- /data/snapshots holds the newest snapshots (term-index-timestamp).
- On startup: Restore loads the newest snapshot, then entries after its index
  are applied, probably only once a leader reports the commit index
  (RestoreCommittedLogs:false).
**Actual:** [snapshot index restored, log lines, when entries were applied]

**Variant 2 (follower behind a trimmed log) — expected:**
- Leader snapshots and deletes old entries (low trailing logs).
- On rejoin, the leader can't send the missing entries → sends the whole
  snapshot (InstallSnapshot). Follower runs Restore, then normal replication.
**Actual:** [leader lines, follower lines, verification result]


**Variant 2 (follower behind a trimmed log) — actual:**
- Stopped follower a1 (leader a3). Wrote 29,246 keys in 120 s (--interval 0):
  all ok, verify passed (0 lost, 0 phantom).
- Throughput dipped from ~320/s to ~140/s between t≈17–65 s, possibly the
  leader taking a snapshot (Snapshot holds the FSM lock while copying).
- Leader snapshot: 14-33056-… (term 14, index 33056); older entries trimmed.
- Started a1. Leader logged "installing snapshot on a1, size 873736" (~853 KB);
  the first two tries failed ("no such host", a1 still starting), retried
  every ~10 s, and succeeded on the third (19:07:41).
- a1: received 100% → "copied to local snapshot" → "snapshot restore progress
  last-index 33056 last-term 14" (our Restore) → "Installed remote snapshot".
  ~53 ms from transfer start to restored. No log replay of the missed entries.
- Matched prediction: needed entries were gone, so the leader sent the whole
  snapshot (InstallSnapshot) and the follower ran Restore.
- Pending: read keys through a1 to confirm the restored data is correct.

**Variant 1 (restart with own snapshot) — actual:**
- a2 had taken its own snapshot at 19:03:02 (index 33056, ~54 ms) and compacted
  logs 1–22816, keeping the last 10,240 entries (default trailing logs).
- docker restart a2: graceful SIGTERM shutdown, then on startup:
  "starting restore from snapshot (14-33056-…, last-index 33056)" → our Restore
  ran, 873,736 bytes in ~42 ms → "restored from snapshot".
- Only after restoring: initial configuration → follower → listening.
- ~100 ms later, in contact with leader a3: "skipping application of old log
  index 33056": entries covered by the snapshot are not re-applied.
- No snapshot was requested from the leader. Rejoined via hint (a1 → a3).
  10 s write loop afterwards: 407 ok, 0 lost.
- Matched prediction: snapshot loaded first; log entries applied only after
  leader contact (RestoreCommittedLogs:false), skipping anything the snapshot covers.

**Insight from variant 1 → variant 2:** trailing logs was the default 10,240.
a1 needed a full snapshot because it was ~29,000 entries behind, more than the
10,240 kept. A follower behind by less would have received log entries instead.

---

# Phase 6b: harness experiments (written and run by Claude, 2026-12-27)

All predictions below were written before any of the eight runs.

**Setup for every run:** `make chaos EXP=<name> DURATION=40`, i.e. 10 harness clients, one op in
flight each, 3 s deadline per op, 10 keys (5 per group), 40% get / 40% put / 20% CAS, all through
r1/r2. Each fault hits group A (or r1) about 10 s into the run; group B is the control. The injector
heals everything at least 5 s before the end. Checked with `chaos/check_history.py`: op counts per
group, the longest gap between ok ops, and three necessary conditions (no phantom read, no stale
read, no lost write on a final read of every key).

**Raft timing that matters:** heartbeat and election timeouts 1 s, leader lease 500 ms (library
defaults), pre-vote on. Router (D16): 1 s per attempt, up to 10 attempts, backoff 100-500 ms,
hints to suspect/failed nodes ignored. Snapshot threshold 1000, trailing logs 500.

**One effect applies to every A fault:** each client picks a random key from both groups, so while
A is slow or down, clients spend most of their time blocked on A ops. **B's throughput will drop
during A's outage even though B is healthy.** That's the closed-loop coupling from Phase 5 (D17).
So "B unaffected" here means: zero non-ok B ops and normal B latency, not normal B throughput.

## Predictions

**1. kill_leader** (kill A's leader for 10 s)
- New leader in about 1.5-2.5 s (election plus barrier; Phase 5 measured 1.6-2.3 s under load).
- About 5 A ops are in flight at the kill. The router retries on the same seq. A dead container
  refuses connections instantly, so the suspect set stops hint ping-pong.
- But the harness deadline is 3 s (Phase 5 used 5 s). Ops that started just before the kill need
  the whole election plus a backoff. **Expect 0-5 unknown writes and 0-3 failed gets**, all
  starting within about 1 s of the kill, and an A gap of about 2-3 s.
- B: 0 non-ok. Leader changes: yes. The restart 10 s later is quiet: the old leader rejoins as a
  follower (pre-vote, so no term bump) and catches up through a snapshot, since it misses far more
  than 500 entries.

**Actual** (`kill_leader-c9e674d0`): killed a1 at t=10.28; new leader a2 seen at t=12.73; a1
restarted at t=22.98.
- A: **5 unknown writes** (2 put, 3 CAS) and **4 failed gets**, all `UNAVAILABLE`. All 9 started at
  t=10.12-10.14, so they were in flight at the kill. A's longest gap between ok ops was 2.38 s.
- B: 0 non-ok, max latency 136 ms. B's longest gap was 1.59 s, from the coupling.
- No violations. 0 of the 5 unknown writes were later seen applied.
- **The counts matched; the error code didn't.** I expected `DEADLINE_EXCEEDED` at 3 s. Instead
  the routers gave up after 1.6-2.4 s, with all 10 attempts used (router log: last error
  `connection refused` to a1). A dead node refuses instantly, so it's only *suspect*, and
  round-robin keeps trying it, by design (D16 addition 2). Each bounce costs one attempt.
  10 attempts with 100-500 ms backoff last about 2 s, while the election plus barrier took
  about 2.4 s.
- **Restart: not what I predicted.** a1 restored its own snapshot (index 206,727), then a2 caught
  it up with **log entries** ("pipelining replication", about 1 s after the restart). There was no
  InstallSnapshot. a2 hadn't snapshotted during those 10 s, since the check runs every 10-20 s at
  random, so the entries a1 needed were still in its log. The rejoin took about 1 s, not the 6 s
  seen in Phase 3. The leader stayed a2.

**2. kill_follower** (kill one A follower for 10 s)
- No election; the leader keeps a majority with the other follower. Clients never talk to
  followers once the router has cached the leader.
- **Expect 0 unknown, 0 failed in both groups**, no visible gap, latency unchanged or slightly
  lower (one fewer replication target).
- Leader unchanged. On restart the follower is about 10 s × ~900 writes/s behind, far more than the
  500 trailing logs, so it should get an **InstallSnapshot**, not log entries.

**Actual** (`kill_follower-207e2fd6`): leader a2; killed follower a1 at t=10.46, restarted it
at t=21.16.
- **0 non-ok in both groups**; leader unchanged. Longest gaps 0.27 s (A) and 0.32 s (B).
- No violations. **The prediction held.** I didn't check how a1 caught up this time.
- **Environmental slowdown:** from t≈18 s until the end, latency rose about 10× in **both**
  groups (put p50 5.5 → 55 ms). Each group's latency rose on its own, so this wasn't the coupling.
  It started about 3 s before the heal and hit B as hard as A, so the fault didn't cause it.
  `/proc/pressure/io` showed the host disk stalling (avg60 "full" 8.6%), and a 10 s baseline
  straight afterwards ran at normal speed. Every node fsyncs to the same host disk, so **throughput
  isn't comparable between runs this session**; error counts and gaps are.

**3. kill_two** (kill A's leader and one follower for 10 s)
- The survivor can't win an election (no majority), and with pre-vote its term shouldn't grow.
- Every A op in the outage times out after 3 s: **writes unknown (DEADLINE_EXCEEDED), gets failed**.
  Clients get stuck on A ops almost at once, so roughly 10 clients × 10 s / 3 s ≈ **30-40 non-ok A
  ops**, about 60% writes (unknown) and 40% gets (failed).
- B: 0 non-ok, but B throughput near zero for the whole 10 s (coupling).
- After both restart, an election within about 2-4 s. Unknown writes: most won't have landed
  (nothing could commit), except the few in flight at the moment of the kill.
- Leader: may or may not be the same node afterwards.

**Actual** (`kill_two-867e2c57`): killed leader a2 at t=10.59 and follower a1 at t=11.08; a3
survived alone. Both restarted at t=21.3-21.6. a3 was leader at t=22.44, about 1 s later.
- A: **19 unknown writes** (9 put, 10 CAS; 18 `UNAVAILABLE`, 1 `DEADLINE_EXCEEDED`) and
  **21 failed gets: 40 non-ok**, started between t=10.27 and t=19.21. A's gap was 12.17 s.
- B: 0 non-ok, max latency 130 ms, but **B's ok/s fell from about 330 to 2-9** for the whole outage,
  from the coupling.
- No violations. 0 of the 19 unknown writes were later seen applied.
- **The prediction held** for the count (30-40) and for B. a3's term stayed at 47 throughout:
  pre-vote failed, so it never bumped its term.
- **Differed:** most errors were `UNAVAILABLE`, not the deadline. The router again used up its
  10 attempts in about 2 s, so each client was freed after about 2 s instead of 3 s.

**4. pause_leader** (docker pause A's leader for 5 s)
- Followers stop hearing heartbeats and elect a new leader in about 2 s.
- Unlike a kill, a paused node **doesn't refuse connections**: the TCP connection stays open and
  just stops answering. So the router's first attempt costs the full 1 s timeout before the node
  goes into the failed set. That's 1 s more than a kill.
- With the 3 s deadline, **expect more unknowns than kill_leader: about 3-10 unknown writes and a
  few failed gets**, all within the first 2-3 s.
- On unpause, the old leader sees the higher term and steps down. Anything it appended but didn't
  commit is truncated. **No stale reads**: any queued Get it processes on waking must pass
  VerifyLeader, which fails. Leader changes: yes, and the old one doesn't get it back.

**Actual** (`pause_leader-9f4f45d5`): paused a3 at t=10.24; new leader a1 at t=12.08; unpaused
at t=15.28.
- **0 non-ok in both groups.** A's longest gap was 1.81 s (max op latency 2.2 s); B's was 1.80 s.
- No violations. On unpause, a3 logged "peer has newer term, stopping replication" and became a
  follower within 1 ms. It served no stale read, and leadership stayed with a1.
- **The prediction (3-10 unknown) was wrong, and the reason is the router.** The paused node
  holds the connection open, so the first attempt waits its full 1 s and the node goes into the
  **failed** set. Round-robin then skips it, and the remaining attempts go only to the two live
  nodes until the election ends. **The hang spends time, not attempts.** A killed leader refuses
  instantly, so it's only *suspect*, stays in round-robin and spends attempts, as in run 1. **A
  paused leader was gentler on clients than a dead one.**

**5. disconnect_leader** (docker network disconnect A's leader for 10 s)
- The isolated leader steps down by itself after about 500 ms (leader lease) with no majority
  contact. The other two elect a new leader in about 2 s.
- Router connections to it go silent (no RST), like a pause, so the first attempt costs 1 s. New
  dials fail fast, since its DNS name disappears.
- **Expect a result like pause_leader: a few unknown writes and failed gets** in the first 2-3 s.
- While isolated, its pre-vote can't succeed, so its term doesn't run away, and reconnecting
  doesn't trigger a new election. Leader changes: yes.

**Actual** (`disconnect_leader-fca09879`): disconnected a1 at t=10.22; new leader a2 at
t=12.05; reconnected at t=22.15.
- **0 non-ok in both groups.** A's longest gap was 1.92 s; B's was 1.91 s.
- No violations.
- **Predicted correctly:**
  - a1 stepped down by itself ("failed to contact quorum of nodes, stepping down");
  - all of its pre-vote rounds failed, so its term stayed at 49;
  - reconnecting triggered no election.
- **The error count was wrong**, for the same reason as run 4: silent connections → full 1 s
  timeout → failed set.

**6. netem_delay** (200 ms ± 50 ms on A's leader's outgoing traffic, 15 s)
- Heartbeats still arrive every ~100 ms, just 200 ms late, so followers never time out: **no
  election**.
- Each A write pays the delay twice: AppendEntries out to the followers (+200 ms) and the reply to
  the router (+200 ms). **A ok latency jumps to about 400-500 ms.** Reads too: VerifyLeader's round
  plus the reply.
- 400-500 ms fits well inside the 1 s attempt and 3 s client deadlines: **expect 0 unknown, 0
  failed** in both groups. A's throughput drops about 20×; B's drops through coupling.
- Leader unchanged.

**Actual** (`netem_delay-7d35ab62`): delay on a2 from t=10.23 to t=25.30.
- **0 non-ok, no election**, leader unchanged.
- **A latency during the fault:**
  - put p50 464 ms (p99 676);
  - CAS p50 483 ms;
  - **get p50 275 ms** (p99 447).
- **A throughput:** ok/s fell about 14× (≈360 → 25). B's fell the same way through coupling, while
  B's own latency stayed at 1-5 ms.
- No violations. **The prediction held for writes** (two delays plus fsync).
- **Reads were faster than predicted** (275 vs about 400 ms). My unverified guess: `VerifyLeader`
  is satisfied by the next heartbeat response to arrive, and heartbeats go out every ~100 ms and
  were already in flight, so a read waits only part of one delay plus the delayed reply. **Open
  question for Phase 7:** check in the hashicorp/raft source whether a heartbeat *sent before*
  the read began can confirm it, and whether that's still linearizable.

**7. netem_loss** (10% loss on A's leader's outgoing traffic, 15 s)
- TCP retransmits lost segments. Minimum RTO is about 200 ms, and a lost tail segment waits a full
  RTO, so **A's p99 latency rises to several hundred ms**, while p50 stays low.
- Heartbeats run on TCP too, but a stall rarely lasts 1 s, so **no election expected**.
- A rare double loss (200 + 400 ms backoff) could push one attempt past 1 s. The router then marks
  the leader *failed* for that request and stops trying it, so that request could end unknown.
  **Expect 0-3 unknown A writes**, B 0. Leader unchanged.

**Actual** (`netem_loss-339e8fdf`): 10% loss on a2 from t=10.22 to t=25.31.
- A latency: p50 4-6 ms, **p99 220-234 ms**, max 715 ms. No election, leader unchanged.
- A: **3 unknown CAS and 3 failed gets.** B: 0.
- No violations. **The prediction held** (0-3 unknown).
- **Surprise: all 6 started within 20 ms of each other (t=16.48-16.50), and all went through
  r2.** The last error each time was the 1 s per-attempt timeout. r2 sends every request to a2
  over **one** HTTP/2 connection, so a single lost segment in a retransmission backoff stalls
  every request on it at once (**head-of-line blocking**). Each stalled request then put the
  *live* leader a2 in its failed set, and spent its remaining attempts on followers answering
  `NOT_LEADER`. Packet loss causes correlated failures, not independent ones.

**8. kill_router** (kill r1 for 10 s)
- Ops in flight on r1 at the kill get a transport error. **Writes are unknown, gets failed**:
  expect about 2-5 non-ok ops in total, **in both groups**, all at the moment of the kill.
- Clients then switch to r2 and stay there, even after r1 is back, since they only switch on an
  error. No further errors.
- The unknown writes may or may not have landed: r1 may have forwarded them before it died.
- No leader change in either group.

**Actual** (`kill_router-c5556d90`): killed r1 at t=10.21, started it again at t=20.47.
- **4 unknown writes** (A: 2 put; B: 1 put, 1 CAS) and **2 failed gets** (one per group), all
  `UNAVAILABLE`, all started at t=10.03-10.04, **in both groups**.
- No throughput dip afterwards: r2 took all the load. No leader change. No violations.
- **2 of the 4 unknown writes were later seen applied**, because r1 had forwarded them before it
  died. This is the clearest case yet of why a transport error must be recorded as unknown, never
  failed.
- **The prediction held** (2-5 non-ok; 6 is just above). The throughput drop from t≈28 s, in both
  groups, is the host IO slowdown again (see run 2).

## Summary of 6b

No lost, phantom or stale results in any run (checked with `chaos/check_history.py`). Every run
recovered without help. The routers turned most failovers into retries. Where ops did end non-ok,
the cause was the router's attempt budget or its failed set, never the store.



---

# Phase 7: a real stale read (written and run by Claude, 2026-12-28)

**Setup:**
- Group A runs with `--unsafe-reads` (`make up-unsafe`), so `Read` skips `VerifyLeader`. It still
  requires the node's ready term to equal its current term, i.e. the node must *believe* it leads.
- `chaos/experiments/stale_read.py`:
  1. write k=v1 via the routers;
  2. open 8 connections straight to A's leader and read v1 on each;
  3. pause the leader and wait for a new one;
  4. write k=v2 via the routers;
  5. send a Get on each of the 8 connections while the old leader is still paused;
  6. unpause it.
- Up to 5 attempts, each on a fresh key.
- **Control:** the same experiment with the flag off (`make up`).

**Prediction (written before any run):**
- With the flag on: when the old leader wakes, three things resume at once:
  - the queued gRPC requests;
  - the new leader's higher-term AppendEntries, waiting in Raft's socket;
  - its expired lease timer.

  The reads only check "ready term == current term". `CurrentTerm()` changes only once Raft
  processes the higher-term message, so some queued reads should run first and **return v1**.
  It's a scheduling race (run 4 stepped down within ~1 ms), so maybe 0-8 stale reads per attempt.
  **I expect at least one within 5 attempts.**
- `check_history.py` should report it as `stale read ...: value 'v1-...' was overwritten by an
  acknowledged write before the read`, because v2's Put was acknowledged before the read started.
- **Control (flag off):** every queued read runs `VerifyLeader`. The heartbeat replies carry the
  higher term, so `VerifyLeader` fails, and every read returns **NOT_LEADER** (D11) with the new
  leader as hint. 0 stale reads, and the checker finds nothing.

## Actual: unsafe reads (`chaos/out/stale-read.jsonl`, run c3523446)

**6 stale reads on the first attempt.** The checker flags all 6 (`check_history.py`, exit 1).

Times are seconds after the experiment began (shared monotonic clock); wall times are UTC.

| t (s) | Event |
|---|---|
| 0.073-0.324 | Put k=v1 via the router: OK |
| 0.346-0.352 | 8 Gets straight to a2 (leader) on 8 new connections: all v1 |
| 0.375 | `docker pause a2` (22:13:45.5) |
| 2.885 | new leader a1 seen |
| 2.885-4.439 | Put k=v2 via the router: **OK (acknowledged)**. It took 1.55 s, because the router's first attempt hit the paused a2 and used its full 1 s timeout (failed set, D16) |
| 4.440-4.442 | 8 Gets sent to a2 on the open connections; they wait in its socket |
| ~5.468 | `docker unpause a2` |
| 5.469 | **6 Gets answer `OK v1`** (stale) and 2 answer `UNAVAILABLE` |
| 5.484 | the injector logs the heal (after the docker command returned) |
| 22:13:50.604 | a2 logs "failed to contact quorum of nodes, stepping down" |

**Why it happened:**
- `docker pause` froze a2's whole process, timers included. In its memory it was still leader
  of the old term, with `readyTerm == CurrentTerm`. Meanwhile a1 won a higher term and committed
  v2.
- On unpause, the Go runtime resumed every goroutine at once:
  - the gRPC handlers holding the 8 queued Gets;
  - Raft's leader loop, whose lease check found no majority contact for ~5 s;
  - the transport, holding a1's higher-term AppendEntries.
- With `--unsafe-reads`, `Read` checks only "ready term == current term", which is purely local
  state. **6 handlers ran before Raft stepped down**, and read a2's local map, which never got v2.
  The other 2 ran just after `watchLeadership` cleared the ready term, and got "not ready"
  (`UNAVAILABLE`, D11).
- a2 stepped down through its **lease check** ("failed to contact quorum"), not through the new
  leader's higher term. Both were waiting for it on wake; the lease check simply ran first.
- **The prediction held** (at least one stale read; flagged by the checker). It was much easier
  than I expected: 6 of 8 on the first try, not a rare race. On wake the gRPC handlers had all
  their data ready to process, so they ran before Raft's goroutines did anything.

## Actual: control, flag off (`chaos/out/stale-read-control.jsonl`)

**All 40 queued reads (5 attempts × 8) returned `NOT_LEADER`**, with 0 stale reads and 0
violations. Each queued read ran `VerifyLeader`, which needs a heartbeat reply from a majority.
The replies (or the lease step-down) told a2 it was no longer leader, so `VerifyLeader` failed
with `ErrNotLeader`. **The prediction held.**

**What this proves:** a node's belief that it's leader is not enough to serve a read. Only a
round trip to a majority (or a lease that relies on bounded clock drift, which hashicorp/raft
doesn't offer for reads) can show that no newer leader exists.

## Answer to the 6b question: can a heartbeat sent *before* the read confirm it?

**Yes.** From the hashicorp/raft v1.8.0 source:
- `verifyLeader` (raft.go:966) adds the read's future to each follower's `notify` set and pokes
  the heartbeat goroutine. It does **not** start a fresh round of its own.
- The heartbeat goroutine (replication.go:396-438) makes one blocking AppendEntries call at a
  time. When **any** response arrives, `notifyAll(resp.Success)` votes on **every** future in the
  set, including ones added while that request was already in flight. Replication responses do
  the same (`updateLastAppended` → `notifyAll(true)`).
- So a reply to a heartbeat sent up to ~100 ms *before* the read began counts as confirmation.
  That's why reads under the 200 ms netem delay took ~275 ms (about one delayed reply plus part
  of a heartbeat interval), not ~400 ms (a fresh round trip).

**Is it still linearizable?** Strictly, Raft's read rule (paper §8) wants an exchange that
*starts after* the read arrives. Here the follower may have acknowledged the leader slightly
before the read began. The safety argument then depends on timing:
- That follower won't vote for anyone else until it has gone a heartbeat timeout (1 s) without
  hearing from the leader. hashicorp rejects votes while it has a recent leader.
- So no new leader can exist until about 1 s after that acknowledgement.

A stale read would need the acknowledgement to be more than ~1 s old when the read began, which
means a heartbeat reply that spent over a second in transit. **So it's linearizable under a
bounded-message-delay assumption, not unconditionally.** It's the same kind of timing
assumption as a lease, but weaker, since it doesn't depend on clock rates. For this project's
guarantee (2 of 3 nodes up, normal networks) it's fine. Worth knowing for an interview: it's a
real deviation from the paper's read rule.

---

# Wrong node behind a router connection (found from the console, 2026-12-30)

**Symptom:** after a stale-read demo, `kill_follower` gave group A **0 ok, 284 failed, 49 unknown**
(journal: 0 non-ok); `kill_leader` had 146 failed + 95 unknown, and `pause_leader` 109 failed,
all from t = 0, before any fault. Every history was still linearizable.

**What gave it away:**
- failures stopped exactly when a node other than a1 became leader (`pause_leader`: at 11.4 s,
  when a2 took over);
- the routers gave up with plain `NOT_LEADER` replies long after a1 was elected;
- both routers' open TCP connections on :50051 went to 172.18.0.2 (**a3**) and none to
  172.18.0.6 (**a1**).

**Why:** the demo's `make up-unsafe` and `make up` recreate a1-a3 together, and Docker gave a1's
old IP to the new a3. gRPC's `dns` resolver had cached that IP for "a1", reconnected to it, and the
connection to a3 stayed healthy. A request for a1-as-leader reached a3, which answered `NOT_LEADER,
leader a1`, and the router followed the hint down the same connection until its attempts ran out.

**Fix (D13 addition):** routers dial `passthrough:///<name>`, so the name is looked up on every
connect. **Check:** recreated a1-a3 twice (IPs shuffled again: a1 got a3's old 172.18.0.2), and
both routers connected to the right nodes. Reruns:
- `kill_follower-7796761b` (a1 leader, the case that failed): **A 0 non-ok**. B had 4 non-ok at
  t = 10.5 s, before the kill, from one r2 attempt timing out on B's leader during a host disk
  stall (`/proc/pressure/io` full avg10 16.5%). No B leader change.
- `kill_leader-5a2b282b`: 2 unknown + 1 failed in A, all in flight at the kill; B 0. Linearizable.

**Lesson:** the safety checks never saw this, because it only cost availability. It showed up as
counts far from the journal's, which is a reason to keep recording predictions with numbers.

## Stale-read demo stopped triggering (2026-12-30)

**Symptom.** From the console, all 5 attempts got UNAVAILABLE on all 40 reads to the old leader;
the history was linearizable, so the demo showed a green verdict. Group B's term also moved 29 -> 30.

**Checked.**
- QKV_UNSAFE_READS=1 on a1, a2, a3 during the attempts (`docker inspect`), and each node logged
  `UNSAFE READS ON` at start. b1-b3 don't have the variable.
- The script is unchanged since Phase 7 (`git diff` empty): same steps, 8 readers, reads sent
  while paused, 1.0 s, then unpause. Every paused read took ~1.03 s in this run, in Phase 7 and in
  console run 099a5549, so the reads did wait in the paused node's socket each time.
- The reason behind every UNAVAILABLE (now recorded as `error` in the history):
  `leader term 103, ready term 0: not ready: leader barrier not yet complete`. That is the node's
  own ready check, not a transport error. Term 103 is the *new* leader's term: by the time the
  handler ran, the woken node had already stepped down (`failed to contact quorum of nodes,
  stepping down` in its log, the leader-lease timer that expired during the pause) and learned
  the new term. Replies came 10-25 ms after `docker unpause` was called.

**Cause.** The demo is a race between the woken node's gRPC handlers and Raft's own step-down, and
nothing in the steps changed. What changed is the odds right after a restart:

| when the attempt started            | attempts | won |
|-------------------------------------|----------|-----|
| within ~30 s of restarting group A  | 13       | 0   |
| later                               | 6        | 5   |

The console ran the demo straight after `make up-unsafe`, with 5 attempts, so it ran out of tries
while the nodes were still fresh. Phase 7 ran on nodes that had been up for a while. Why fresh
nodes lose isn't proven. A candidate: `Raft.Stats()` (called by the node's metrics poller every
1-2 s and by every `Admin.Status`, neither of which existed in Phase 7) waits on Raft's main loop,
which keeps that loop busy and scheduled at the moment the node wakes.

**Fix (no change to an attempt's steps or timing).** The console waits 30 s after the restart and
allows 10 attempts. A clean history from the demo now shows "DEMO DIDN'T TRIGGER" in yellow, not a
green verdict; a caught one shows "NOT LINEARIZABLE · N stale reads (expected)" in red.

**Group B's term.** The demo restored safe reads with `make up` = `compose up -d --build` on every
service; a rebuilt image recreates b1-b3 and the routers too. Now `make up-unsafe` and the new
`make up-safe-a` run `up -d --no-build --no-deps a1 a2 a3`. Checked: B stayed at term 30 and its
containers kept their start times across a whole demo.

**Result.** Console run 9815e32a: attempts 1-2 lost (all 8 reads refused), attempt 3 got 8 of 8
reads returning v1 after v2 was acknowledged; the checker reported NOT LINEARIZABLE on that key.

