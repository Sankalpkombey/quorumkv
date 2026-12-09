# Progress

## Current status

- **Phase:** 1 (Single-node store), step 1a
- **First task next session:** `go mod init` and write `proto/kv.proto`
- **Blocked on:** nothing

## Phase checklist

- [ ] Phase 1: Single-node store
- [ ] Phase 2: One Raft group
- [ ] Phase 3: First failures by hand
- [ ] Phase 4: Sharding
- [ ] Phase 5: Router and load
- [ ] Phase 6: Chaos harness and experiments
- [ ] Phase 7: Break the guarantee on purpose
- [ ] Phase 8: Checker and dashboards
- [ ] Phase 9: Ship it
- [ ] Phase 10 (optional): Move a shard

## Open problems

_None yet._

## Numbers to remember

| Measurement | Value | Phase |
| --- | --- | --- |
| Leader failover time | | |
| Writes/s, 1 group | | |
| Writes/s, 2 groups | | |
| p99 latency, 2 groups | | |
| Read latency with vs without VerifyLeader | | |

## First-time explanations

Kinds of file Claude has already explained line by line (Tier 3 first-time rule):

- `go.mod` (2026-12-10)
- `.proto` file (2026-12-10)
- Makefile (2026-12-10)
- gRPC server wiring (`cmd/node/main.go`, 2026-12-10)

## Written by Claude (Tier 1 exceptions)

_None._

## Session log

<!-- Newest first. One entry per session:
### YYYY-MM-DD, Phase N
- Done:
- Broke / learned:
- Next session starts with:
-->
