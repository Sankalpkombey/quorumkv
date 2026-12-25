package main

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sort"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Sankalpkombey/quorumkv/internal/shard"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

// router implements kvpb.KVServer by forwarding each request to the key's
// group (D15, D16).
//
// Phase 5a, Tier 1 (you write): the retry loop with backoff
// and per-attempt deadlines, and the outcome tracking from D16. The handlers
// below are stubs until then. Building blocks already here:
//   - r.shards.GroupOf(key)  -> the key's shard and group
//   - r.shards.Nodes(group)  -> that group's node ID -> gRPC address map
//   - r.nodes.client(addr)   -> the KV stub for a node (nil if unknown)
//   - r.leaders.get/set/clear -> the leader cache (leaders.go)
type router struct {
	kvpb.UnimplementedKVServer
	logger  *slog.Logger
	shards  *shard.Map
	nodes   *pool
	leaders *leaderCache        // last known leader per group
	addrs   map[string][]string // group -> its nodes' gRPC addresses, sorted; read-only after newRouter
}

// attemptTimeout caps each attempt (D16). context.WithTimeout keeps the
// earlier of this and the client's deadline, so an attempt never outlives
// the client's patience.
const attemptTimeout = time.Second

// outcome classifies one attempt against one node.
type outcome int

const (
	outcomeDone         outcome = iota // a final answer (OK, NOT_FOUND, CAS_FAILED): return it
	outcomeNotLeader                   // NOT_LEADER: definitely not applied; may carry a hint
	outcomeStop                        // WRONG_GROUP, InvalidArgument, Aborted: pass through, no retry
	outcomeMaybeApplied                // any other error: the write may have landed
)

// sendFunc sends one write RPC to one node and returns the reply's status and
// leader hint, or the gRPC error. Each handler wraps its own call (Put, Delete,
// CompareAndSet) and keeps the typed response in a variable the closure writes,
// so the retry loop never needs to know which RPC it is sending.
type sendFunc func(ctx context.Context, c kvpb.KVClient) (kvpb.Status, string, error)

const (
	maxAttempts     = 5                      // attempts per request (D16)
	defaultDeadline = 5 * time.Second        // used when the client sends no deadline
	backoffBase     = 100 * time.Millisecond // first backoff ceiling
	backoffCap      = 500 * time.Millisecond // smaller than join.go's: a request only has ~5 s
)

// retryBackoff returns a random wait in [0, min(backoffCap, backoffBase<<attempt)]
// (capped exponential backoff with full jitter). attempt starts at 1, so the
// first ceiling is 2*backoffBase.
func retryBackoff(attempt int) time.Duration {
	if attempt > 10 {
		attempt = 10 // stop doubling long before the shift could overflow
	}
	ceiling := backoffBase << attempt
	if ceiling > backoffCap {
		ceiling = backoffCap
	}
	return time.Duration(rand.Int64N(int64(ceiling) + 1))
}

// sleepCtx waits for d, or returns ctx.Err() early if ctx ends first.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newRouter(logger *slog.Logger, shards *shard.Map, nodes *pool) *router {
	addrs := make(map[string][]string)
	for _, g := range shards.Groups() {
		for _, a := range shards.Nodes(g) {
			addrs[g] = append(addrs[g], a)
		}
		sort.Strings(addrs[g]) // map order is random; a fixed order makes round-robin predictable
	}
	return &router{logger: logger, shards: shards, nodes: nodes, leaders: newLeaderCache(), addrs: addrs}
}

// writeWithRetry sends a write to the key's group through send, following
// leader hints and retrying with the same client_id and seq (D16).
//
// Contract for the caller:
//   - err != nil: return it (InvalidArgument/Aborted passed through, or an
//     unknown outcome: DeadlineExceeded, Canceled or Unavailable);
//   - gaveUpDefinite: no attempt could have applied; reply NOT_LEADER, no hint;
//   - otherwise: the response the closure stored on its LAST call is the answer
//     (OK/NOT_FOUND/CAS_FAILED, or WRONG_GROUP passed through).
func (r *router) writeWithRetry(ctx context.Context, key string, h *kvpb.WriteHeader, send sendFunc) (gaveUpDefinite bool, err error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultDeadline)
		defer cancel()
	}

	sh, group := r.shards.GroupOf(key)
	nodes := r.addrs[group]
	if len(nodes) == 0 {
		return false, status.Errorf(codes.Unavailable, "router: no nodes for group %q", group)
	}

	// Round-robin through the group from a random start, skipping the address
	// that just failed.
	next := rand.IntN(len(nodes))
	pick := func(avoid string) string {
		for range nodes {
			a := nodes[next%len(nodes)]
			next++
			if a != avoid || len(nodes) == 1 {
				return a
			}
		}
		return nodes[0] // unreachable: some node differs from avoid when len > 1
	}
	addr, ok := r.leaders.get(group)
	if !ok {
		addr = pick("")
	}

	unknown := false // sticky: once an attempt might have applied, never "failed"
	followedHint := false
	var lastErr error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctx.Err() != nil {
			break
		}

		out, st, hint, err := r.attempt(ctx, addr, send)

		switch out {
		case outcomeDone:
			r.leaders.set(group, addr)
			return false, nil

		case outcomeStop:
			if st == kvpb.Status_WRONG_GROUP {
				r.logger.Error("wrong group: router and node shard maps disagree",
					"key", key, "shard", sh, "router_group", group, "node", addr)
			}
			if unknown {
				return r.giveUp(ctx, h, group, true, lastErr)
			}
			return false, err // nil for WRONG_GROUP: the closure holds that reply

		case outcomeNotLeader:
			if hint != "" && hint != addr && !followedHint && r.nodes.client(hint) != nil {
				r.leaders.set(group, hint)
				addr = hint
				followedHint = true
				continue // a fresh hint: retry there without waiting
			}
			r.leaders.clear(group, addr)
			addr = pick(addr)
			followedHint = false

		case outcomeMaybeApplied:
			r.leaders.clear(group, addr)
			unknown = true
			lastErr = err
			addr = pick(addr)
			followedHint = false
		}

		if attempt == maxAttempts {
			break // no point sleeping before giving up
		}
		wait := retryBackoff(attempt)
		if dl, ok := ctx.Deadline(); ok && time.Until(dl) < wait {
			break // the deadline would expire mid-sleep
		}
		if sleepCtx(ctx, wait) != nil {
			break
		}
	}

	return r.giveUp(ctx, h, group, unknown, lastErr)
}

func notYet() error {
	return status.Error(codes.Unimplemented, "router: retry loop not written yet (Phase 5a)")
}

func (r *router) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	return nil, notYet()
}

func (r *router) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	var resp *kvpb.PutResponse
	gaveUp, err := r.writeWithRetry(ctx, req.GetKey(), req.GetHeader(),
		func(ctx context.Context, c kvpb.KVClient) (kvpb.Status, string, error) {
			var err error
			resp, err = c.Put(ctx, req)
			return resp.GetStatus(), resp.GetLeaderHint(), err
		})
	if err != nil {
		return nil, err
	}
	if gaveUp {
		return &kvpb.PutResponse{Status: kvpb.Status_NOT_LEADER}, nil
	}
	return resp, nil
}

func (r *router) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	var resp *kvpb.DeleteResponse
	gaveUp, err := r.writeWithRetry(ctx, req.GetKey(), req.GetHeader(),
		func(ctx context.Context, c kvpb.KVClient) (kvpb.Status, string, error) {
			var err error
			resp, err = c.Delete(ctx, req)
			return resp.GetStatus(), resp.GetLeaderHint(), err
		})
	if err != nil {
		return nil, err
	}
	if gaveUp {
		return &kvpb.DeleteResponse{Status: kvpb.Status_NOT_LEADER}, nil
	}
	return resp, nil
}

func (r *router) CompareAndSet(ctx context.Context, req *kvpb.CompareAndSetRequest) (*kvpb.CompareAndSetResponse, error) {
	var resp *kvpb.CompareAndSetResponse
	gaveUp, err := r.writeWithRetry(ctx, req.GetKey(), req.GetHeader(),
		func(ctx context.Context, c kvpb.KVClient) (kvpb.Status, string, error) {
			var err error
			resp, err = c.CompareAndSet(ctx, req)
			return resp.GetStatus(), resp.GetLeaderHint(), err
		})
	if err != nil {
		return nil, err
	}
	if gaveUp {
		return &kvpb.CompareAndSetResponse{Status: kvpb.Status_NOT_LEADER}, nil
	}
	return resp, nil
}

// attempt sends one write to one node through send and sorts the reply:
//   - outcomeDone: a final answer (OK, NOT_FOUND, CAS_FAILED).
//   - outcomeNotLeader: definitely not applied; hint may be empty. Also used
//     when addr has no stub, since then nothing was sent.
//   - outcomeStop: WRONG_GROUP (err nil), or InvalidArgument/Aborted (err set).
//     Pass it through; never retry.
//   - outcomeMaybeApplied: err is set; the write may have landed (D16).
func (r *router) attempt(ctx context.Context, addr string, send sendFunc) (outcome, kvpb.Status, string, error) {
	client := r.nodes.client(addr)
	if client == nil {
		// Only a hint naming a node outside the shard map gets here, so the
		// maps disagree. Nothing was sent, so it is definitely not applied.
		r.logger.Warn("no stub for node; shard maps may disagree", "addr", addr)
		return outcomeNotLeader, kvpb.Status_STATUS_UNSPECIFIED, "", nil
	}

	actx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	st, hint, err := send(actx, client)

	if err != nil {
		switch status.Code(err) {
		case codes.InvalidArgument, codes.Aborted:
			// The node's handler rejected it (D12) or saw a stale seq (D11).
			return outcomeStop, st, "", err
		default:
			// Unavailable, DeadlineExceeded, Canceled, a broken connection or
			// anything else: gRPC can't tell "never sent" from "sent, reply lost".
			return outcomeMaybeApplied, st, "", err
		}
	}

	switch st {
	case kvpb.Status_OK, kvpb.Status_NOT_FOUND, kvpb.Status_CAS_FAILED:
		return outcomeDone, st, "", nil
	case kvpb.Status_NOT_LEADER:
		return outcomeNotLeader, st, hint, nil
	case kvpb.Status_WRONG_GROUP:
		return outcomeStop, st, "", nil
	default:
		// A status this router doesn't know, maybe from a newer node that did
		// apply the write: assume it might have landed.
		return outcomeMaybeApplied, st, "", status.Errorf(codes.Internal,
			"router: unexpected status %v from node %q", st, addr)
	}
}

// giveUp is the single exit for a write the router could not finish (D16):
//   - no attempt might have applied: definite=true, so the handler replies
//     NOT_LEADER with an empty hint;
//   - an attempt might have applied and the client's context ended:
//     DeadlineExceeded or Canceled;
//   - an attempt might have applied otherwise: Unavailable.
func (r *router) giveUp(ctx context.Context, h *kvpb.WriteHeader, group string, unknown bool, lastErr error) (definite bool, err error) {
	r.logger.Warn("gave up on write", "client_id", h.GetClientId(), "seq", h.GetSeq(),
		"group", group, "unknown", unknown, "last_err", lastErr)
	if !unknown {
		return true, nil
	}
	if ctx.Err() != nil {
		return false, status.FromContextError(ctx.Err()).Err()
	}
	return false, status.Errorf(codes.Unavailable, "router: outcome unknown after retries: %v", lastErr)
}
