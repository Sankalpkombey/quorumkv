package main

import (
	"context"
	"log/slog"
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
	leaders *leaderCache // last known leader per group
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

func newRouter(logger *slog.Logger, shards *shard.Map, nodes *pool) *router {
	return &router{logger: logger, shards: shards, nodes: nodes, leaders: newLeaderCache()}
}

func notYet() error {
	return status.Error(codes.Unimplemented, "router: retry loop not written yet (Phase 5a)")
}

func (r *router) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	return nil, notYet()
}

func (r *router) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	return nil, notYet()
}

func (r *router) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	return nil, notYet()
}

func (r *router) CompareAndSet(ctx context.Context, req *kvpb.CompareAndSetRequest) (*kvpb.CompareAndSetResponse, error) {
	return nil, notYet()
}

// attemptPut sends one Put to one node and sorts the reply into an outcome:
//   - outcomeDone: resp is a final answer (OK, NOT_FOUND, CAS_FAILED).
//   - outcomeNotLeader: definitely not applied; resp.LeaderHint may be empty.
//     resp is nil when addr has no stub, since then nothing was sent.
//   - outcomeStop: WRONG_GROUP in resp, or InvalidArgument/Aborted in err.
//     Pass it through; never retry.
//   - outcomeMaybeApplied: err is set; the write may have landed (D16).
func (r *router) attemptPut(ctx context.Context, addr string, req *kvpb.PutRequest) (*kvpb.PutResponse, outcome, error) {
	client := r.nodes.client(addr)
	if client == nil {
		// Only a hint naming a node outside the shard map gets here, so the
		// maps disagree. Nothing was sent, so it is definitely not applied:
		// treat it as NOT_LEADER with no hint and let the loop try another node.
		r.logger.Warn("no stub for node; shard maps may disagree", "addr", addr)
		return nil, outcomeNotLeader, nil
	}

	actx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	resp, err := client.Put(actx, req)

	if err != nil {
		switch status.Code(err) {
		case codes.InvalidArgument, codes.Aborted:
			// The node's handler rejected it (D12) or saw a stale seq (D11).
			return nil, outcomeStop, err
		default:
			// Unavailable, DeadlineExceeded, a broken connection or anything
			// else: gRPC can't tell "never sent" from "sent, reply lost".
			return nil, outcomeMaybeApplied, err
		}
	}

	switch resp.GetStatus() {
	case kvpb.Status_OK, kvpb.Status_NOT_FOUND, kvpb.Status_CAS_FAILED:
		return resp, outcomeDone, nil
	case kvpb.Status_NOT_LEADER:
		return resp, outcomeNotLeader, nil
	case kvpb.Status_WRONG_GROUP:
		return resp, outcomeStop, nil
	default:
		// A status this router doesn't know, maybe from a newer node that did
		// apply the write: assume it might have landed.
		return nil, outcomeMaybeApplied, status.Errorf(codes.Internal,
			"router: unexpected status %v from node %q", resp.GetStatus(), addr)
	}
}
