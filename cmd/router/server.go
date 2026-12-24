package main

import (
	"context"
	"log/slog"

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
