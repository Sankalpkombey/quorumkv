package main

import (
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Sankalpkombey/quorumkv/internal/shard"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

// pool holds one gRPC connection per node, for every node in every group,
// created once at startup and shared by all requests (a grpc.ClientConn is
// safe for concurrent use). grpc.NewClient does not dial: each connection is
// opened on its first call and re-opened by gRPC after a failure, so a node
// that is down at startup is fine.
type pool struct {
	conns   map[string]*grpc.ClientConn // gRPC address -> connection
	clients map[string]kvpb.KVClient    // gRPC address -> KV stub on that connection
}

func newPool(m *shard.Map, opts ...grpc.DialOption) (*pool, error) {
	p := &pool{conns: map[string]*grpc.ClientConn{}, clients: map[string]kvpb.KVClient{}}
	for _, g := range m.Groups() {
		for _, addr := range m.Nodes(g) {
			conn, err := grpc.NewClient(addr, append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)...)
			if err != nil {
				p.Close()
				return nil, fmt.Errorf("node %s: %w", addr, err)
			}
			p.conns[addr] = conn
			p.clients[addr] = kvpb.NewKVClient(conn)
		}
	}
	return p, nil
}

// client returns the KV stub for a node's gRPC address (from the shard map
// or a NOT_LEADER hint), or nil if the address isn't in the shard map.
func (p *pool) client(addr string) kvpb.KVClient { return p.clients[addr] }

// Close closes every connection.
func (p *pool) Close() {
	for _, c := range p.conns {
		c.Close()
	}
}
