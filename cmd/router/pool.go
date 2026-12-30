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
			conn, err := grpc.NewClient(dialTarget(addr), append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)...)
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

// dialTarget makes gRPC look the node's name up in DNS on every connection
// attempt (D13 addition). grpc.NewClient's default "dns" resolver caches the IP
// and reconnects to the same IP after a drop. When Docker recreates containers
// it can give a node's old IP to another node, and the router then talks to the
// wrong node for as long as that connection stays up: a1's channel reached a3,
// so every request for a1-as-leader got NOT_LEADER (seen 2026-12-30).
// "passthrough" hands "a1:50051" to the TCP dialer unchanged, and the dialer
// resolves it each time.
func dialTarget(addr string) string { return "passthrough:///" + addr }

// client returns the KV stub for a node's gRPC address (from the shard map
// or a NOT_LEADER hint), or nil if the address isn't in the shard map.
func (p *pool) client(addr string) kvpb.KVClient { return p.clients[addr] }

// Close closes every connection.
func (p *pool) Close() {
	for _, c := range p.conns {
		c.Close()
	}
}
