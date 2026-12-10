package main

import (
	"log/slog"
	"sync"

	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

// server implements kvpb.KVServer with a plain map. Temporary: in Phase 2
// writes go through raft.Apply and the FSM instead.
type server struct {
	kvpb.UnimplementedKVServer // answers "unimplemented" for any method not written below

	logger *slog.Logger

	mu   sync.Mutex        // guards data; gRPC runs each call on its own goroutine
	data map[string]string
}

func newServer(logger *slog.Logger) *server {
	return &server{
		logger: logger,
		data:   make(map[string]string),
	}
}

// TODO(you): write the four handlers here. Signatures are in
// proto/kvpb/kv_grpc.pb.go (type KVServer interface).
