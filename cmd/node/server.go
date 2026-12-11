package main

import (
	"context"
	"log/slog"
	"sync"

	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

// server implements kvpb.KVServer with a plain map. Temporary: in Phase 2
// writes go through raft.Apply and the FSM instead.
type server struct {
	kvpb.UnimplementedKVServer // answers "unimplemented" for any method not written below

	logger *slog.Logger

	mu   sync.Mutex // guards data; gRPC runs each call on its own goroutine
	data map[string]string
}

func newServer(logger *slog.Logger) *server {
	return &server{
		logger: logger,
		data:   make(map[string]string),
	}
}

func (s *server) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	value, ok := s.data[req.Key]
	if !ok {
		return &kvpb.GetResponse{Status: kvpb.Status_NOT_FOUND}, nil
	}
	return &kvpb.GetResponse{Value: value, Status: kvpb.Status_OK}, nil
}

func (s *server) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.data[req.Key] = req.Value
	return &kvpb.PutResponse{Status: kvpb.Status_OK}, nil
}

func (s *server) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, ok := s.data[req.Key]
	if !ok {
		return &kvpb.DeleteResponse{Status: kvpb.Status_NOT_FOUND}, nil
	}
	delete(s.data, req.Key)
	return &kvpb.DeleteResponse{Status: kvpb.Status_OK}, nil
}

func (s *server) CompareAndSet(ctx context.Context, req *kvpb.CompareAndSetRequest) (*kvpb.CompareAndSetResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	currentValue, ok := s.data[req.Key]

	// "Create only if absent": expected is ignored.
	if req.ExpectAbsent {
		if ok {
			return &kvpb.CompareAndSetResponse{Status: kvpb.Status_CAS_FAILED}, nil
		}
		s.data[req.Key] = req.NewValue
		return &kvpb.CompareAndSetResponse{Status: kvpb.Status_OK}, nil
	}

	if !ok {
		return &kvpb.CompareAndSetResponse{Status: kvpb.Status_NOT_FOUND}, nil
	}

	if currentValue != req.Expected {
		return &kvpb.CompareAndSetResponse{Status: kvpb.Status_CAS_FAILED}, nil
	}

	s.data[req.Key] = req.NewValue
	return &kvpb.CompareAndSetResponse{Status: kvpb.Status_OK}, nil
}
