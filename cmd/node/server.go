package main

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/Sankalpkombey/quorumkv/internal/fsm"
	"github.com/Sankalpkombey/quorumkv/internal/store"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
	"github.com/hashicorp/raft"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// server implements kvpb.KVServer. Handlers move from the temporary map to
// st (Raft + FSM) one at a time in Phase 2b; the map goes once all four have.
type server struct {
	kvpb.UnimplementedKVServer // answers "unimplemented" for any method not written below

	logger *slog.Logger
	st     *store.Store // the Raft node: st.Write for writes, st.Raft for leader checks

	mu   sync.Mutex // guards data; gRPC runs each call on its own goroutine
	data map[string]string
}

func newServer(logger *slog.Logger, st *store.Store) *server {
	return &server{
		logger: logger,
		st:     st,
		data:   make(map[string]string),
	}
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

func (s *server) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	// Getters are nil-safe: a missing header gives "" and 0, which fail here.
	clientID, seq := req.GetHeader().GetClientId(), req.GetHeader().GetSeq()
	if req.GetKey() == "" || clientID == "" || seq == 0 {
		return nil, status.Errorf(codes.InvalidArgument,
			"put needs key, header.client_id and header.seq > 0 (key=%q client_id=%q seq=%d)", req.GetKey(), clientID, seq)
	}

	cmd := &kvpb.Command{
		Type:     kvpb.CommandType_COMMAND_TYPE_PUT,
		Key:      req.GetKey(),
		Value:    req.GetValue(),
		ClientId: clientID,
		Seq:      seq,
	}

	res, err := s.st.Write(cmd)

	// D11: specific cases first; err != nil is the catch-all. Result.Err is
	// only looked at once err is nil.
	switch {
	case errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrEnqueueTimeout):
		return &kvpb.PutResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: s.st.LeaderHint()}, nil
	case errors.Is(err, raft.ErrLeadershipLost) || errors.Is(err, raft.ErrRaftShutdown):
		return nil, status.Errorf(codes.Unavailable, "leadership lost or shutdown; outcome unknown: %v", err)
	case err != nil:
		s.logger.Error("put: write failed", "err", err, "client_id", clientID, "seq", seq)
		return nil, status.Error(codes.Internal, err.Error())
	case errors.Is(res.Err, fsm.ErrStaleSeq):
		return nil, status.Error(codes.Aborted, res.Err.Error())
	case res.Err != nil:
		s.logger.Error("put: fsm rejected command", "err", res.Err, "client_id", clientID, "seq", seq)
		return nil, status.Error(codes.Internal, res.Err.Error())
	default:
		return &kvpb.PutResponse{Status: res.Status}, nil
	}
}

func (s *server) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	key := req.GetKey()
	if key == "" {
		return nil, status.Error(codes.InvalidArgument, "get needs key")
	}

	v, ok, err := s.st.Read(key)

	// D2 + D11: a failed read changed nothing, so NOT_LEADER is always safe.

	switch {
	case errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost):
		return &kvpb.GetResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: s.st.LeaderHint()}, nil
	case errors.Is(err, store.ErrNotReady):
		return nil, status.Error(codes.Unavailable, err.Error())
	case err != nil:
		s.logger.Error("get: read failed", "err", err, "key", key)
		return nil, status.Error(codes.Internal, err.Error())
	case !ok:
		return &kvpb.GetResponse{Status: kvpb.Status_NOT_FOUND}, nil
	default:
		return &kvpb.GetResponse{Value: v, Status: kvpb.Status_OK}, nil
	}
}
