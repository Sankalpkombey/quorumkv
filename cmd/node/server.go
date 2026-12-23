package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/Sankalpkombey/quorumkv/internal/fsm"
	"github.com/Sankalpkombey/quorumkv/internal/store"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
	"github.com/hashicorp/raft"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// server implements kvpb.KVServer on top of the Raft store: writes go through
// st.Write (D11), reads through st.Read (D2).
type server struct {
	kvpb.UnimplementedKVServer // answers "unimplemented" for any method not written below

	logger *slog.Logger
	st     *store.Store // the Raft node: st.Write for writes, st.Raft for leader checks
}

func newServer(logger *slog.Logger, st *store.Store) *server {
	return &server{
		logger: logger,
		st:     st,
	}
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
	code, hint, gerr := s.writeReply("put", cmd, res, err)
	if gerr != nil {
		return nil, gerr
	}
	return &kvpb.PutResponse{Status: code, LeaderHint: hint}, nil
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
	case errors.Is(err, store.ErrWrongGroup):
		s.logger.Warn("get: wrong group", "err", err)
		return &kvpb.GetResponse{Status: kvpb.Status_WRONG_GROUP}, nil
	case err != nil:
		s.logger.Error("get: read failed", "err", err, "key", key)
		return nil, status.Error(codes.Internal, err.Error())
	case !ok:
		return &kvpb.GetResponse{Status: kvpb.Status_NOT_FOUND}, nil
	default:
		return &kvpb.GetResponse{Value: v, Status: kvpb.Status_OK}, nil
	}
}

// writeReply turns the outcome of s.st.Write into what a write handler
// returns (D11). It gives either an API status and leader hint, or a gRPC
// error; when the error is non-nil the status is STATUS_UNSPECIFIED and unused.
// Specific cases come first; err != nil is the catch-all, and Result.Err is
// only looked at once err is nil.
func (s *server) writeReply(op string, cmd *kvpb.Command, res fsm.Result, err error) (kvpb.Status, string, error) {
	switch {
	case errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrEnqueueTimeout):
		return kvpb.Status_NOT_LEADER, s.st.LeaderHint(), nil
	case errors.Is(err, raft.ErrLeadershipLost) || errors.Is(err, raft.ErrRaftShutdown):
		return kvpb.Status_STATUS_UNSPECIFIED, "", status.Errorf(codes.Unavailable, "leadership lost or shutdown; outcome unknown: %v", err)
	case errors.Is(err, store.ErrWrongGroup):
		s.logger.Warn(op+": wrong group", "err", err, "client_id", cmd.GetClientId(), "seq", cmd.GetSeq())
		return kvpb.Status_WRONG_GROUP, "", nil
	case err != nil:
		s.logger.Error(op+": write failed", "err", err, "client_id", cmd.GetClientId(), "seq", cmd.GetSeq())
		return kvpb.Status_STATUS_UNSPECIFIED, "", status.Error(codes.Internal, err.Error())
	case errors.Is(res.Err, fsm.ErrStaleSeq):
		return kvpb.Status_STATUS_UNSPECIFIED, "", status.Error(codes.Aborted, res.Err.Error())
	case res.Err != nil:
		s.logger.Error(op+": fsm rejected command", "err", res.Err, "client_id", cmd.GetClientId(), "seq", cmd.GetSeq())
		return kvpb.Status_STATUS_UNSPECIFIED, "", status.Error(codes.Internal, res.Err.Error())
	default:
		return res.Status, "", nil
	}
}

func (s *server) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	clientID, seq := req.GetHeader().GetClientId(), req.GetHeader().GetSeq()
	if req.GetKey() == "" || clientID == "" || seq == 0 {
		return nil, status.Errorf(codes.InvalidArgument,
			"delete needs key, header.client_id and header.seq > 0 (key=%q client_id=%q seq=%d)", req.GetKey(), clientID, seq)
	}

	cmd := &kvpb.Command{
		Type:     kvpb.CommandType_COMMAND_TYPE_DELETE,
		Key:      req.GetKey(),
		ClientId: clientID,
		Seq:      seq,
	}

	res, err := s.st.Write(cmd)
	code, hint, gerr := s.writeReply("delete", cmd, res, err)
	if gerr != nil {
		return nil, gerr
	}
	return &kvpb.DeleteResponse{Status: code, LeaderHint: hint}, nil
}

func (s *server) CompareAndSet(ctx context.Context, req *kvpb.CompareAndSetRequest) (*kvpb.CompareAndSetResponse, error) {
	clientID, seq := req.GetHeader().GetClientId(), req.GetHeader().GetSeq()
	if req.GetKey() == "" || clientID == "" || seq == 0 {
		return nil, status.Errorf(codes.InvalidArgument,
			"compare_and_set needs key, header.client_id and header.seq > 0 (key=%q client_id=%q seq=%d)", req.GetKey(), clientID, seq)
	}

	cmd := &kvpb.Command{
		Type:         kvpb.CommandType_COMMAND_TYPE_CAS,
		Key:          req.GetKey(),
		Value:        req.GetNewValue(),
		ClientId:     clientID,
		Seq:          seq,
		ExpectAbsent: req.GetExpectAbsent(),
		Expected:     req.GetExpected(),
	}

	res, err := s.st.Write(cmd)
	code, hint, gerr := s.writeReply("cas", cmd, res, err)
	if gerr != nil {
		return nil, gerr
	}
	return &kvpb.CompareAndSetResponse{Status: code, LeaderHint: hint}, nil
}
