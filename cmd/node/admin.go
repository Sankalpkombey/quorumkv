package main

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/hashicorp/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Sankalpkombey/quorumkv/internal/store"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

// addVoterTimeout bounds AddVoter when the caller sent no deadline.
const addVoterTimeout = 5 * time.Second

// adminServer implements kvpb.AdminServer (D9).
type adminServer struct {
	kvpb.UnimplementedAdminServer

	st     *store.Store
	logger *slog.Logger
	nodeID string
	group  string
}

// Status reports this node's Raft state (D25). Read-only: it takes no locks of
// the FSM and starts no Raft operation, so it answers even without a quorum.
func (a *adminServer) Status(ctx context.Context, _ *kvpb.StatusRequest) (*kvpb.StatusResponse, error) {
	stats := a.st.Raft.Stats()
	num := func(k string) uint64 {
		n, _ := strconv.ParseUint(stats[k], 10, 64)
		return n
	}
	_, leaderID := a.st.Raft.LeaderWithID()
	return &kvpb.StatusResponse{
		NodeId:       a.nodeID,
		Group:        a.group,
		State:        a.st.Raft.State().String(),
		Term:         a.st.Raft.CurrentTerm(),
		CommitIndex:  num("commit_index"),
		AppliedIndex: a.st.Raft.AppliedIndex(),
		LastIndex:    a.st.Raft.LastIndex(),
		LeaderId:     string(leaderID),
		ReadReady:    a.st.ReadReady(),
	}, nil
}

// Join adds req.NodeId as a voter. It is idempotent, so a joining node can
// retry it safely after a timeout: if the node is already a voter at the same
// address, it answers OK without changing anything.
func (a *adminServer) Join(ctx context.Context, req *kvpb.JoinRequest) (*kvpb.JoinResponse, error) {
	if req.NodeId == "" || req.RaftAddr == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id and raft_addr are required")
	}
	log := a.logger.With("join_node", req.NodeId, "join_raft_addr", req.RaftAddr)

	// Only the leader can change membership.
	if a.st.Raft.State() != raft.Leader {
		hint := a.st.LeaderHint()
		log.Info("join: not leader", "leader_hint", hint)
		return &kvpb.JoinResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: hint}, nil
	}

	cfg := a.st.Raft.GetConfiguration()
	if err := cfg.Error(); err != nil {
		return nil, status.Errorf(codes.Unavailable, "read raft configuration: %v", err)
	}
	for _, srv := range cfg.Configuration().Servers {
		if string(srv.ID) == req.NodeId && string(srv.Address) == req.RaftAddr && srv.Suffrage == raft.Voter {
			log.Info("join: already a voter")
			return &kvpb.JoinResponse{Status: kvpb.Status_OK}, nil
		}
	}

	timeout := addVoterTimeout
	if dl, ok := ctx.Deadline(); ok {
		timeout = time.Until(dl)
	}
	// prevIndex 0: don't require the configuration to be unchanged since we read it.
	err := a.st.Raft.AddVoter(raft.ServerID(req.NodeId), raft.ServerAddress(req.RaftAddr), 0, timeout).Error()
	switch {
	case errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost):
		hint := a.st.LeaderHint()
		log.Info("join: lost leadership during AddVoter", "leader_hint", hint)
		return &kvpb.JoinResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: hint}, nil
	case err != nil:
		// Outcome unknown (e.g. timed out before a majority confirmed it). Join is
		// idempotent, so the caller just retries.
		log.Warn("join: AddVoter failed", "err", err)
		return nil, status.Errorf(codes.Unavailable, "add voter: %v", err)
	}

	log.Info("join: added voter")
	return &kvpb.JoinResponse{Status: kvpb.Status_OK}, nil
}
