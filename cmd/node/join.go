package main

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

const (
	joinCallTimeout = 3 * time.Second        // deadline for one Join call
	joinBackoffBase = 100 * time.Millisecond // first retry waits up to this
	joinBackoffCap  = 5 * time.Second        // no retry waits longer than this
)

// joinCluster asks the group to add this node, starting at target (any node's
// gRPC address), until it gets OK or ctx is cancelled. It follows NOT_LEADER
// hints straight away and backs off (exponential, capped, full jitter) on
// errors or when no leader is known yet.
func joinCluster(ctx context.Context, logger *slog.Logger, target, nodeID, raftAddr string) error {
	for attempt := 0; ; attempt++ {
		hint, err := tryJoin(ctx, target, nodeID, raftAddr)
		switch {
		case err != nil:
			logger.Warn("join failed, will retry", "target", target, "attempt", attempt, "err", err)
		case hint == "":
			logger.Info("joined group", "via", target, "attempts", attempt+1)
			return nil
		case hint != target:
			logger.Info("join: following leader hint", "from", target, "to", hint)
			target = hint
			continue // a fresh hint is worth trying now
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff(attempt)):
		}
	}
}

// tryJoin makes one Join call. It returns ("", nil) on OK, (hint, nil) on
// NOT_LEADER (hint may be "" or the same target while an election is running),
// or an error if the call itself failed.
func tryJoin(ctx context.Context, target, nodeID, raftAddr string) (string, error) {
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return "", err
	}
	defer conn.Close()

	callCtx, cancel := context.WithTimeout(ctx, joinCallTimeout)
	defer cancel()
	resp, err := kvpb.NewAdminClient(conn).Join(callCtx, &kvpb.JoinRequest{NodeId: nodeID, RaftAddr: raftAddr})
	if err != nil {
		return "", err
	}

	switch resp.Status {
	case kvpb.Status_OK:
		return "", nil
	case kvpb.Status_NOT_LEADER:
		if resp.LeaderHint == "" {
			return "", fmt.Errorf("no leader known at %s yet", target)
		}
		return resp.LeaderHint, nil
	default:
		return "", fmt.Errorf("unexpected join status %v", resp.Status)
	}
}

// backoff returns a random wait in [0, min(cap, base*2^attempt)). The random
// spread ("jitter") stops nodes that failed together from retrying together.
func backoff(attempt int) time.Duration {
	ceiling := joinBackoffCap
	if attempt < 16 { // beyond this, base*2^attempt is far above the cap anyway
		if d := joinBackoffBase << attempt; d < ceiling {
			ceiling = d
		}
	}
	return rand.N(ceiling)
}
