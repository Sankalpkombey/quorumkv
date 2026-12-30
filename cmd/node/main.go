// Command node runs one quorumkv store node.
//
// Phase 2a: starts a Raft node (internal/store). The gRPC handlers still use the
// temporary in-memory map until Phase 2b routes writes through raft.Apply.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/Sankalpkombey/quorumkv/internal/metrics"
	"github.com/Sankalpkombey/quorumkv/internal/shard"
	"github.com/Sankalpkombey/quorumkv/internal/store"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

func main() {
	addr := flag.String("addr", ":50051", "gRPC listen address (clients, router)")
	metricsAddr := flag.String("metrics-addr", ":9100", "Prometheus /metrics listen address; empty: off")
	nodeID := flag.String("id", "a1", "node ID, unique within the group")
	group := flag.String("group", "A", "Raft group name")
	raftBind := flag.String("raft-bind", "127.0.0.1:7000", "Raft listen address (other nodes)")
	raftAdvertise := flag.String("raft-advertise", "", "Raft address other nodes dial; default: --raft-bind")
	dataDir := flag.String("data-dir", "data/a1", "folder for raft.db and snapshots")
	bootstrap := flag.Bool("bootstrap", false, "create a new one-node cluster; only the group's first node, first start")
	shardsFile := flag.String("shards", "deploy/shards.local.json", "shard map: shard -> group, and every group's node gRPC addresses")
	join := flag.String("join", "", "gRPC address of any node in the group to join; empty: don't join")
	snapThreshold := flag.Uint64("snapshot-threshold", 8192, "take a snapshot once this many log entries were added since the last one")
	snapInterval := flag.Duration("snapshot-interval", 120*time.Second, "how often Raft checks whether a snapshot is due (plus random jitter)")
	trailingLogs := flag.Uint64("trailing-logs", 10240, "log entries kept after a snapshot, so lagging followers can catch up without one")
	// Phase 7 only: the default also reads QKV_UNSAFE_READS so Compose can turn it on for
	// one experiment (make up-unsafe) without a second copy of every node's command.
	unsafeReads := flag.Bool("unsafe-reads", os.Getenv("QKV_UNSAFE_READS") == "1",
		"PHASE 7 ONLY, NEVER IN PRODUCTION: serve reads without VerifyLeader (allows stale reads)")
	flag.Parse()
	if *raftAdvertise == "" {
		*raftAdvertise = *raftBind
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("node", *nodeID, "group", *group)
	if *unsafeReads {
		logger.Warn("UNSAFE READS ON: reads skip VerifyLeader and can be stale (Phase 7 experiment only)")
	}

	shards, err := shard.Load(*shardsFile)
	if err != nil {
		logger.Error("load shard map failed", "err", err)
		os.Exit(1)
	}
	if _, ok := shards.Nodes(*group)[*nodeID]; !ok {
		logger.Error("this node is not listed under its group in the shard map", "shards", *shardsFile)
		os.Exit(1)
	}

	st, err := store.New(store.Config{
		NodeID:        *nodeID,
		Group:         *group,
		RaftBind:      *raftBind,
		RaftAdvertise: *raftAdvertise,
		DataDir:       *dataDir,
		Bootstrap:     *bootstrap,
		Shards:        shards,

		SnapshotThreshold: *snapThreshold,
		SnapshotInterval:  *snapInterval,
		TrailingLogs:      *trailingLogs,
		UnsafeReads:       *unsafeReads,
	})
	if err != nil {
		logger.Error("start raft failed", "err", err)
		os.Exit(1)
	}

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		logger.Error("listen failed", "addr", *addr, "err", err)
		os.Exit(1)
	}

	initNodeMetrics()
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(metricsInterceptor))
	kvpb.RegisterKVServer(grpcServer, newServer(logger, st))
	kvpb.RegisterAdminServer(grpcServer, &adminServer{st: st, logger: logger, nodeID: *nodeID, group: *group})

	// ctx is cancelled on shutdown, which stops the join loop.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if *metricsAddr != "" {
		metrics.Serve(*metricsAddr, logger)
		go watchRaftMetrics(ctx, st, logger)
	}
	if *join != "" {
		go func() {
			if err := joinCluster(ctx, logger, *join, *nodeID, *raftAdvertise); err != nil {
				logger.Warn("join stopped", "err", err)
			}
		}()
	}

	// On Ctrl-C or `docker stop`, finish in-flight calls, then exit.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-stop
		logger.Info("shutting down", "signal", sig.String())
		cancel()
		grpcServer.GracefulStop()
	}()

	logger.Info("listening", "addr", lis.Addr().String())
	if err := grpcServer.Serve(lis); err != nil {
		logger.Error("serve failed", "err", err)
	}

	// Serve has returned, so no handler is running: now stop Raft and close raft.db.
	if err := st.Close(); err != nil {
		logger.Error("raft close failed", "err", err)
		os.Exit(1)
	}
	logger.Info("stopped")
}
