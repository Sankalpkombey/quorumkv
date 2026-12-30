// Command router is the stateless entry point: it serves the same gRPC API
// as a node, picks the key's group from the shard map, and forwards each
// request to that group's leader, retrying as D16 describes.
package main

import (
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"github.com/Sankalpkombey/quorumkv/internal/metrics"
	"github.com/Sankalpkombey/quorumkv/internal/shard"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

func main() {
	addr := flag.String("addr", ":50051", "gRPC listen address for clients")
	id := flag.String("id", "r1", "router ID, used in logs")
	metricsAddr := flag.String("metrics-addr", ":9100", "Prometheus /metrics listen address; empty: off")
	shardsFile := flag.String("shards", "deploy/shards.local.json", "shard map: shard -> group, and every group's node gRPC addresses")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("router", *id)

	shards, err := shard.Load(*shardsFile)
	if err != nil {
		logger.Error("load shard map failed", "err", err)
		os.Exit(1)
	}

	nodes, err := newPool(shards, grpc.WithUnaryInterceptor(clientMetrics(shards)))
	if err != nil {
		logger.Error("create node connections failed", "err", err)
		os.Exit(1)
	}

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		logger.Error("listen failed", "addr", *addr, "err", err)
		os.Exit(1)
	}

	if *metricsAddr != "" {
		metrics.Serve(*metricsAddr, logger)
	}
	initRouterMetrics(shards)
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(serverMetrics(shards)))
	kvpb.RegisterKVServer(grpcServer, newRouter(logger, shards, nodes))

	// On Ctrl-C or `docker stop`, finish in-flight calls, then exit.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-stop
		logger.Info("shutting down", "signal", sig.String())
		grpcServer.GracefulStop()
	}()

	logger.Info("listening", "addr", lis.Addr().String(), "groups", shards.Groups())
	if err := grpcServer.Serve(lis); err != nil {
		logger.Error("serve failed", "err", err)
	}

	// Serve has returned, so no handler is using the connections any more.
	nodes.Close()
	logger.Info("stopped")
}
