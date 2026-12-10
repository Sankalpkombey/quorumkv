// Command node runs one quorumkv store node.
//
// Phase 1a: a single process with an in-memory map (temporary; Raft comes in Phase 2).
package main

import (
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

func main() {
	addr := flag.String("addr", ":50051", "gRPC listen address")
	nodeID := flag.String("id", "n1", "node ID, used in logs")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("node", *nodeID)

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		logger.Error("listen failed", "addr", *addr, "err", err)
		os.Exit(1)
	}

	grpcServer := grpc.NewServer()
	kvpb.RegisterKVServer(grpcServer, newServer(logger))

	// On Ctrl-C or `docker stop`, finish in-flight calls, then exit.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-stop
		logger.Info("shutting down", "signal", sig.String())
		grpcServer.GracefulStop()
	}()

	logger.Info("listening", "addr", lis.Addr().String())
	if err := grpcServer.Serve(lis); err != nil {
		logger.Error("serve failed", "err", err)
		os.Exit(1)
	}
}
