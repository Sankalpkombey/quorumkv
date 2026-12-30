package main

// Router metrics (D23), recorded by two gRPC interceptors so the retry loops
// (Tier 1, D16) need no metrics code:
//   - the server interceptor sees each client request once: its outcome,
//     latency and, at the end, how many attempts it took;
//   - the client interceptor sees each attempt sent to a node: it adds one to
//     the request's attempt count and, if the attempt didn't succeed, counts
//     the reason.

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/Sankalpkombey/quorumkv/internal/metrics"
	"github.com/Sankalpkombey/quorumkv/internal/shard"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

var (
	routerRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "qkv_router_requests_total", Help: "Client requests, by method, key's group and final outcome.",
	}, []string{"method", "group", "outcome"})
	routerDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "qkv_router_request_duration_seconds", Help: "Time from a client request arriving to the router's reply, retries included.",
		Buckets: metrics.LatencyBuckets,
	}, []string{"method", "group"})
	routerAttempts = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "qkv_router_attempts", Help: "Attempts (RPCs sent to nodes) per client request.",
		Buckets: metrics.AttemptBuckets,
	}, []string{"method", "group"})
	routerRetries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "qkv_router_retries_total",
		Help: "Attempts that ended in a retryable failure, by reason. Includes the last attempt of a request that gave up.",
	}, []string{"group", "reason"})
)

// retryReasons are the reasons expected in normal failovers (D16), created at
// startup together with the request series.
var retryReasons = []string{"not_leader_hint", "not_leader", "Unavailable", "DeadlineExceeded"}

// initRouterMetrics creates every expected series with a 0, so the dashboard
// shows 0 rather than "No data" until the first error or retry. Bounded:
// 4 methods x groups x outcomes. Requests without a key (group "none") are
// left to appear on first use.
func initRouterMetrics(shards *shard.Map) {
	for _, g := range shards.Groups() {
		for _, m := range metrics.Methods(&kvpb.KV_ServiceDesc) {
			for _, o := range metrics.Outcomes() {
				routerRequests.WithLabelValues(m, g, o).Add(0)
			}
			routerDuration.WithLabelValues(m, g)
			routerAttempts.WithLabelValues(m, g)
		}
		for _, r := range retryReasons {
			routerRetries.WithLabelValues(g, r).Add(0)
		}
	}
}

// attemptsKey is the context key for a request's attempt counter.
type attemptsKey struct{}

// groupOf is the label for a request's group: the key's group from the shard
// map, or "none" for a request without a key (rejected as InvalidArgument).
func groupOf(shards *shard.Map, req any) string {
	r, ok := req.(interface{ GetKey() string })
	if !ok || r.GetKey() == "" {
		return "none"
	}
	_, g := shards.GroupOf(r.GetKey())
	return g
}

// serverMetrics records each client request once, after the router has
// answered it.
func serverMetrics(shards *shard.Map) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		start := time.Now()
		n := new(atomic.Int32)
		resp, err := h(context.WithValue(ctx, attemptsKey{}, n), req)

		m, g := metrics.Method(info.FullMethod), groupOf(shards, req)
		routerRequests.WithLabelValues(m, g, metrics.Outcome(resp, err)).Inc()
		routerDuration.WithLabelValues(m, g).Observe(time.Since(start).Seconds())
		if a := n.Load(); a > 0 { // 0: rejected before any attempt (e.g. empty key)
			routerAttempts.WithLabelValues(m, g).Observe(float64(a))
		}
		return resp, err
	}
}

// clientMetrics counts each attempt sent to a node. Attempts that never reach
// gRPC (an address not in the pool) aren't counted.
func clientMetrics(shards *shard.Map) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if n, ok := ctx.Value(attemptsKey{}).(*atomic.Int32); ok {
			n.Add(1)
		}
		err := invoker(ctx, method, req, reply, cc, opts...)
		if reason := retryReason(reply, err); reason != "" {
			routerRetries.WithLabelValues(groupOf(shards, req), reason).Inc()
		}
		return err
	}
}

// retryReason is why an attempt leads to a retry: "not_leader" (with or
// without a hint), or the gRPC code name for a transport error or timeout.
// Final answers (OK, NOT_FOUND, CAS_FAILED, WRONG_GROUP, ...) return "".
func retryReason(reply any, err error) string {
	if err != nil {
		return status.Code(err).String()
	}
	r, ok := reply.(interface {
		GetStatus() kvpb.Status
		GetLeaderHint() string
	})
	if !ok || r.GetStatus() != kvpb.Status_NOT_LEADER {
		return ""
	}
	if r.GetLeaderHint() != "" {
		return "not_leader_hint"
	}
	return "not_leader"
}
