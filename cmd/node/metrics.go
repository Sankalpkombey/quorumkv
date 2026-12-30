package main

// Node metrics (D23). Requests are counted by a gRPC interceptor, so no
// handler code changes. Raft gauges are polled; leader changes come from a
// Raft observer, a separate channel from LeaderCh (which keeps exactly one
// reader, D2).

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"

	"github.com/Sankalpkombey/quorumkv/internal/metrics"
	"github.com/Sankalpkombey/quorumkv/internal/store"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

var (
	requests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "qkv_requests_total", Help: "Requests handled by this node, by method and reply status.",
	}, []string{"method", "status"})
	requestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "qkv_request_duration_seconds", Help: "Time to handle a request on this node.",
		Buckets: metrics.LatencyBuckets,
	}, []string{"method"})

	raftState = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "qkv_raft_state", Help: "Raft state: 0 follower, 1 candidate, 2 leader, 3 shutdown.",
	})
	raftTerm = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "qkv_raft_term", Help: "Current Raft term.",
	})
	raftCommitIndex = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "qkv_raft_commit_index", Help: "Highest log index known to be committed.",
	})
	raftAppliedIndex = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "qkv_raft_applied_index", Help: "Highest log index applied to the FSM.",
	})
	readReady = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "qkv_read_ready", Help: "1 if this node is leader and its term's barrier finished (D2), else 0.",
	})
	leaderChanges = promauto.NewCounter(prometheus.CounterOpts{
		Name: "qkv_raft_leader_changes_total", Help: "Times this node saw a new leader (an empty leader is not counted).",
	})
)

// pollInterval is how often the Raft gauges are refreshed (D23: 1-2 s). A change
// that comes and goes within one interval can be missed; leader changes can't,
// since they are counted as events.
const pollInterval = time.Second

// initNodeMetrics creates every expected request series with a 0, so the
// dashboard shows 0 rather than "No data" until the first error. Bounded:
// 5 methods (KV + Admin Join) x outcomes.
func initNodeMetrics() {
	for _, m := range metrics.Methods(&kvpb.KV_ServiceDesc, &kvpb.Admin_ServiceDesc) {
		for _, o := range metrics.Outcomes() {
			requests.WithLabelValues(m, o).Add(0)
		}
		requestDuration.WithLabelValues(m)
	}
}

// metricsInterceptor counts every request and its latency, labelled only by
// method and reply status.
func metricsInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := h(ctx, req)
	m := metrics.Method(info.FullMethod)
	requests.WithLabelValues(m, metrics.Outcome(resp, err)).Inc()
	requestDuration.WithLabelValues(m).Observe(time.Since(start).Seconds())
	return resp, err
}

// watchRaftMetrics polls the Raft gauges and counts leader changes until ctx
// ends.
func watchRaftMetrics(ctx context.Context, st *store.Store, logger *slog.Logger) {
	obsCh := make(chan raft.Observation, 16)
	obs := raft.NewObserver(obsCh, false, func(o *raft.Observation) bool {
		_, ok := o.Data.(raft.LeaderObservation)
		return ok
	})
	st.Raft.RegisterObserver(obs)
	defer st.Raft.DeregisterObserver(obs)

	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case o := <-obsCh:
			if lo := o.Data.(raft.LeaderObservation); lo.LeaderID != "" {
				leaderChanges.Inc()
			}
		case <-tick.C:
			stats := st.Raft.Stats()
			raftState.Set(float64(st.Raft.State()))
			raftTerm.Set(parseStat(stats, "term", logger))
			raftCommitIndex.Set(parseStat(stats, "commit_index", logger))
			raftAppliedIndex.Set(parseStat(stats, "applied_index", logger))
			if st.ReadReady() {
				readReady.Set(1)
			} else {
				readReady.Set(0)
			}
		}
	}
}

// parseStat reads one number from raft.Stats(), which returns strings.
func parseStat(stats map[string]string, name string, logger *slog.Logger) float64 {
	v, err := strconv.ParseUint(stats[name], 10, 64)
	if err != nil {
		logger.Warn("raft stat not a number", "stat", name, "value", stats[name])
		return 0
	}
	return float64(v)
}
