// Package metrics holds what nodes and routers share for Prometheus (D23):
// the histogram buckets, the HTTP endpoint, and small helpers that turn a gRPC
// reply into a bounded label value.
//
// Label rule (D23): only method, status/outcome, group and reason. Never keys,
// client ids, seqs, request ids, values, leader addresses or error text: each
// distinct label value is a new time series, and those sets are unbounded.
package metrics

import (
	"errors"
	"log/slog"
	"net/http"
	"path"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

// LatencyBuckets are the request-latency histogram buckets in seconds, the same
// on nodes and routers so the two can be compared (D23).
var LatencyBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

// AttemptBuckets are the router's attempts-per-request buckets (D23; D16 allows 10).
var AttemptBuckets = []float64{1, 2, 3, 4, 5, 7, 10}

// Serve exposes /metrics on addr in the background. A failure is logged, not
// fatal: a node without metrics still serves requests.
func Serve(addr string, logger *slog.Logger) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		logger.Info("metrics listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server failed", "addr", addr, "err", err)
		}
	}()
}

// Method turns a gRPC full method name ("/quorumkv.KV/Put") into "Put".
func Method(fullMethod string) string { return path.Base(fullMethod) }

// Outcome is the label for a reply: the API status ("OK", "NOT_LEADER", ...) if
// the call returned normally, else the gRPC code name ("Unavailable",
// "DeadlineExceeded", ...). Both sets are fixed, so the label stays bounded.
func Outcome(resp any, err error) string {
	if err != nil {
		return status.Code(err).String()
	}
	if r, ok := resp.(interface{ GetStatus() kvpb.Status }); ok {
		return r.GetStatus().String()
	}
	return "OK"
}

// Outcomes is every outcome/status label value the code is expected to produce:
// each API status except STATUS_UNSPECIFIED, plus the gRPC codes the nodes and
// routers return (D11, D16) and Canceled (a client that gave up). Used to create
// every series at startup with a 0, so a panel shows 0 instead of "No data"
// before the first error. A value outside this list is still recorded; its
// series just appears on first use.
func Outcomes() []string {
	out := make([]string, 0, len(kvpb.Status_name)+len(grpcOutcomes))
	for n := int32(1); n < int32(len(kvpb.Status_name)); n++ {
		out = append(out, kvpb.Status(n).String())
	}
	for _, c := range grpcOutcomes {
		out = append(out, c.String())
	}
	return out
}

var grpcOutcomes = []codes.Code{
	codes.InvalidArgument, codes.Unavailable, codes.DeadlineExceeded,
	codes.Aborted, codes.Internal, codes.Canceled,
}

// Methods lists the method names (the label values Method returns) of the
// given gRPC services.
func Methods(services ...*grpc.ServiceDesc) []string {
	var out []string
	for _, sd := range services {
		for _, m := range sd.Methods {
			out = append(out, m.MethodName)
		}
	}
	return out
}
