package main

import (
	"errors"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Sankalpkombey/quorumkv/internal/metrics"
	"github.com/Sankalpkombey/quorumkv/internal/shard"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

// Only retryable attempts get a reason, and every reason comes from a fixed set (D23).
func TestRetryReason(t *testing.T) {
	cases := []struct {
		name  string
		reply any
		err   error
		want  string
	}{
		{"ok", &kvpb.PutResponse{Status: kvpb.Status_OK}, nil, ""},
		{"cas failed is final", &kvpb.CompareAndSetResponse{Status: kvpb.Status_CAS_FAILED}, nil, ""},
		{"wrong group is final", &kvpb.GetResponse{Status: kvpb.Status_WRONG_GROUP}, nil, ""},
		{"not leader, hint", &kvpb.PutResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: "a1:50051"}, nil, "not_leader_hint"},
		{"not leader, no hint", &kvpb.GetResponse{Status: kvpb.Status_NOT_LEADER}, nil, "not_leader"},
		{"transport", &kvpb.PutResponse{}, status.Error(codes.Unavailable, "connection refused 10.0.0.3"), "Unavailable"},
		{"timeout", &kvpb.PutResponse{}, status.Error(codes.DeadlineExceeded, "x"), "DeadlineExceeded"},
	}
	for _, c := range cases {
		if got := retryReason(c.reply, c.err); got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}

// Outcome uses the API status or the gRPC code name, never the error text.
func TestOutcome(t *testing.T) {
	if got := metrics.Outcome(&kvpb.GetResponse{Status: kvpb.Status_NOT_FOUND}, nil); got != "NOT_FOUND" {
		t.Errorf("got %q", got)
	}
	if got := metrics.Outcome(nil, errors.New("dial a1:50051: refused")); got != "Unknown" {
		t.Errorf("plain error: got %q, want the code name Unknown", got)
	}
	if got := metrics.Method("/quorumkv.KV/CompareAndSet"); got != "CompareAndSet" {
		t.Errorf("method: got %q", got)
	}
}

// Every expected series exists with a 0 before any request (no "No data" panels),
// and only the bounded set: methods x groups x outcomes.
func TestInitRouterMetrics(t *testing.T) {
	shards, err := shard.Load("../../deploy/shards.local.json")
	if err != nil {
		t.Fatal(err)
	}
	initRouterMetrics(shards)

	// series counts and value sums per metric name, from the default registry
	fams, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	count, sum := map[string]int{}, map[string]float64{}
	for _, f := range fams {
		for _, m := range f.GetMetric() {
			count[f.GetName()]++
			sum[f.GetName()] += m.GetCounter().GetValue()
		}
	}

	groups := len(shards.Groups())
	if got, want := count["qkv_router_requests_total"], len(metrics.Methods(&kvpb.KV_ServiceDesc))*groups*len(metrics.Outcomes()); got != want {
		t.Errorf("request series: got %d, want %d", got, want)
	}
	if got, want := count["qkv_router_retries_total"], groups*len(retryReasons); got != want {
		t.Errorf("retry series: got %d, want %d", got, want)
	}
	for _, name := range []string{"qkv_router_requests_total", "qkv_router_retries_total"} {
		if sum[name] != 0 {
			t.Errorf("%s: values sum to %v, want all 0", name, sum[name])
		}
	}
}

// Outcomes covers every API status except UNSPECIFIED, and the gRPC codes we return.
func TestOutcomes(t *testing.T) {
	got := strings.Join(metrics.Outcomes(), ",")
	want := "OK,NOT_FOUND,NOT_LEADER,WRONG_GROUP,CAS_FAILED,InvalidArgument,Unavailable,DeadlineExceeded,Aborted,Internal,Canceled"
	if got != want {
		t.Errorf("Outcomes() = %s\nwant          %s", got, want)
	}
}
