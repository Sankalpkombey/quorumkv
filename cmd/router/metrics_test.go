package main

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Sankalpkombey/quorumkv/internal/metrics"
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
