package main

import (
	"math"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// checkFile loads a fixture and runs the full check.
func checkFile(t *testing.T, path string) porcupine.CheckResult {
	t.Helper()
	ops, _, err := LoadHistory(path)
	if err != nil {
		t.Fatal(err)
	}
	return porcupine.CheckOperationsTimeout(kvModel, ops, time.Minute)
}

// Phase 7's stale reads must be caught (D21).
func TestStaleReadFails(t *testing.T) {
	if got := checkFile(t, "testdata/stale-read.jsonl"); got != porcupine.Illegal {
		t.Fatalf("stale-read: got %s, want Illegal", got)
	}
}

// A correct run with 19 unknown writes must pass (D21, D22).
func TestKillTwoPasses(t *testing.T) {
	if got := checkFile(t, "testdata/kill-two.jsonl.gz"); got != porcupine.Ok {
		t.Fatalf("kill-two: got %s, want Ok", got)
	}
}

// Each Step case on its own: legal or not, and the state after.
func TestStep(t *testing.T) {
	absent := kvState{}
	has := func(v string) kvState { return kvState{present: true, value: v} }
	get := Input{Op: "get", Key: "k"}
	put := Input{Op: "put", Key: "k", Value: "n"}
	cas := Input{Op: "cas", Key: "k", Expected: "e", Value: "n"}
	casAbs := Input{Op: "cas", Key: "k", ExpectAbsent: true, Value: "n"}
	ok := Output{Status: "OK"}
	unknown := Output{Unknown: true}

	cases := []struct {
		name  string
		state kvState
		in    Input
		out   Output
		legal bool
		next  kvState
	}{
		{"get sees value", has("v"), get, Output{Status: "OK", Value: "v"}, true, has("v")},
		{"get stale value", has("v"), get, Output{Status: "OK", Value: "old"}, false, has("v")},
		{"get empty value is not absent", has(""), get, Output{Status: "NOT_FOUND"}, false, has("")},
		{"get not found on absent", absent, get, Output{Status: "NOT_FOUND"}, true, absent},
		{"get value on absent (phantom)", absent, get, Output{Status: "OK", Value: "v"}, false, absent},
		{"put", absent, put, ok, true, has("n")},
		{"unknown put applies if placed", has("v"), put, unknown, true, has("n")},
		{"cas match", has("e"), cas, ok, true, has("n")},
		{"cas OK but mismatch", has("x"), cas, ok, false, has("x")},
		{"cas failed on mismatch", has("x"), cas, Output{Status: "CAS_FAILED"}, true, has("x")},
		{"cas failed but matched", has("e"), cas, Output{Status: "CAS_FAILED"}, false, has("e")},
		{"cas failed on absent (must be NOT_FOUND)", absent, cas, Output{Status: "CAS_FAILED"}, false, absent},
		{"cas not found on absent", absent, cas, Output{Status: "NOT_FOUND"}, true, absent},
		{"cas not found but present", has("x"), cas, Output{Status: "NOT_FOUND"}, false, has("x")},
		{"cas expect_absent on absent", absent, casAbs, ok, true, has("n")},
		{"cas expect_absent but present", has("x"), casAbs, Output{Status: "CAS_FAILED"}, true, has("x")},
		{"cas expect_absent never NOT_FOUND", absent, casAbs, Output{Status: "NOT_FOUND"}, false, absent},
		{"unknown cas, condition holds", has("e"), cas, unknown, true, has("n")},
		{"unknown cas, condition false", has("x"), cas, unknown, true, has("x")},
	}
	for _, c := range cases {
		legal, next := step(c.state, c.in, c.out)
		if legal != c.legal || (legal && next.(kvState) != c.next) {
			t.Errorf("%s: got (%v, %+v), want (%v, %+v)", c.name, legal, next, c.legal, c.next)
		}
	}
}

// An unknown write that nobody saw may be placed last (= never applied).
func TestUnknownWriteNeverSeen(t *testing.T) {
	ops := []porcupine.Operation{
		{ClientId: 0, Input: Input{Op: "put", Key: "k", Value: "a"}, Call: 0, Output: Output{Status: "OK"}, Return: 10},
		{ClientId: 1, Input: Input{Op: "put", Key: "k", Value: "b"}, Call: 5, Output: Output{Unknown: true}, Return: math.MaxInt64},
		{ClientId: 0, Input: Input{Op: "get", Key: "k"}, Call: 20, Output: Output{Status: "OK", Value: "a"}, Return: 30},
	}
	if !porcupine.CheckOperations(kvModel, ops) {
		t.Fatal("unknown put that was never seen made a correct history fail")
	}
}
