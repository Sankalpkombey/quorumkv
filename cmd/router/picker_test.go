package main

import "testing"

// These tests pin down picker's failed set (D16): a node whose attempt used up
// the whole per-attempt timeout is skipped for the rest of the request, unless
// every node has failed. p.next is set by hand so the order is predictable
// (newPicker starts at a random node).

var groupA = []string{"a1:50051", "a2:50051", "a3:50051"}

func pickerAt(nodes []string, next int) *picker {
	p := newPicker(nodes)
	p.next = next
	return p
}

func TestNextAddrRoundRobin(t *testing.T) {
	p := pickerAt(groupA, 0)
	got := []string{p.nextAddr(""), p.nextAddr(""), p.nextAddr(""), p.nextAddr("")}
	want := []string{"a1:50051", "a2:50051", "a3:50051", "a1:50051"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("call %d: got %q, want %q (all: %v)", i, got[i], want[i], got)
		}
	}
}

func TestNextAddrSkipsAvoid(t *testing.T) {
	p := pickerAt(groupA, 0) // a1 is next in order
	if got := p.nextAddr("a1:50051"); got != "a2:50051" {
		t.Fatalf("got %q, want a2 (a1 is avoid)", got)
	}
}

func TestUsable(t *testing.T) {
	p := pickerAt(groupA, 0)
	if !p.usable("a1:50051") {
		t.Fatal("a1 should be usable before markFailed")
	}
	p.markFailed("a1:50051")
	if p.usable("a1:50051") {
		t.Fatal("a1 should not be usable after markFailed")
	}
	if !p.usable("a2:50051") {
		t.Fatal("marking a1 must not affect a2")
	}
}

// The failover case: a3 (the old leader) is dead and has failed once. Even
// when round-robin would land on it next, nextAddr skips it.
func TestNextAddrSkipsFailed(t *testing.T) {
	p := pickerAt(groupA, 2) // a3 is next in order
	p.markFailed("a3:50051")
	for i := 0; i < 6; i++ {
		if got := p.nextAddr(""); got == "a3:50051" {
			t.Fatalf("call %d returned failed node a3", i)
		}
	}
}

// Failed and avoid together: with a3 failed and a1 just tried, the only
// choice is a2.
func TestNextAddrSkipsFailedAndAvoid(t *testing.T) {
	p := pickerAt(groupA, 0)
	p.markFailed("a3:50051")
	for i := 0; i < 4; i++ {
		if got := p.nextAddr("a1:50051"); got != "a2:50051" {
			t.Fatalf("call %d: got %q, want a2 (a1 avoid, a3 failed)", i, got)
		}
	}
}

// If every node has failed, nextAddr must still return something (the loop
// never gets stuck), and still avoids the node that was just tried.
func TestNextAddrAllFailedFallsBack(t *testing.T) {
	p := pickerAt(groupA, 0)
	for _, a := range groupA {
		p.markFailed(a)
	}
	for i := 0; i < 6; i++ {
		got := p.nextAddr("a2:50051")
		if got == "" {
			t.Fatalf("call %d returned an empty address", i)
		}
		if got == "a2:50051" {
			t.Fatalf("call %d returned avoid (a2) although other nodes exist", i)
		}
	}
}

// A one-node group always returns its only node, failed or avoided.
func TestNextAddrSingleNode(t *testing.T) {
	p := pickerAt([]string{"a1:50051"}, 0)
	p.markFailed("a1:50051")
	if got := p.nextAddr("a1:50051"); got != "a1:50051" {
		t.Fatalf("got %q, want the only node a1", got)
	}
}

// The fast-failing dead leader: "connection refused" is Unavailable, not a
// timeout. It makes the node suspect (hints naming it are ignored) but not
// failed (round-robin may still try it).
func TestHintIgnoredAfterFastTransportError(t *testing.T) {
	p := pickerAt(groupA, 0)
	p.markSuspect("a3:50051")
	if p.trustHint("a3:50051") {
		t.Fatal("a hint naming a suspect node must be ignored")
	}
	if !p.usable("a3:50051") {
		t.Fatal("suspect alone must not take a3 out of round-robin")
	}
	if !p.trustHint("a2:50051") {
		t.Fatal("marking a3 must not affect hints naming a2")
	}
}

// A node that timed out is both skipped and not trusted as a hint.
func TestHintIgnoredAfterTimeout(t *testing.T) {
	p := pickerAt(groupA, 0)
	p.markFailed("a1:50051")
	if p.trustHint("a1:50051") {
		t.Fatal("a hint naming a failed node must be ignored")
	}
}
