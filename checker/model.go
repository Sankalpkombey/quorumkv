package main

// The KV model for Porcupine (D22).
//
// Porcupine tries to find an order for the operations that (1) respects real
// time: if A returned before B started, A comes first; and (2) is legal for
// this model, step by step, from Init. If no such order exists for some key,
// the history is not linearizable.

import (
	"fmt"
	"sort"

	"github.com/anishathalye/porcupine"
)

// kvState is one key's state. A plain struct (not a pointer) on purpose:
// Porcupine copies states freely, and comparing two of them is just ==.
// present tells "absent" apart from "present with value """ (empty values
// are allowed, D12).
type kvState struct {
	present bool
	value   string
}

// kvModel checks each key on its own (D22: linearizability is local).
var kvModel = porcupine.Model{
	Partition:         partitionByKey,
	Init:              func() interface{} { return kvState{} }, // every key starts absent (D22)
	Step:              step,
	Equal:             func(a, b interface{}) bool { return a.(kvState) == b.(kvState) },
	DescribeOperation: describeOperation,
	DescribeState: func(s interface{}) string {
		st := s.(kvState)
		if !st.present {
			return "absent"
		}
		return fmt.Sprintf("%q", st.value)
	},
}

// step says whether an operation with this output is legal in state s, and
// returns the state after it. It must be deterministic (same inputs, same
// answer), since Porcupine may call it many times while searching.
func step(state, input, output interface{}) (bool, interface{}) {
	s := state.(kvState)
	in := input.(Input)
	out := output.(Output)

	switch in.Op {
	case "get":
		// A read never changes the state; it is legal only if it saw the state.
		switch out.Status {
		case "OK":
			return s.present && s.value == out.Value, s
		case "NOT_FOUND":
			return !s.present, s
		}
		return false, s

	case "put":
		// Always legal, known or unknown outcome: the key now holds the value.
		return true, kvState{present: true, value: in.Value}

	case "cas":
		cond := s.present && s.value == in.Expected
		if in.ExpectAbsent {
			cond = !s.present
		}
		next := s
		if cond {
			next = kvState{present: true, value: in.Value}
		}
		if out.Unknown {
			// Deterministic (D22): if it reached the FSM here, the state decided
			// the result. "Never applied" is covered by Porcupine placing it last.
			return true, next
		}
		switch out.Status {
		case "OK":
			return cond, next
		case "NOT_FOUND":
			return !s.present && !in.ExpectAbsent, s
		case "CAS_FAILED":
			// Key exists with a different value, or exists when expect_absent.
			return s.present && !cond, s
		}
		return false, s
	}
	return false, s
}

// partitionByKey splits the history into one sub-history per key, in key
// order so the output is the same on every run.
func partitionByKey(history []porcupine.Operation) [][]porcupine.Operation {
	byKey := map[string][]porcupine.Operation{}
	for _, op := range history {
		k := op.Input.(Input).Key
		byKey[k] = append(byKey[k], op)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([][]porcupine.Operation, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, byKey[k])
	}
	return parts
}

// describeOperation is how an operation appears in the visualization.
func describeOperation(input, output interface{}) string {
	in := input.(Input)
	out := output.(Output)
	res := out.Status
	if out.Unknown {
		res = "?"
	} else if in.Op == "get" && out.Status == "OK" {
		res = fmt.Sprintf("%q", out.Value)
	}
	switch in.Op {
	case "put":
		return fmt.Sprintf("put(%q) -> %s", in.Value, res)
	case "cas":
		if in.ExpectAbsent {
			return fmt.Sprintf("cas(absent -> %q) -> %s", in.Value, res)
		}
		return fmt.Sprintf("cas(%q -> %q) -> %s", in.Expected, in.Value, res)
	}
	return "get() -> " + res
}
