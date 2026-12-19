package fsm

import (
	"reflect"
	"testing"

	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"

	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

// applyCmd marshals cmd, wraps it in a raft.Log like Raft would, applies it,
// and returns the Result. It fails the test if anything goes wrong.
func applyCmd(t *testing.T, f *FSM, cmd *kvpb.Command) Result {
	t.Helper()
	b, err := proto.Marshal(cmd)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	out := f.Apply(&raft.Log{Data: b})
	res, ok := out.(Result)
	if !ok {
		t.Fatalf("Apply returned %T, want Result", out)
	}
	return res
}

// Two clients race to create the same key: only the first wins, and the
// second CAS changes nothing.
func TestCASExpectAbsentTwoClients(t *testing.T) {
	f := New()
	cas := kvpb.CommandType_COMMAND_TYPE_CAS

	r1 := applyCmd(t, f, &kvpb.Command{Type: cas, Key: "k", ExpectAbsent: true, Value: "from-c1", ClientId: "c1", Seq: 1})
	if r1.Status != kvpb.Status_OK {
		t.Fatalf("c1: got %v, want OK", r1.Status)
	}

	r2 := applyCmd(t, f, &kvpb.Command{Type: cas, Key: "k", ExpectAbsent: true, Value: "from-c2", ClientId: "c2", Seq: 1})
	if r2.Status != kvpb.Status_CAS_FAILED {
		t.Fatalf("c2: got %v, want CAS_FAILED", r2.Status)
	}

	if got := f.data["k"]; got != "from-c1" {
		t.Fatalf("data[k] = %q, want %q", got, "from-c1")
	}
}

func TestDuplicateSeqNotReapplied(t *testing.T) {
	f := New()
	put := kvpb.CommandType_COMMAND_TYPE_PUT

	r1 := applyCmd(t, f, &kvpb.Command{Type: put, Key: "k", Value: "v1", ClientId: "c1", Seq: 1})
	if r1.Status != kvpb.Status_OK {
		t.Fatalf("c1: got %v, want OK", r1.Status)
	}

	r2 := applyCmd(t, f, &kvpb.Command{Type: put, Key: "k", Value: "v2", ClientId: "c1", Seq: 1})
	if r2.Status != kvpb.Status_OK {
		t.Fatalf("c1 duplicate seq: got %v, want OK", r2.Status)
	}

	if got := f.data["k"]; got != "v1" {
		t.Fatalf("data[k] = %q, want %q", got, "v1")
	}
}

func TestSnapshotRestoreEqualState(t *testing.T) {
	f1 := New()
	put := kvpb.CommandType_COMMAND_TYPE_PUT
	cas := kvpb.CommandType_COMMAND_TYPE_CAS
	applyCmd(t, f1, &kvpb.Command{Type: put, Key: "k1", Value: "v1", ClientId: "a", Seq: 1})
	applyCmd(t, f1, &kvpb.Command{Type: put, Key: "k2", Value: "v2", ClientId: "a", Seq: 2})
	applyCmd(t, f1, &kvpb.Command{Type: cas, Key: "k1", Expected: "wrong", Value: "x", ClientId: "b", Seq: 1})

	snap, err := f1.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	store := raft.NewInmemSnapshotStore()

	sink, err := store.Create(raft.SnapshotVersionMax, 1, 1, raft.Configuration{}, 1, nil)
	if err != nil {
		t.Fatalf("create snapshot: %v", err)
	}

	if err := snap.Persist(sink); err != nil {
		t.Fatalf("persist snapshot: %v", err)
	}

	snap.Release()

	_, rc, err := store.Open(sink.ID())
	if err != nil {
		t.Fatalf("open snapshot: %v", err)
	}

	f2 := New()
	if err := f2.Restore(rc); err != nil {
		t.Fatalf("restore snapshot: %v", err)
	}

	if !reflect.DeepEqual(f1.data, f2.data) {
		t.Fatalf("data mismatch after restore: got %v, want %v", f2.data, f1.data)
	}
	if !reflect.DeepEqual(f1.dedupe, f2.dedupe) {
		t.Fatalf("dedupe mismatch after restore: got %v, want %v", f2.dedupe, f1.dedupe)
	}

	// Sanity check only: this CAS fails whether or not dedupe survived, since
	// "wrong" never matches. The Put retry below is what proves dedupe survived.
	casB := &kvpb.Command{
		Type:     kvpb.CommandType_COMMAND_TYPE_CAS,
		Key:      "k1",
		Expected: "wrong",
		Value:    "x",
		ClientId: "b",
		Seq:      1,
	}

	got := applyCmd(t, f2, casB)
	if got.Status != kvpb.Status_CAS_FAILED {
		t.Errorf("retry of b seq 1 on restored FSM: status = %v, want %v", got.Status, kvpb.Status_CAS_FAILED)
	}

	if !reflect.DeepEqual(f1.data, f2.data) {
		t.Fatalf("data mismatch after retry on restored FSM: got %v, want %v", f2.data, f1.data)
	}

	retryA := &kvpb.Command{
		Type:     kvpb.CommandType_COMMAND_TYPE_PUT,
		Key:      "k2",
		Value:    "CHANGED",
		ClientId: "a",
		Seq:      2,
	}
	if got := applyCmd(t, f2, retryA); got.Status != kvpb.Status_OK {
		t.Errorf("retry of a seq 2 on restored FSM: status = %v, want cached OK", got.Status)
	}

	if got := f2.data["k2"]; got != "v2" {
		t.Errorf("retry of a seq 2 on restored FSM: data[k2] = %q, want %q", got, "v2")
	}
}

// Determinism: the same commands applied in the same order to two FSMs give the
// same results and the same state. Catches Apply depending on clocks, randomness
// or Go's random map iteration order.
func TestSameCommandsSameState(t *testing.T) {
	cmds := []*kvpb.Command{
		{Type: kvpb.CommandType_COMMAND_TYPE_PUT, Key: "k1", Value: "v1", ClientId: "a", Seq: 1},
		{Type: kvpb.CommandType_COMMAND_TYPE_PUT, Key: "k2", Value: "v2", ClientId: "a", Seq: 2},
		{Type: kvpb.CommandType_COMMAND_TYPE_CAS, Key: "k1", Value: "v9", Expected: "v1", ClientId: "b", Seq: 1},
		{Type: kvpb.CommandType_COMMAND_TYPE_CAS, Key: "k1", Value: "v1", Expected: "x", ClientId: "b", Seq: 2},
		{Type: kvpb.CommandType_COMMAND_TYPE_CAS, Key: "k3", ExpectAbsent: true, Value: "v3", ClientId: "a", Seq: 3},
		// Retry: a's seq 3 was the CAS above, so this returns its cached result and does NOT delete k2.
		{Type: kvpb.CommandType_COMMAND_TYPE_DELETE, Key: "k2", ClientId: "a", Seq: 3},
		{Type: kvpb.CommandType_COMMAND_TYPE_DELETE, Key: "k2", ClientId: "a", Seq: 4},
		// Plain retry of seq 4.
		{Type: kvpb.CommandType_COMMAND_TYPE_DELETE, Key: "k2", ClientId: "a", Seq: 4},
		// Stale: a is at seq 4, so this returns Err and changes nothing.
		{Type: kvpb.CommandType_COMMAND_TYPE_PUT, Key: "k1", Value: "stale", ClientId: "a", Seq: 2},
	}

	f1 := New()
	f2 := New()
	for i, cmd := range cmds {
		r1 := applyCmd(t, f1, cmd)
		r2 := applyCmd(t, f2, cmd)
		// Not r1 != r2: each FSM builds its own error value, so two equal
		// errors are different objects. Compare status and "did it fail".
		if r1.Status != r2.Status || (r1.Err == nil) != (r2.Err == nil) {
			t.Errorf("step %d (%v): results differ: f1 = %+v, f2 = %+v", i, cmd, r1, r2)
		}
	}

	if !reflect.DeepEqual(f1.data, f2.data) {
		t.Errorf("FSMs have different data after same commands: got %v, want %v", f2.data, f1.data)
	}
	if !reflect.DeepEqual(f1.dedupe, f2.dedupe) {
		t.Errorf("FSMs have different dedupe tables after same commands: got %v, want %v", f2.dedupe, f1.dedupe)
	}
}

func TestGetEmptyValueVsMissingKey(t *testing.T) {
	f := New()
	put := kvpb.CommandType_COMMAND_TYPE_PUT

	applyCmd(t, f, &kvpb.Command{Type: put, Key: "k1", Value: "", ClientId: "a", Seq: 1})

	if got, ok := f.Get("k1"); !ok || got != "" {
		t.Errorf("Get(k1) = %q, %v; want \"\", true", got, ok)
	}

	if got, ok := f.Get("k2"); ok || got != "" {
		t.Errorf("Get(k2) = %q, %v; want \"\", false", got, ok)
	}
}
