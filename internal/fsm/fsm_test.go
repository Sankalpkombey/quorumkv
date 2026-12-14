package fsm

import (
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
