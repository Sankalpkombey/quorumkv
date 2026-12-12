package fsm

import (
	"fmt"
	"sync"

	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"

	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

type Result struct {
	Status kvpb.Status
	Value  string
	Err    error // set only when the entry could not be applied; such results are never stored in dedupe
}

type dedupeEntry struct {
	seq    uint64
	result Result
}

type FSM struct {
	mu     sync.Mutex // Raft calls Apply from one goroutine, but the gRPC Get handlers read data from their own goroutines at the same time, so both sides have to take the lock
	data   map[string]string
	dedupe map[string]dedupeEntry
}

func New() *FSM {
	return &FSM{
		data:   make(map[string]string),
		dedupe: make(map[string]dedupeEntry),
	}
}

// Apply applies one committed log entry. It must be deterministic: every node
// applies the same entries in the same order and must reach the same state.
// It never panics: a bad entry is in every node's log, so a panic would crash
// every node, and each restart would replay the entry and crash again.
func (f *FSM) Apply(l *raft.Log) interface{} {
	var cmd kvpb.Command
	if err := proto.Unmarshal(l.Data, &cmd); err != nil {
		return Result{Err: fmt.Errorf("log index %d: decode command: %w", l.Index, err)}
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if entry, ok := f.dedupe[cmd.ClientId]; ok {
		if cmd.Seq == entry.seq {
			// Retry of this client's last write: same answer, change nothing.
			return entry.result
		}
		if cmd.Seq < entry.seq {
			// Late retry of an older write: its result is gone, and applying it
			// now could overwrite a newer write. Change nothing.
			return Result{Err: fmt.Errorf("log index %d: stale seq %d, last applied seq is %d", l.Index, cmd.Seq, entry.seq)}
		}
	}

	var result Result
	switch cmd.Type {
	case kvpb.CommandType_COMMAND_TYPE_PUT:
		f.data[cmd.Key] = cmd.Value
		result.Status = kvpb.Status_OK

	case kvpb.CommandType_COMMAND_TYPE_DELETE:
		if _, ok := f.data[cmd.Key]; !ok {
			result.Status = kvpb.Status_NOT_FOUND
		} else {
			delete(f.data, cmd.Key)
			result.Status = kvpb.Status_OK
		}

	case kvpb.CommandType_COMMAND_TYPE_CAS:
		current, exists := f.data[cmd.Key]
		switch {
		case cmd.ExpectAbsent && exists:
			result.Status = kvpb.Status_CAS_FAILED
		case cmd.ExpectAbsent:
			f.data[cmd.Key] = cmd.Value // Command.value carries CAS's new value
			result.Status = kvpb.Status_OK
		case !exists:
			result.Status = kvpb.Status_NOT_FOUND
		case current != cmd.Expected:
			result.Status = kvpb.Status_CAS_FAILED
		default:
			f.data[cmd.Key] = cmd.Value
			result.Status = kvpb.Status_OK
		}

	default:
		// Includes COMMAND_TYPE_UNSPECIFIED. Not recorded in dedupe.
		return Result{Err: fmt.Errorf("log index %d: unknown command type %v", l.Index, cmd.Type)}
	}

	// Every applied command is recorded, whatever its status (CAS_FAILED and
	// NOT_FOUND too), so a retry gets this exact answer and is never re-run.
	f.dedupe[cmd.ClientId] = dedupeEntry{seq: cmd.Seq, result: result}
	return result
}
