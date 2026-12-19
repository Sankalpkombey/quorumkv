package fsm

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"

	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

// Sentinel errors carried in Result.Err. Apply wraps them with %w and the log
// index; callers test them with errors.Is.
var (
	ErrStaleSeq       = errors.New("stale seq: outcome unknown")
	ErrInvalidCommand = errors.New("invalid command: unknown type or missing fields")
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

// snapshot is a frozen copy of the FSM state, taken under the lock in Snapshot().
// Persist writes it out later, while Apply keeps running.
type snapshot struct {
	MapData     map[string]string
	DedupeTable map[string]dedupeEntry
}

// snapshotFile is the on-disk JSON format (D6). encoding/json only sees exported
// fields, so the state is converted into these types before encoding.
type snapshotFile struct {
	Data   map[string]string          `json:"data"`
	Dedupe map[string]dedupeFileEntry `json:"dedupe"`
}

type dedupeFileEntry struct {
	Seq    uint64      `json:"seq"`
	Status kvpb.Status `json:"status"`
	Value  string      `json:"value"`
}

var _ raft.FSMSnapshot = (*snapshot)(nil) // compile-time check: *snapshot implements raft.FSMSnapshot
var _ raft.FSM = (*FSM)(nil)              // compile-time check: *FSM implements raft.FSM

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
		return Result{Err: fmt.Errorf("log index %d: %w: %v", l.Index, ErrInvalidCommand, err)}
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
			return Result{Err: fmt.Errorf("log index %d: seq %d < last %d: %w", l.Index, cmd.Seq, entry.seq, ErrStaleSeq)}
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
		return Result{Err: fmt.Errorf("log index %d: type %v: %w", l.Index, cmd.Type, ErrInvalidCommand)}
	}

	// Every applied command is recorded, whatever its status (CAS_FAILED and
	// NOT_FOUND too), so a retry gets this exact answer and is never re-run.
	f.dedupe[cmd.ClientId] = dedupeEntry{seq: cmd.Seq, result: result}
	return result
}

func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	snap := &snapshot{
		MapData:     make(map[string]string, len(f.data)),
		DedupeTable: make(map[string]dedupeEntry, len(f.dedupe)),
	}
	for k, v := range f.data {
		snap.MapData[k] = v
	}
	for k, v := range f.dedupe {
		snap.DedupeTable[k] = v
	}
	return snap, nil
}

// Persist writes the snapshot to sink as JSON. On any error it cancels the sink,
// so Raft discards the half-written snapshot instead of keeping it.
func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	file := snapshotFile{
		Data:   s.MapData,
		Dedupe: make(map[string]dedupeFileEntry, len(s.DedupeTable)),
	}
	for clientID, e := range s.DedupeTable {
		file.Dedupe[clientID] = dedupeFileEntry{Seq: e.seq, Status: e.result.Status, Value: e.result.Value}
	}

	if err := json.NewEncoder(sink).Encode(file); err != nil {
		sink.Cancel()
		return fmt.Errorf("write snapshot: %w", err)
	}
	return sink.Close()
}

// Release is called when Raft is done with this snapshot. It holds only
// in-memory copies, which the garbage collector frees, so there is nothing to do.
func (s *snapshot) Release() {}

func (f *FSM) Restore(r io.ReadCloser) error {
	defer r.Close()

	var file snapshotFile
	if err := json.NewDecoder(r).Decode(&file); err != nil {
		return fmt.Errorf("read snapshot: %w", err)
	}

	newData := make(map[string]string, len(file.Data))
	for k, v := range file.Data {
		newData[k] = v
	}

	newDedupe := make(map[string]dedupeEntry, len(file.Dedupe))
	for clientID, e := range file.Dedupe {
		newDedupe[clientID] = dedupeEntry{seq: e.Seq, result: Result{Status: e.Status, Value: e.Value}}
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	f.data, f.dedupe = newData, newDedupe

	return nil
}

func (f *FSM) Get(key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	v, ok := f.data[key]
	return v, ok
}
