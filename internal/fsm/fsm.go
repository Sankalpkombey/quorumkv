package fsm

import (
	"sync"

	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

type Result struct {
	Status kvpb.Status
	Value  string
}

type dedupeEntry struct {
	seq    uint64
	result Result
}

type FSM struct {
	mu     sync.Mutex  // Raft calls Apply from one goroutine, but the gRPC Get handlers read data from their own goroutines at the same time, so both sides have to take the lock
	data   map[string]string
	dedupe map[string]dedupeEntry
}

func New() *FSM {
	return &FSM{
		data:   make(map[string]string),
		dedupe: make(map[string]dedupeEntry),
	}
}
