// Package store builds one Raft node: the FSM plus Raft's log, stable and
// snapshot stores and its TCP transport.
//
// Phase 2a: setup only. The read/write path (leader checks, raft.Apply,
// VerifyLeader) is Phase 2b.
package store

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"google.golang.org/protobuf/proto"

	"github.com/Sankalpkombey/quorumkv/internal/fsm"
	"github.com/Sankalpkombey/quorumkv/internal/shard"
	"github.com/Sankalpkombey/quorumkv/proto/kvpb"
)

// applyEnqueueTimeout limits how long Write waits for Raft to accept a command.
// It does not limit how long the commit takes.
const applyEnqueueTimeout = 500 * time.Millisecond

// ErrNotReady means this node is leader but has not finished its per-term
// read barrier yet (D2). The read changed nothing; the caller retries.
var ErrNotReady = errors.New("not ready: leader barrier not yet complete")

// ErrWrongGroup means the key's shard belongs to another group (D15). It is
// checked before Raft, so the request changed nothing on any node.
var ErrWrongGroup = errors.New("wrong group: this node does not own the key's shard")

// Config is everything one node needs to start.
type Config struct {
	NodeID        string // unique within the group, e.g. "a1"
	Group         string // Raft group name, e.g. "A"; used in logs
	RaftBind      string // where Raft listens, e.g. "0.0.0.0:7000"
	RaftAdvertise string // how other nodes reach it, e.g. "a1:7000"
	DataDir       string // raft.db and snapshots/ live here
	Bootstrap     bool   // only the group's first node, only on its first start

	// Snapshot settings (hashicorp/raft defaults: 8192, 120s, 10240).
	// Every SnapshotInterval (plus random jitter) Raft checks whether at least
	// SnapshotThreshold entries were added since the last snapshot; if so it
	// takes one and deletes older log entries, keeping the last TrailingLogs
	// so a slightly lagging follower can still catch up from the log.
	SnapshotThreshold uint64
	SnapshotInterval  time.Duration
	TrailingLogs      uint64

	// Shards is the static shard map (D15). The store uses this group's node
	// addresses for leader hints (D10) and the shard owners for WRONG_GROUP.
	Shards *shard.Map

	// UnsafeReads skips VerifyLeader in Read, so a leader answers from its own
	// state without first confirming with a majority that it is still leader.
	// It exists only for Phase 7, to produce a real stale read from a deposed
	// leader that hasn't noticed yet. NEVER ENABLE IN PRODUCTION: it breaks the
	// guarantee that every read returns the latest acknowledged value.
	UnsafeReads bool
}

// Store is a running Raft node and the FSM it drives.
type Store struct {
	Raft *raft.Raft
	FSM  *fsm.FSM

	bolt      *raftboltdb.BoltStore // closed after Raft shuts down
	group     string
	shards    *shard.Map
	nodeAddrs map[string]string // this group's node ID -> gRPC address
	logger    hclog.Logger
	// unsafeReads: see Config.UnsafeReads (Phase 7 only).
	unsafeReads bool

	// readyTerm is the term whose barrier has completed; 0 means not ready for reads.
	// Written only by watchLeadership, read by gRPC goroutines.
	readyTerm atomic.Uint64
	// done is closed by Close to stop watchLeadership. closeOnce makes a second
	// Close safe: closing a closed channel panics.
	done      chan struct{}
	closeOnce sync.Once
}

const (
	snapshotsRetained = 2                // how many snapshot files to keep on disk
	transportPool     = 3                // pooled TCP connections per peer
	transportTimeout  = 10 * time.Second // I/O deadline for one Raft RPC
	barrierTimeout    = 5 * time.Second  // barrierTimeout limits how long the barrier waits to start (not to finish)
)

// New opens (or creates) the node's on-disk state and starts Raft.
func New(cfg Config) (*Store, error) {
	// hashicorp/raft logs through hclog; JSON keeps it in line with our slog output.
	logger := hclog.New(&hclog.LoggerOptions{
		Name:       "raft",
		Level:      hclog.Info,
		Output:     os.Stdout,
		JSONFormat: true,
	}).With("node", cfg.NodeID, "group", cfg.Group)

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}

	// One BoltDB file serves as both the log store (the entries) and the
	// stable store (current term and vote, which must survive a restart).
	bolt, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
	if err != nil {
		return nil, fmt.Errorf("open raft.db: %w", err)
	}

	snaps, err := raft.NewFileSnapshotStoreWithLogger(cfg.DataDir, snapshotsRetained, logger)
	if err != nil {
		bolt.Close()
		return nil, fmt.Errorf("open snapshot store: %w", err)
	}

	// The advertise address is stored in the Raft configuration on disk, so it
	// must be something other nodes can dial: a name or a real IP, never an
	// empty or "any" host like 0.0.0.0 (D13).
	host, _, err := net.SplitHostPort(cfg.RaftAdvertise)
	if err != nil || host == "" || net.ParseIP(host) != nil && net.ParseIP(host).IsUnspecified() {
		bolt.Close()
		return nil, fmt.Errorf("raft advertise address %q must be host:port with a dialable host", cfg.RaftAdvertise)
	}
	stream, err := newNameStreamLayer(cfg.RaftBind, cfg.RaftAdvertise)
	if err != nil {
		bolt.Close()
		return nil, fmt.Errorf("start raft transport on %q: %w", cfg.RaftBind, err)
	}
	transport := raft.NewNetworkTransportWithLogger(stream, transportPool, transportTimeout, logger)

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.NodeID)
	rc.Logger = logger
	rc.SnapshotThreshold = cfg.SnapshotThreshold
	rc.SnapshotInterval = cfg.SnapshotInterval
	rc.TrailingLogs = cfg.TrailingLogs

	f := fsm.New()
	r, err := raft.NewRaft(rc, f, bolt, bolt, snaps, transport)
	if err != nil {
		transport.Close()
		bolt.Close()
		return nil, fmt.Errorf("start raft: %w", err)
	}

	if cfg.Bootstrap {
		// A cluster whose only member is this node. On a restart the data dir
		// already has state, Raft returns ErrCantBootstrap, and we carry on.
		boot := raft.Configuration{Servers: []raft.Server{{
			ID:      rc.LocalID,
			Address: transport.LocalAddr(),
		}}}
		if err := r.BootstrapCluster(boot).Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
			r.Shutdown()
			return nil, fmt.Errorf("bootstrap: %w", err)
		}
	}

	s := &Store{Raft: r, FSM: f, bolt: bolt, group: cfg.Group, shards: cfg.Shards, nodeAddrs: cfg.Shards.Nodes(cfg.Group), logger: logger, unsafeReads: cfg.UnsafeReads, done: make(chan struct{})}
	go s.watchLeadership()
	return s, nil
}

// Close stops Raft, waits for it to finish, then closes raft.db.
func (s *Store) Close() error {
	// Stop watchLeadership first, so it never calls Barrier on a stopping Raft.
	s.closeOnce.Do(func() { close(s.done) })
	if err := s.Raft.Shutdown().Error(); err != nil {
		return fmt.Errorf("raft shutdown: %w", err)
	}
	return s.bolt.Close()
}

// Write replicates cmd through Raft and returns the FSM's Result once the
// entry is committed and applied on this node. Raft's errors are wrapped with
// %w so callers can sort them with errors.Is (see D11).
func (s *Store) Write(cmd *kvpb.Command) (fsm.Result, error) {
	// Group first (D15): wrong on every node of this group, so any node answers.
	if err := s.checkGroup(cmd.GetKey()); err != nil {
		return fsm.Result{}, err
	}

	// fast path: skip doomed work. Not a guarantee; Error() below catches the rest
	if s.Raft.State() != raft.Leader {
		return fsm.Result{}, raft.ErrNotLeader
	}

	b, err := proto.Marshal(cmd)
	if err != nil {
		return fsm.Result{}, fmt.Errorf("marshal command: %w", err)
	}

	future := s.Raft.Apply(b, applyEnqueueTimeout)
	if err := future.Error(); err != nil {
		return fsm.Result{}, fmt.Errorf("apply command: %w", err)
	}

	resp := future.Response()
	res, ok := resp.(fsm.Result)
	if !ok {
		return fsm.Result{}, fmt.Errorf("unexpected response type: %T", resp)
	}

	return res, nil
}

// watchLeadership keeps readyTerm in step with leadership (D2). It is the
// only reader of LeaderCh(): a second reader would split the signals.
// Every signal clears readyTerm. On becoming leader it runs a Barrier, so the
// FSM holds every committed entry, and only then marks that term ready.
func (s *Store) watchLeadership() {
	ch := s.Raft.LeaderCh()
	for {
		select {
		case <-s.done:
			return
		case isLeader := <-ch:
			// Every leadership change starts from "not ready". While readyTerm
			// doesn't match the current term, reads are rejected with Unavailable.
			s.readyTerm.Store(0)
			if !isLeader {
				continue
			}

			// Read the term BEFORE the barrier, so we only ever mark ready a term
			// whose barrier actually ran.
			term := s.Raft.CurrentTerm()

			// Wait until every earlier log entry has been applied to the FSM.
			if err := s.Raft.Barrier(barrierTimeout).Error(); err != nil {
				s.logger.Warn("read barrier failed", "term", term, "error", err)
				continue
			}

			// Leadership may have been lost, or lost and regained in a newer term,
			// while the barrier ran. Signals can collapse, so check the actual state.
			if s.Raft.State() != raft.Leader || s.Raft.CurrentTerm() != term {
				continue
			}
			s.readyTerm.Store(term)
			s.logger.Info("ready for reads", "term", term)
		}
	}
}

// Read is the linearizable read path (D2): confirm leadership with a quorum,
// then confirm this term's barrier has finished, then read local state.
// The term check must come after VerifyLeader (see D2).
func (s *Store) Read(key string) (string, bool, error) {
	// Group first (D15): rejects before VerifyLeader's round trip to a majority.
	if err := s.checkGroup(key); err != nil {
		return "", false, err
	}

	// VerifyLeader asks a majority whether this node is still leader (D2). With
	// unsafeReads (Phase 7 only, never in production) it is skipped, and the
	// check below only proves this node *believes* it leads the current term.
	if !s.unsafeReads {
		if err := s.Raft.VerifyLeader().Error(); err != nil {
			return "", false, fmt.Errorf("verify leader: %w", err)
		}
	}

	if ready, cur := s.readyTerm.Load(), s.Raft.CurrentTerm(); ready != cur {
		return "", false, fmt.Errorf("leader term %d, ready term %d: %w", cur, ready, ErrNotReady)
	}

	v, ok := s.FSM.Get(key)
	return v, ok, nil
}

// ReadReady reports whether Read's local checks would pass right now: this node
// leads the current term and that term's barrier has finished (D2). It does not
// run VerifyLeader. For the qkv_read_ready metric only (D23), not for serving.
func (s *Store) ReadReady() bool {
	ready := s.readyTerm.Load()
	return ready != 0 && ready == s.Raft.CurrentTerm() && s.Raft.State() == raft.Leader
}

// checkGroup returns ErrWrongGroup, wrapped with the key's shard and its
// owner for the logs, if this node's group does not own the key.
func (s *Store) checkGroup(key string) error {
	sh, owner := s.shards.GroupOf(key)
	if owner != s.group {
		return fmt.Errorf("%w: key %q is in shard %d, owned by group %q, not %q", ErrWrongGroup, key, sh, owner, s.group)
	}
	return nil
}
