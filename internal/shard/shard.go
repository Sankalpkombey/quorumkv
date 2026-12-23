// Package shard maps keys to shards and shards to Raft groups.
//
// shard = fnv1a32(key) % NumShards. The shard -> group assignment and every
// group's node addresses come from one static file (deploy/shards.json, D15),
// so every node and router computes the same owner for a key.
package shard

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"sort"
	"strconv"
)

// NumShards is fixed: changing it moves almost every key to another shard.
const NumShards = 8

// Of returns the key's shard, in [0, NumShards).
//
// FNV-1a 32-bit is fixed by its spec, unlike Go's built-in map hash, which is
// seeded randomly per process. Every process gets the same answer.
func Of(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key)) // never returns an error
	return int(h.Sum32() % NumShards)
}

// Map is the parsed shards.json: which group owns each shard, and the gRPC
// address of every node in every group.
type Map struct {
	owner  [NumShards]string            // shard -> group
	groups map[string]map[string]string // group -> node ID -> gRPC address
}

// file is the on-disk format:
//
//	{"shards": {"0": "A", ..., "7": "B"},
//	 "groups": {"A": {"a1": "a1:50051", ...}, "B": {...}}}
type file struct {
	Shards map[string]string            `json:"shards"`
	Groups map[string]map[string]string `json:"groups"`
}

// Load reads and validates a shard map. It fails unless every shard 0..7 is
// assigned, every assigned group is listed under "groups", and every group
// has at least one node.
func Load(path string) (*Map, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read shard map: %w", err)
	}
	var f file
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, fmt.Errorf("parse shard map %s: %w", path, err)
	}
	return build(f)
}

func build(f file) (*Map, error) {
	m := &Map{groups: f.Groups}
	for k, g := range f.Shards {
		n, err := strconv.Atoi(k)
		if err != nil || n < 0 || n >= NumShards {
			return nil, fmt.Errorf("shard map: shard %q is not a number in 0..%d", k, NumShards-1)
		}
		m.owner[n] = g
	}
	for n, g := range m.owner {
		if g == "" {
			return nil, fmt.Errorf("shard map: shard %d has no group", n)
		}
		if len(f.Groups[g]) == 0 {
			return nil, fmt.Errorf("shard map: shard %d belongs to group %q, which has no nodes", n, g)
		}
	}
	return m, nil
}

// Owner returns the group that owns shard n.
func (m *Map) Owner(n int) string { return m.owner[n] }

// GroupOf returns the key's shard and the group that owns it.
func (m *Map) GroupOf(key string) (shard int, group string) {
	n := Of(key)
	return n, m.owner[n]
}

// Nodes returns a group's node ID -> gRPC address map (nil if unknown).
// Callers must not modify it.
func (m *Map) Nodes(group string) map[string]string { return m.groups[group] }

// Groups returns all group names, sorted.
func (m *Map) Groups() []string {
	gs := make([]string, 0, len(m.groups))
	for g := range m.groups {
		gs = append(gs, g)
	}
	sort.Strings(gs)
	return gs
}
