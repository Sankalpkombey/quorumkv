package store

import (
	"encoding/json"
	"fmt"
	"os"
)

// LoadNodeAddrs reads the static node map (D10): node ID -> gRPC address,
// e.g. {"a1": "a1:50051"}. Raft knows only Raft addresses; NOT_LEADER hints
// need the gRPC address, so they are looked up here by node ID.
func LoadNodeAddrs(path string) (map[string]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read node map: %w", err)
	}
	var addrs map[string]string
	if err := json.Unmarshal(b, &addrs); err != nil {
		return nil, fmt.Errorf("parse node map %s: %w", path, err)
	}
	return addrs, nil
}

// LeaderHint returns the current leader's gRPC address, or "" if there is no
// known leader or its ID is missing from the node map.
func (s *Store) LeaderHint() string {
	_, id := s.Raft.LeaderWithID()
	if id == "" {
		return ""
	}
	return s.nodeAddrs[string(id)]
}
