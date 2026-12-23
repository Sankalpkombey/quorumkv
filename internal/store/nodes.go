package store

// LeaderHint returns the current leader's gRPC address, or "" if there is no
// known leader or its ID is missing from the node map.
func (s *Store) LeaderHint() string {
	_, id := s.Raft.LeaderWithID()
	if id == "" {
		return ""
	}
	return s.nodeAddrs[string(id)]
}
