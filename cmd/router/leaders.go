package main

import "sync"

// leaderCache remembers each group's last known leader (D16). It is only a
// guess: a node's reply is always the truth. Shared by every request
// goroutine, so every method locks.
type leaderCache struct {
	mu      sync.Mutex
	leaders map[string]string // group -> leader's gRPC address
}

func newLeaderCache() *leaderCache {
	return &leaderCache{leaders: make(map[string]string)}
}

// get returns the group's cached leader, if any.
func (c *leaderCache) get(group string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	addr, ok := c.leaders[group]
	return addr, ok
}

// set records addr as the group's leader (after an OK-like reply from it, or
// a NOT_LEADER hint naming it).
func (c *leaderCache) set(group, addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leaders[group] = addr
}

// clear forgets the group's leader, but only if it is still addr, the node
// that just failed. If another request has meanwhile learned a newer leader,
// that entry is kept: deleting it would throw away fresh information because
// of a stale failure.
func (c *leaderCache) clear(group, addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leaders[group] == addr {
		delete(c.leaders, group)
	}
}
