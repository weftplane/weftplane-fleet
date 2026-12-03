// Package fleetctl is the rollout controller (design-fleet §3.3): it turns a
// new AgentFleet generation (or changed source digests) into one monotonic
// per-cluster revision per target, ships waves through the
// DesiredState source, gates on status fan-in, and reverts via new revisions.
// All state is derivable: the Tracker from status.perCluster, the
// shipped payloads by deterministic re-compose.
package fleetctl

import (
	"fmt"
	"sync"
)

// entry is one shipped revision for a cluster.
type entry struct {
	revision  uint64
	manifest  []byte
	digestSet string
	signature string
}

// Store backs DesiredStateServer.Source: the newest shipped payload per
// cluster plus enough history to build revert revisions. Thread-safe —
// the API handler goroutines read while the controller writes.
type Store struct {
	mu   sync.RWMutex
	cur  map[string]entry
	hist map[string][]entry
}

func NewStore() *Store {
	return &Store{cur: map[string]entry{}, hist: map[string][]entry{}}
}

// maxHist caps per-cluster history: revertSource scans backwards, so
// trimming the oldest entries never removes the revert target.
const maxHist = 16

// Publish records a newly shipped payload as the cluster's current state.
func (s *Store) Publish(cluster string, e entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cur[cluster] = e
	h := append(s.hist[cluster], e)
	if len(h) > maxHist {
		h = h[len(h)-maxHist:]
	}
	s.hist[cluster] = h
}

// Current implements the delivery-pull read: the payload is byte-identical
// until the controller publishes a new revision for the cluster (§5.9).
func (s *Store) Current(cluster string) (uint64, []byte, string, string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.cur[cluster]
	if !ok {
		return 0, nil, "", "", fmt.Errorf("no desired state shipped to cluster %q", cluster)
	}
	return e.revision, e.manifest, e.digestSet, e.signature, nil
}

// previous returns the shipped entry before the newest — the revert source.
// ok is false when the cluster has no prior revision to revert to.
func (s *Store) previous(cluster string) (entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h := s.hist[cluster]
	if len(h) < 2 {
		return entry{}, false
	}
	return h[len(h)-2], true
}

// revertSource returns the newest entry whose revision != skip — the payload
// an abort reverts to (a mid-wave auto-abort may have published two entries
// since the last good one).
func (s *Store) revertSource(cluster string, skip uint64) (entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for i := len(s.hist[cluster]) - 1; i >= 0; i-- {
		if e := s.hist[cluster][i]; e.revision != skip {
			return e, true
		}
	}
	return entry{}, false
}
