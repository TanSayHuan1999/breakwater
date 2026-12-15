package broker

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/TanSayHuan1999/breakwater/internal/store"
)

// fakeStore is an in-memory store.Store with the same semantics as
// the Postgres implementation — in particular TryIncrement is atomic
// (under the mutex), exactly as the single-statement UPDATE is. The
// baseline path's race survives in the fake: SessionCount and
// InsertSession are separate calls, so concurrent baseline admits can
// interleave between them just like they do against Postgres.
//
// gate, when non-nil, makes TryIncrement block until the gate is
// closed — used to hold requests in flight for the shedding test.
type fakeStore struct {
	mu       sync.Mutex
	nodes    map[string]*fakeNode
	sessions map[string]store.Session
	gate     chan struct{}
	entered  atomic.Int64
}

type fakeNode struct {
	capacity int
	used     int
}

func newFakeStore(nodes ...store.Node) *fakeStore {
	f := &fakeStore{
		nodes:    make(map[string]*fakeNode),
		sessions: make(map[string]store.Session),
	}
	for _, n := range nodes {
		f.nodes[n.ID] = &fakeNode{capacity: n.Capacity}
	}
	return f
}

func (f *fakeStore) SeedNodes(_ context.Context, nodes []store.Node) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range nodes {
		if cur, ok := f.nodes[n.ID]; ok {
			cur.capacity = n.Capacity
		} else {
			f.nodes[n.ID] = &fakeNode{capacity: n.Capacity}
		}
	}
	return nil
}

func (f *fakeStore) NodeCapacity(_ context.Context, nodeID string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.nodes[nodeID]
	if !ok {
		return 0, store.ErrNotFound
	}
	return n.capacity, nil
}

func (f *fakeStore) SessionCount(_ context.Context, nodeID string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, s := range f.sessions {
		if s.NodeID == nodeID {
			n++
		}
	}
	return n, nil
}

func (f *fakeStore) InsertSession(_ context.Context, s *store.Session) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sessions[s.ID] = *s
	return nil
}

func (f *fakeStore) TryIncrement(_ context.Context, nodeID string) (bool, error) {
	if f.gate != nil {
		f.entered.Add(1)
		<-f.gate
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.nodes[nodeID]
	if !ok || n.used >= n.capacity {
		return false, nil
	}
	n.used++
	return true, nil
}

func (f *fakeStore) Decrement(_ context.Context, nodeID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n, ok := f.nodes[nodeID]; ok && n.used > 0 {
		n.used--
	}
	return nil
}

func (f *fakeStore) DeleteSession(_ context.Context, id string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[id]
	if !ok {
		return "", store.ErrNotFound
	}
	delete(f.sessions, id)
	return s.NodeID, nil
}

func (f *fakeStore) ListNodes(_ context.Context) ([]store.NodeRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	counts := make(map[string]int)
	for _, s := range f.sessions {
		counts[s.NodeID]++
	}
	var out []store.NodeRow
	for id, n := range f.nodes {
		out = append(out, store.NodeRow{
			ID: id, Capacity: n.capacity, Used: n.used, Sessions: counts[id],
		})
	}
	return out, nil
}

func (f *fakeStore) used(nodeID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nodes[nodeID].used
}
