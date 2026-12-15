// Package store is breakwater's PostgreSQL persistence. It exposes the
// two admission primitives whose contrast is the whole experiment:
//
//   - the baseline pair (NodeCapacity + SessionCount + InsertSession):
//     check-then-act across two statements, which races under
//     concurrency and over-admits;
//   - the hardened primitive (TryIncrement): capacity check and counter
//     increment in ONE atomic UPDATE, so over-admission is impossible
//     no matter how many goroutines race.
package store

import (
	"context"
	"errors"
	"time"
)

// ErrNotFound is returned when a node or session id does not exist.
var ErrNotFound = errors.New("not found")

// Node is a seeded node's identity and capacity.
type Node struct {
	ID       string
	Capacity int
}

// NodeRow is one node's full state for /stats: the maintained counter
// (hardened path) and the live session-row count (baseline truth) side
// by side, so the two can be compared.
type NodeRow struct {
	ID       string
	Capacity int
	Used     int // nodes.used counter (maintained by the hardened path only)
	Sessions int // COUNT(*) of session rows for the node
}

// Session is one admitted session.
type Session struct {
	ID        string
	NodeID    string
	ClientID  string
	CreatedAt time.Time
}

// Store is the persistence surface the broker depends on. Tests
// substitute an in-memory fake with the same semantics.
type Store interface {
	// SeedNodes inserts nodes (id, capacity) at startup. On conflict
	// the capacity is updated (env config is authoritative at boot)
	// but the used counter is never touched.
	SeedNodes(ctx context.Context, nodes []Node) error

	// NodeCapacity returns the node's capacity, or ErrNotFound.
	NodeCapacity(ctx context.Context, nodeID string) (int, error)

	// SessionCount counts session rows for a node (baseline check).
	SessionCount(ctx context.Context, nodeID string) (int, error)

	// InsertSession writes one admitted session row.
	InsertSession(ctx context.Context, s *Session) error

	// TryIncrement atomically claims one slot: it increments
	// nodes.used only when used < capacity. Returns false when the
	// node is full OR does not exist (callers distinguish via
	// NodeCapacity).
	TryIncrement(ctx context.Context, nodeID string) (bool, error)

	// Decrement releases one claimed slot, never going below zero.
	Decrement(ctx context.Context, nodeID string) error

	// DeleteSession removes a session row and returns its node id,
	// or ErrNotFound. Because the row can only be deleted once,
	// exactly one concurrent caller wins — which is what makes the
	// hardened decrement safe against double-release.
	DeleteSession(ctx context.Context, id string) (string, error)

	// ListNodes returns every node's row for /stats.
	ListNodes(ctx context.Context) ([]NodeRow, error)
}
