// Package broker is breakwater's admission core. One binary, two modes:
//
//   - Baseline (BASELINE=1): the naive implementation a rushed team
//     ships. Admission counts session rows, compares against capacity,
//     then inserts — three separate steps that race under concurrency
//     and over-admit. No admission control: every request walks the
//     full path into the database pool, however deep the queue gets.
//     It exists to be measured against the hardened path (stage 2);
//     it is a faithful naive implementation, not a sabotaged one.
//
//   - Hardened: admission is one atomic UPDATE that claims a slot
//     only if the node is below capacity, so over-admission is
//     impossible; a bounded in-flight semaphore sheds excess requests
//     immediately (503 + Retry-After) instead of letting them pile
//     onto the database.
//
// Both modes are functionally identical for one request at a time.
// They differ only under concurrency — which is the experiment.
package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/TanSayHuan1999/breakwater/internal/store"
)

// Mode selects the admission implementation.
type Mode int

const (
	ModeHardened Mode = iota
	ModeBaseline
)

func (m Mode) String() string {
	if m == ModeBaseline {
		return "baseline"
	}
	return "hardened"
}

var (
	// ErrNodeNotFound: the requested node does not exist (HTTP 404).
	ErrNodeNotFound = errors.New("node not found")
	// ErrNodeFull: the node is at capacity (HTTP 429).
	ErrNodeFull = errors.New("node full")
	// ErrShed: admission control shed the request (HTTP 503, hardened only).
	ErrShed = errors.New("shed by admission control")
	// ErrSessionNotFound: DELETE named an unknown session (HTTP 404).
	ErrSessionNotFound = errors.New("session not found")
)

// DefaultInFlightLimit bounds concurrent POST /sessions handlers in
// hardened mode. Requests beyond it are shed, not queued.
const DefaultInFlightLimit = 64

// Broker admits and releases sessions against a Store.
type Broker struct {
	store store.Store
	mode  Mode
	stats *Stats
	sem   chan struct{} // hardened only; nil in baseline mode
}

// New builds a Broker. inFlightLimit applies to hardened mode only;
// pass DefaultInFlightLimit for the standard configuration.
func New(st store.Store, mode Mode, inFlightLimit int) *Broker {
	b := &Broker{store: st, mode: mode, stats: NewStats()}
	if mode == ModeHardened {
		if inFlightLimit <= 0 {
			inFlightLimit = DefaultInFlightLimit
		}
		b.sem = make(chan struct{}, inFlightLimit)
	}
	return b
}

func (b *Broker) Mode() Mode    { return b.mode }
func (b *Broker) Stats() *Stats { return b.stats }

// Admit requests one session slot on a node for a client.
func (b *Broker) Admit(ctx context.Context, nodeID, clientID string) (*store.Session, error) {
	b.stats.PostTotal.Add(1)
	if b.mode == ModeBaseline {
		return b.admitBaseline(ctx, nodeID, clientID)
	}
	return b.admitHardened(ctx, nodeID, clientID)
}

// admitBaseline is the naive path: count, compare, insert — as three
// separate steps. Two concurrent requests can both observe the same
// count below capacity and both insert, over-admitting the node.
// There is no bound on how many requests walk this path at once.
func (b *Broker) admitBaseline(ctx context.Context, nodeID, clientID string) (*store.Session, error) {
	capacity, err := b.store.NodeCapacity(ctx, nodeID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, ErrNodeNotFound
	}
	if err != nil {
		b.stats.ErrorTotal.Add(1)
		return nil, err
	}
	count, err := b.store.SessionCount(ctx, nodeID)
	if err != nil {
		b.stats.ErrorTotal.Add(1)
		return nil, err
	}
	if count >= capacity {
		b.stats.RefusedTotal.Add(1)
		b.stats.Node(nodeID).Refused.Add(1)
		return nil, ErrNodeFull
	}
	sess := &store.Session{ID: newSessionID(), NodeID: nodeID, ClientID: clientID}
	if err := b.store.InsertSession(ctx, sess); err != nil {
		b.stats.ErrorTotal.Add(1)
		return nil, err
	}
	b.stats.AdmittedTotal.Add(1)
	b.stats.Node(nodeID).Admitted.Add(1)
	return sess, nil
}

// admitHardened claims the slot with a single atomic UPDATE before
// writing the session row, and sheds immediately when too many
// requests are already in flight.
func (b *Broker) admitHardened(ctx context.Context, nodeID, clientID string) (*store.Session, error) {
	// Admission control: never queue beyond the in-flight bound.
	// A fast 503 + Retry-After costs the client one cheap retry
	// later; queueing it here would cost the database real work now.
	select {
	case b.sem <- struct{}{}:
		defer func() { <-b.sem }()
	default:
		b.stats.ShedTotal.Add(1)
		b.stats.Node(nodeID).Shed.Add(1)
		return nil, ErrShed
	}

	claimed, err := b.store.TryIncrement(ctx, nodeID)
	if err != nil {
		b.stats.ErrorTotal.Add(1)
		return nil, err
	}
	if !claimed {
		// No row updated: node full, or no such node. Distinguish.
		if _, err := b.store.NodeCapacity(ctx, nodeID); errors.Is(err, store.ErrNotFound) {
			return nil, ErrNodeNotFound
		} else if err != nil {
			b.stats.ErrorTotal.Add(1)
			return nil, err
		}
		b.stats.RefusedTotal.Add(1)
		b.stats.Node(nodeID).Refused.Add(1)
		return nil, ErrNodeFull
	}

	sess := &store.Session{ID: newSessionID(), NodeID: nodeID, ClientID: clientID}
	if err := b.store.InsertSession(ctx, sess); err != nil {
		// The slot was claimed but the session row failed: give the
		// slot back so the counter never leaks. Best effort — if this
		// fails too the database is in trouble anyway.
		_ = b.store.Decrement(ctx, nodeID)
		b.stats.ErrorTotal.Add(1)
		return nil, err
	}
	b.stats.AdmittedTotal.Add(1)
	b.stats.Node(nodeID).Admitted.Add(1)
	return sess, nil
}

// Release ends a session. In hardened mode the node's counter is
// decremented atomically; the row delete is the guard — only the
// caller that actually deleted the row decrements, so a double
// DELETE cannot release two slots.
func (b *Broker) Release(ctx context.Context, sessionID string) error {
	nodeID, err := b.store.DeleteSession(ctx, sessionID)
	if errors.Is(err, store.ErrNotFound) {
		return ErrSessionNotFound
	}
	if err != nil {
		b.stats.ErrorTotal.Add(1)
		return err
	}
	if b.mode == ModeHardened {
		if err := b.store.Decrement(ctx, nodeID); err != nil {
			b.stats.ErrorTotal.Add(1)
			return err
		}
	}
	b.stats.DeleteTotal.Add(1)
	return nil
}

// NodeSnapshot is one node's /stats line.
type NodeSnapshot struct {
	ID            string `json:"id"`
	Capacity      int    `json:"capacity"`
	Used          int    `json:"used"`
	AdmittedTotal int64  `json:"admitted_total"`
	RefusedTotal  int64  `json:"refused_total"`
	ShedTotal     int64  `json:"shed_total"`
}

// Snapshot is the full /stats payload.
type Snapshot struct {
	Mode     string          `json:"mode"`
	Nodes    []NodeSnapshot  `json:"nodes"`
	Requests RequestTotals   `json:"requests"`
	Latency  LatencySnapshot `json:"latency_ms"`
}

// RequestTotals are the global POST /sessions + DELETE counters.
type RequestTotals struct {
	PostTotal     int64 `json:"post_total"`
	AdmittedTotal int64 `json:"admitted_total"`
	RefusedTotal  int64 `json:"refused_total"`
	ShedTotal     int64 `json:"shed_total"`
	ErrorTotal    int64 `json:"error_total"`
	DeleteTotal   int64 `json:"delete_total"`
}

// Snapshot reads current node state from the store and merges the
// in-memory counters. "Used" follows the mode's source of truth:
// the session-row count in baseline mode, the maintained counter in
// hardened mode.
func (b *Broker) Snapshot(ctx context.Context) (*Snapshot, error) {
	rows, err := b.store.ListNodes(ctx)
	if err != nil {
		return nil, err
	}
	snap := &Snapshot{
		Mode: b.mode.String(),
		Requests: RequestTotals{
			PostTotal:     b.stats.PostTotal.Load(),
			AdmittedTotal: b.stats.AdmittedTotal.Load(),
			RefusedTotal:  b.stats.RefusedTotal.Load(),
			ShedTotal:     b.stats.ShedTotal.Load(),
			ErrorTotal:    b.stats.ErrorTotal.Load(),
			DeleteTotal:   b.stats.DeleteTotal.Load(),
		},
		Latency: b.stats.Latency(),
	}
	for _, r := range rows {
		used := r.Used
		if b.mode == ModeBaseline {
			used = r.Sessions
		}
		c := b.stats.Node(r.ID)
		snap.Nodes = append(snap.Nodes, NodeSnapshot{
			ID:            r.ID,
			Capacity:      r.Capacity,
			Used:          used,
			AdmittedTotal: c.Admitted.Load(),
			RefusedTotal:  c.Refused.Load(),
			ShedTotal:     c.Shed.Load(),
		})
	}
	return snap, nil
}

func newSessionID() string {
	var buf [12]byte
	if _, err := rand.Read(buf[:]); err != nil {
		// crypto/rand failing is catastrophic and not expected; fall
		// back to a timestamp-free constant rather than panicking in
		// a request path. Collisions would surface as insert errors.
		return fmt.Sprintf("sess-%d", time.Now().UnixNano())
	}
	return "sess-" + hex.EncodeToString(buf[:])
}
