package broker

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Stats holds the in-memory counters and latency samples behind /stats.
// Counters are process-lifetime totals (they reset on restart); the
// durable truth is the nodes/sessions tables.
type Stats struct {
	PostTotal     atomic.Int64 // POST /sessions attempts
	AdmittedTotal atomic.Int64
	RefusedTotal  atomic.Int64 // node full (429)
	ShedTotal     atomic.Int64 // admission control shed (503, hardened only)
	ErrorTotal    atomic.Int64 // other failures (mostly DB errors)
	DeleteTotal   atomic.Int64

	mu    sync.Mutex
	nodes map[string]*NodeCounters
	lat   *LatencyRing
}

// NodeCounters are the per-node outcome totals.
type NodeCounters struct {
	Admitted atomic.Int64
	Refused  atomic.Int64
	Shed     atomic.Int64
}

func NewStats() *Stats {
	return &Stats{
		nodes: make(map[string]*NodeCounters),
		lat:   NewLatencyRing(1024),
	}
}

// Node returns the counters for a node, creating them on first use.
func (s *Stats) Node(id string) *NodeCounters {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.nodes[id]
	if !ok {
		c = &NodeCounters{}
		s.nodes[id] = c
	}
	return c
}

// RecordLatency adds one POST /sessions latency sample.
func (s *Stats) RecordLatency(d time.Duration) {
	s.lat.Add(float64(d) / float64(time.Millisecond))
}

// LatencySnapshot is the /stats latency summary, in milliseconds.
type LatencySnapshot struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
}

func (s *Stats) Latency() LatencySnapshot {
	return s.lat.Snapshot()
}

// LatencyRing is a fixed-size ring buffer of recent latency samples.
// Percentiles are computed over whatever the ring currently holds —
// a snapshot of recent behaviour, not an all-time histogram.
type LatencyRing struct {
	mu   sync.Mutex
	buf  []float64
	next int
	n    int // number of valid samples, <= len(buf)
}

func NewLatencyRing(size int) *LatencyRing {
	return &LatencyRing{buf: make([]float64, size)}
}

func (r *LatencyRing) Add(v float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buf[r.next] = v
	r.next = (r.next + 1) % len(r.buf)
	if r.n < len(r.buf) {
		r.n++
	}
}

func (r *LatencyRing) Snapshot() LatencySnapshot {
	r.mu.Lock()
	vals := make([]float64, r.n)
	copy(vals, r.buf[:r.n])
	r.mu.Unlock()
	if len(vals) == 0 {
		return LatencySnapshot{}
	}
	sort.Float64s(vals)
	return LatencySnapshot{
		Count: len(vals),
		P50:   percentile(vals, 50),
		P95:   percentile(vals, 95),
		P99:   percentile(vals, 99),
	}
}

// percentile uses the nearest-rank method on ascending-sorted values.
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int((p/100)*float64(len(sorted)) + 0.5)
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}
