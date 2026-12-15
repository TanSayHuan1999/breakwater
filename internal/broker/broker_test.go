package broker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TanSayHuan1999/breakwater/internal/store"
)

var ctx = context.Background()

func TestBaselineAdmitsToCapacityThenRefuses(t *testing.T) {
	b := New(newFakeStore(store.Node{ID: "n1", Capacity: 3}), ModeBaseline, DefaultInFlightLimit)
	var ids []string
	for i := 0; i < 3; i++ {
		s, err := b.Admit(ctx, "n1", "client")
		if err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
		ids = append(ids, s.ID)
	}
	if _, err := b.Admit(ctx, "n1", "client"); !errors.Is(err, ErrNodeFull) {
		t.Fatalf("4th admit: got %v, want ErrNodeFull", err)
	}
	// Releasing a session frees a slot.
	if err := b.Release(ctx, ids[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Admit(ctx, "n1", "client"); err != nil {
		t.Fatalf("admit after release: %v", err)
	}
}

func TestHardenedAdmitsToCapacityThenRefuses(t *testing.T) {
	st := newFakeStore(store.Node{ID: "n1", Capacity: 3})
	b := New(st, ModeHardened, DefaultInFlightLimit)
	var ids []string
	for i := 0; i < 3; i++ {
		s, err := b.Admit(ctx, "n1", "client")
		if err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
		ids = append(ids, s.ID)
	}
	if got := st.used("n1"); got != 3 {
		t.Fatalf("used = %d, want 3", got)
	}
	if _, err := b.Admit(ctx, "n1", "client"); !errors.Is(err, ErrNodeFull) {
		t.Fatalf("4th admit: got %v, want ErrNodeFull", err)
	}
	if err := b.Release(ctx, ids[0]); err != nil {
		t.Fatal(err)
	}
	if got := st.used("n1"); got != 2 {
		t.Fatalf("used after release = %d, want 2", got)
	}
	if _, err := b.Admit(ctx, "n1", "client"); err != nil {
		t.Fatalf("admit after release: %v", err)
	}
}

// The hardened property: no matter how many goroutines race for the
// last slots, the node never admits beyond capacity. The in-flight
// limit is set high here so shedding does not mask the result —
// shedding has its own test below.
func TestHardenedNeverOverAdmits(t *testing.T) {
	const capacity = 50
	const goroutines = 200
	st := newFakeStore(store.Node{ID: "n1", Capacity: capacity})
	b := New(st, ModeHardened, goroutines)

	var admitted, refused, other atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := b.Admit(ctx, "n1", "client")
			switch {
			case err == nil:
				admitted.Add(1)
			case errors.Is(err, ErrNodeFull):
				refused.Add(1)
			default:
				other.Add(1)
			}
		}()
	}
	wg.Wait()
	if admitted.Load() != capacity {
		t.Errorf("admitted = %d, want exactly %d", admitted.Load(), capacity)
	}
	if refused.Load() != goroutines-capacity {
		t.Errorf("refused = %d, want %d", refused.Load(), goroutines-capacity)
	}
	if other.Load() != 0 {
		t.Errorf("other errors = %d, want 0", other.Load())
	}
	if got := st.used("n1"); got != capacity {
		t.Errorf("used = %d, want %d", got, capacity)
	}
}

// The baseline under the same race: it always fills the node, and it
// MAY over-admit (the check-then-insert window is the bug stage 2
// measures against real Postgres). The test asserts only the
// non-flaky part — at least capacity admits, no unexpected errors —
// and logs whatever over-admission the race produced this run.
func TestBaselineConcurrentFillsAndMayOverAdmit(t *testing.T) {
	const capacity = 50
	const goroutines = 200
	st := newFakeStore(store.Node{ID: "n1", Capacity: capacity})
	b := New(st, ModeBaseline, DefaultInFlightLimit)

	var admitted, refused, other atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := b.Admit(ctx, "n1", "client")
			switch {
			case err == nil:
				admitted.Add(1)
			case errors.Is(err, ErrNodeFull):
				refused.Add(1)
			default:
				other.Add(1)
			}
		}()
	}
	wg.Wait()
	if admitted.Load() < capacity {
		t.Errorf("admitted = %d, want at least capacity %d", admitted.Load(), capacity)
	}
	if other.Load() != 0 {
		t.Errorf("other errors = %d, want 0", other.Load())
	}
	if over := admitted.Load() - capacity; over > 0 {
		t.Logf("baseline over-admitted by %d this run (the race stage 2 measures)", over)
	}
	count, _ := st.SessionCount(ctx, "n1")
	if int64(count) != admitted.Load() {
		t.Errorf("stored sessions = %d, admitted = %d", count, admitted.Load())
	}
}

// Admission control: with every in-flight slot occupied by a blocked
// request, the next request is shed immediately rather than queued.
func TestHardenedShedsWhenInFlightFull(t *testing.T) {
	const limit = 4
	st := newFakeStore(store.Node{ID: "n1", Capacity: 100})
	st.gate = make(chan struct{})
	b := New(st, ModeHardened, limit)

	var wg sync.WaitGroup
	for i := 0; i < limit; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := b.Admit(ctx, "n1", "client"); err != nil {
				t.Errorf("blocked admit: %v", err)
			}
		}()
	}
	// Wait until all in-flight requests are inside the store.
	deadline := time.Now().Add(5 * time.Second)
	for st.entered.Load() < limit {
		if time.Now().After(deadline) {
			t.Fatalf("only %d/%d requests entered the store", st.entered.Load(), limit)
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := b.Admit(ctx, "n1", "client"); !errors.Is(err, ErrShed) {
		t.Fatalf("over-limit admit: got %v, want ErrShed", err)
	}
	close(st.gate)
	wg.Wait()
	if got := b.Stats().ShedTotal.Load(); got != 1 {
		t.Errorf("shed total = %d, want 1", got)
	}
}

func TestAdmitUnknownNode(t *testing.T) {
	for _, mode := range []Mode{ModeBaseline, ModeHardened} {
		b := New(newFakeStore(store.Node{ID: "n1", Capacity: 1}), mode, DefaultInFlightLimit)
		if _, err := b.Admit(ctx, "nope", "client"); !errors.Is(err, ErrNodeNotFound) {
			t.Errorf("mode %s: got %v, want ErrNodeNotFound", mode, err)
		}
	}
}

// A double DELETE must not release two slots: the second release is a
// 404, and the counter only ever drops once per real session.
func TestHardenedDoubleReleaseDoesNotDoubleDecrement(t *testing.T) {
	st := newFakeStore(store.Node{ID: "n1", Capacity: 1})
	b := New(st, ModeHardened, DefaultInFlightLimit)
	s, err := b.Admit(ctx, "n1", "client")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Release(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	if err := b.Release(ctx, s.ID); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("second release: got %v, want ErrSessionNotFound", err)
	}
	if got := st.used("n1"); got != 0 {
		t.Fatalf("used = %d, want 0", got)
	}
	if _, err := b.Admit(ctx, "n1", "client"); err != nil {
		t.Fatalf("admit after release: %v", err)
	}
	if _, err := b.Admit(ctx, "n1", "client"); !errors.Is(err, ErrNodeFull) {
		t.Fatalf("admit past capacity: got %v, want ErrNodeFull", err)
	}
}

func TestLatencyPercentiles(t *testing.T) {
	r := NewLatencyRing(200)
	for i := 1; i <= 100; i++ {
		r.Add(float64(i))
	}
	snap := r.Snapshot()
	if snap.Count != 100 {
		t.Fatalf("count = %d, want 100", snap.Count)
	}
	if snap.P50 != 50 || snap.P95 != 95 || snap.P99 != 99 {
		t.Errorf("percentiles = p50 %v p95 %v p99 %v, want 50/95/99", snap.P50, snap.P95, snap.P99)
	}
	if empty := NewLatencyRing(10).Snapshot(); empty.Count != 0 {
		t.Errorf("empty ring count = %d, want 0", empty.Count)
	}
}
