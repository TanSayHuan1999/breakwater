package broker

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/TanSayHuan1999/breakwater/internal/store"
	"github.com/TanSayHuan1999/breakwater/migrations"
)

// Integration test against a real PostgreSQL. Skipped unless
// BREAKWATER_TEST_DATABASE_URL points at a scratch database (the
// migrations are idempotent, but the test truncates the tables).
func TestPostgresAdmissionIntegration(t *testing.T) {
	dsn := os.Getenv("BREAKWATER_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("BREAKWATER_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	poolCfg.MaxConns = 10 // the hardened pool size
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, migrations.InitSQL); err != nil {
		t.Fatalf("migration: %v", err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE sessions, nodes RESTART IDENTITY CASCADE`); err != nil {
		t.Fatal(err)
	}
	st := &store.PostgresStore{Pool: pool}
	if err := st.SeedNodes(ctx, []store.Node{{ID: "it-node", Capacity: 50}}); err != nil {
		t.Fatal(err)
	}

	// Hardened: 200 concurrent admits against capacity 50 must admit
	// EXACTLY 50 — the atomic UPDATE is the only thing standing
	// between the herd and over-admission, and it must hold.
	const capacity = 50
	const goroutines = 200
	b := New(st, ModeHardened, goroutines)
	var admitted, refused, other atomic.Int64
	var idsMu sync.Mutex
	var ids []string
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := b.Admit(ctx, "it-node", "client")
			switch {
			case err == nil:
				admitted.Add(1)
				idsMu.Lock()
				ids = append(ids, s.ID)
				idsMu.Unlock()
			case errors.Is(err, ErrNodeFull):
				refused.Add(1)
			default:
				other.Add(1)
				t.Errorf("admit: %v", err)
			}
		}()
	}
	wg.Wait()
	if admitted.Load() != capacity || refused.Load() != goroutines-capacity || other.Load() != 0 {
		t.Fatalf("admitted=%d refused=%d other=%d, want %d/%d/0",
			admitted.Load(), refused.Load(), other.Load(), capacity, goroutines-capacity)
	}
	rows, err := st.ListNodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Used != capacity || rows[0].Sessions != capacity {
		t.Fatalf("node rows = %+v, want used=%d sessions=%d", rows, capacity, capacity)
	}

	// Releasing everything returns the counter to exactly zero.
	for _, id := range ids {
		if err := b.Release(ctx, id); err != nil {
			t.Fatalf("release: %v", err)
		}
	}
	rows, err = st.ListNodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rows[0].Used != 0 || rows[0].Sessions != 0 {
		t.Fatalf("after releases: %+v, want used=0 sessions=0", rows[0])
	}

	// Baseline against the same database, for contrast: it fills the
	// node and may over-admit through the count-then-insert window.
	// Only the non-flaky part is asserted; the actual number is
	// logged (stage 2 measures it properly).
	base := New(st, ModeBaseline, DefaultInFlightLimit)
	var baseAdmitted atomic.Int64
	wg = sync.WaitGroup{}
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := base.Admit(ctx, "it-node", "client"); err == nil {
				baseAdmitted.Add(1)
			} else if !errors.Is(err, ErrNodeFull) {
				t.Errorf("baseline admit: %v", err)
			}
		}()
	}
	wg.Wait()
	if baseAdmitted.Load() < capacity {
		t.Errorf("baseline admitted = %d, want at least %d", baseAdmitted.Load(), capacity)
	}
	if over := baseAdmitted.Load() - capacity; over > 0 {
		t.Logf("baseline over-admitted by %d against real Postgres this run", over)
	}
	count, err := st.SessionCount(ctx, "it-node")
	if err != nil {
		t.Fatal(err)
	}
	if int64(count) != baseAdmitted.Load() {
		t.Errorf("baseline sessions = %d, admitted = %d", count, baseAdmitted.Load())
	}
}
