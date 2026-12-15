// breakwater — "Surviving the reconnect storm."
//
// A session broker for a VPN-like platform, shipped as one binary
// with a naive baseline mode and a hardened mode, so the difference
// between them can be measured rather than asserted. See README.md.
package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/TanSayHuan1999/breakwater/internal/broker"
	"github.com/TanSayHuan1999/breakwater/internal/config"
	"github.com/TanSayHuan1999/breakwater/internal/httpapi"
	"github.com/TanSayHuan1999/breakwater/internal/store"
	"github.com/TanSayHuan1999/breakwater/migrations"
)

// Pool sizing is part of the experiment, not an accident:
//   - baseline: a big pool, on the naive theory that more connections
//     means more throughput (100, far beyond what a small Postgres
//     wants to juggle under a storm);
//   - hardened: a small bounded pool (10) behind admission control,
//     so the database only ever sees work it can actually do.
const (
	baselineMaxConns = 100
	hardenedMaxConns = 10
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	mode := broker.ModeHardened
	if cfg.Baseline {
		mode = broker.ModeBaseline
	}

	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("parsing DATABASE_URL: %v", err)
	}
	if mode == broker.ModeBaseline {
		poolCfg.MaxConns = baselineMaxConns
	} else {
		poolCfg.MaxConns = hardenedMaxConns
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), poolCfg)
	if err != nil {
		log.Fatalf("connecting to postgres: %v", err)
	}
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	if _, err := pool.Exec(ctx, migrations.InitSQL); err != nil {
		cancel()
		log.Fatalf("applying migrations: %v", err)
	}
	st := &store.PostgresStore{Pool: pool}
	seeds := make([]store.Node, len(cfg.Nodes))
	for i, n := range cfg.Nodes {
		seeds[i] = store.Node{ID: n.ID, Capacity: n.Capacity}
	}
	if err := st.SeedNodes(ctx, seeds); err != nil {
		cancel()
		log.Fatalf("seeding nodes: %v", err)
	}
	cancel()

	b := broker.New(st, mode, broker.DefaultInFlightLimit)
	srv := &httpapi.Server{Broker: b}
	addr := ":" + cfg.Port
	log.Printf("breakwater listening on %s (mode=%s, pool max conns=%d, nodes=%v)",
		addr, mode, poolCfg.MaxConns, cfg.Nodes)
	log.Fatal(http.ListenAndServe(addr, srv.Routes()))
}
