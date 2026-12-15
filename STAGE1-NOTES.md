# Stage 1 notes — core service (2026-12-15)

## What was built

The session broker core: `POST /sessions`, `DELETE /sessions/{id}`,
`GET /healthz`, `GET /stats` (JSON, plus a plain HTML table for
browsers via Accept negotiation). One binary, two admission modes
selected by `BASELINE=1`. Load generation and measurements are
stage 2; nothing in this stage invents a number.

## Design decisions

- **Postgres is required.** modelgate falls back to an in-memory
  store when `DATABASE_URL` is empty; breakwater deliberately does
  not. The subject of the piece is database admission behaviour —
  an in-memory mode would fake the thing being measured. Tests use
  an in-memory fake with matching semantics instead.
- **Mode-specific code is kept small and side by side.** The broker
  (`internal/broker`) has two admit functions sharing everything
  else (stats, release, snapshots). The store interface exposes the
  two admission primitives explicitly so the contrast is visible in
  the API, not buried in flags.
- **Release safety comes from the row delete.** `DELETE … RETURNING
  node_id` can only succeed once per session, so exactly one caller
  decrements the counter — a double DELETE is a 404, never a
  double release.
- **Insert-failure compensation.** The hardened path claims the slot
  before inserting the session row; if the insert fails, it
  decrements back (best effort) so the counter does not leak.
- **Node seeding follows env at boot.** `INSERT … ON CONFLICT DO
  UPDATE SET capacity = EXCLUDED.capacity` — capacity is config,
  `used` is state and is never reset by a restart.
- **Stats honesty.** `/stats` latency percentiles come from a
  1024-sample ring buffer of recent `POST /sessions` latencies — a
  snapshot of recent behaviour, labelled as such, not an all-time
  histogram. `used` in the snapshot follows the mode's source of
  truth (row count in baseline, the counter in hardened); the store
  returns both so they can be compared.
- **CI ships as `.github/ci.yml.pending`** — GitHub's workflow-scope
  restriction covers the whole `.github/workflows/` directory, even
  for a `.pending` file (the first push was rejected for exactly
  that), so the pending file lives one level up. Stage 4 moves it
  into `.github/workflows/ci.yml` via the web UI, the same route
  modelgate's CI took.

## Baseline vs hardened — the contrast

| Aspect | Baseline (`BASELINE=1`) | Hardened (default) |
|---|---|---|
| Admission check | `SELECT COUNT(*) FROM sessions WHERE node_id=$1`, compare in Go, then `INSERT` — 3 steps, races | Single atomic `UPDATE nodes SET used = used + 1 WHERE id=$1 AND used < capacity RETURNING used` |
| Over-admission | Possible whenever two requests interleave between count and insert | Impossible — check and claim are one statement |
| Source of truth for "used" | The sessions table (row count) | The `nodes.used` counter |
| In-flight bound | None — every request walks the full path | Semaphore, 64 in flight; excess shed immediately |
| Shed behaviour | n/a (nothing is shed; work queues onto the DB) | 503 + `Retry-After: 1` |
| Full behaviour | 429 + `Retry-After: 1` (once the count says full — late, under a race) | 429 + `Retry-After: 1` (exact, at capacity) |
| DB pool | 100 max conns (naive "more is better") | 10 max conns, behind admission control |
| Release | Delete the session row | Delete the row, then `UPDATE nodes SET used = used - 1 WHERE id=$1 AND used > 0` |
| Failure surface under a herd | Latency climbs as requests queue behind a saturated pool; capacity overshoots | Excess load refused cheaply at the door; admitted work keeps a bounded path to the DB |

The baseline is a faithful naive implementation — the shape a rushed
team genuinely ships — not a sabotaged one: no artificial delays, no
planted bugs beyond the well-known check-then-act pattern itself.

## Tests

- Broker unit tests over an in-memory fake with matching semantics:
  admit-to-capacity/refuse in both modes, release-frees-slot,
  unknown node, double-release safety, shedding with a blocked
  store, latency percentiles, and the concurrency properties
  (hardened: exactly capacity admits out of 200 goroutines;
  baseline: fills and may over-admit — only the non-flaky part is
  asserted).
- HTTP tests: health, create/delete lifecycle, 429 + Retry-After,
  404s, 400, /stats JSON shape and HTML variant.
- Postgres integration test (`BREAKWATER_TEST_DATABASE_URL`-gated,
  same pattern as modelgate): 200 concurrent hardened admits against
  capacity 50 admit exactly 50, counter and row count agree, full
  release returns both to zero; baseline run logged for contrast.
