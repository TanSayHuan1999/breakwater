# breakwater

**Surviving the reconnect storm.**

breakwater is a session broker for a VPN-like platform. Nodes have a
session capacity; clients ask the broker for a slot
(`POST /sessions`), and the broker admits them or refuses them.

It exists to demonstrate one specific failure — and its fix — with
measurements instead of adjectives:

> A popular node drops. Thousands of clients reconnect at the same
> instant and retry aggressively. A broker that checks capacity the
> naive way (count the sessions, compare, insert) races with itself
> and admits far more sessions than the node can hold, while the
> retry storm piles unbounded work onto its database. The broker
> falls over at exactly the moment it is needed most.

The repo ships **one binary with two modes**, a load generator, and
the measured results of running the same storm against both:

- **Baseline mode** (`BASELINE=1`) — the naive implementation a
  rushed team ships: count-then-insert admission, an oversized
  database pool, no bound on in-flight requests.
- **Hardened mode** (default) — admission as a single atomic counter
  update, a small bounded pool, and admission control that sheds
  excess requests fast (503 + `Retry-After`) instead of queueing
  them into the database.

**Demo video:** _stage 3_

## Measured results

_stage 2 — the load harness (`cmd/loadgen`) and the measured
baseline-vs-hardened tables land here, generated from real runs._

## How it works

```
client ──▶ POST /sessions {node_id, client_id}
              │
              ├─ hardened: claim a slot with ONE atomic statement:
              │    UPDATE nodes SET used = used + 1
              │    WHERE id = $1 AND used < capacity RETURNING used
              │  no row returned → node full (429 + Retry-After)
              │
              ├─ baseline: SELECT COUNT(*) … compare … INSERT
              │  (three steps; concurrent requests interleave and
              │   over-admit — that race is the exhibit)
              │
              └─ write the session row; DELETE /sessions/{id}
                 releases the slot
```

Admission control (hardened): at most 64 `POST /sessions` handlers
are in flight at once. Anything beyond that is shed immediately with
503 + `Retry-After: 1` — a cheap "not now" the client can retry,
instead of expensive queued work the database never asked for.

Pool sizing is part of the design: the baseline runs a 100-connection
pool (the naive "more is better"), the hardened mode a bounded pool
of 10 behind the semaphore.

## API

- `POST /sessions` — body `{"node_id": "node-a", "client_id": "…"}`
  → `201 {"session_id": "…", "node_id": "node-a"}`; `429` when the
  node is full, `503` when shed by admission control (both with
  `Retry-After`), `404` for an unknown node.
- `DELETE /sessions/{id}` → `204`; `404` for an unknown session.
- `GET /healthz` → `{"ok": true}`.
- `GET /stats` → JSON counters per node (capacity, used, admitted /
  refused / shed totals), global request totals, and a latency
  snapshot (p50/p95/p99 over recent `POST /sessions` samples).
  Browsers (`Accept: text/html`) get the same data as a plain table.

## Run it

With Docker:

```
docker compose up --build
# app on http://localhost:8087, Postgres alongside
```

Or natively:

```
DATABASE_URL=postgres://breakwater:breakwater@localhost:5438/breakwater?sslmode=disable \
  go run ./cmd/breakwater          # hardened
BASELINE=1 DATABASE_URL=… go run ./cmd/breakwater   # baseline
```

Configuration (env): `DATABASE_URL` (required — there is no
in-memory fallback; the database's behaviour is the subject),
`PORT` (default 8087), `BASELINE=1`, and `NODES` (default
`node-a:500,node-b:500`) seeding node capacities at startup.

## Docs

- `docs/USAGE.md` — _stage 3_
- `STAGE1-NOTES.md` — design decisions, including the
  baseline-vs-hardened contrast table.

## Stack

Go (stdlib `net/http`) + pgx + PostgreSQL. Server-rendered stats
page, no JS framework. MIT licensed.
