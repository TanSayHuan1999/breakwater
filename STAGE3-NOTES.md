# Stage 3 notes — writeup, usage guide, deploy prep (2026-12-15)

## What was written

- **README.md** — full writeup replacing the stage placeholders:
  the reconnect-storm story, "What broke" (the check-then-act race
  with the measured evidence), the results table, "What changed"
  (three broker mechanisms + client backoff discipline, each tied
  to the measurement it moved), failure injection (DB kill in both
  modes; node-drop failover), "What it costs", how it works, run
  instructions, and a "Reproduce the numbers" section pointing at
  `scripts/run-stage2.sh` + `scripts/summarize.py`.
- **docs/USAGE.md** — quickstart + integration examples.
- **DEPLOY.md** — no-rebuild surgical runbook for the VPS tenant
  (modelgate pattern): clone to `/srv/breakwater`, `.env` with a
  random `DB_PASSWORD`, compose up behind 127.0.0.1:8087, Caddy
  block for breakwater.eveningstack.com, Porkbun A record reserved
  for Say Huan.
- **docker-compose.server.yml** — server override: db publishes no
  ports, app bound to `127.0.0.1:8087:8087` only.
- **Base compose fix:** the db service's `POSTGRES_PASSWORD` was
  still hardcoded to the local-dev value while the app DSN already
  interpolated `${DB_PASSWORD}` — with a server `.env` set, the
  two would have disagreed and the app could not have logged in.
  It now interpolates `${DB_PASSWORD:-breakwater}` on both sides.
  `env.example` documents that `DB_PASSWORD` lives in `.env`
  (compose interpolation), not in the app `env` file.

## Number discipline

- The README results table is the `scripts/summarize.py` output
  verbatim (identical to the table in STAGE2-NOTES.md and
  `results/SUMMARY.md`). Medians of 3 runs; no re-rounding.
- The environment note (single small VM, 4 vCPU / ~8 GB, loadgen +
  service + PostgreSQL 16.16 co-located, `max_connections=200`)
  sits directly under the table's intro, before the table itself.
- Framing kept honest, per the brief: capacity 300 vs a 1200-client
  herd means most clients are refused in every cell — the stated
  win is exact admission (over-admission 0 in every hardened run),
  fast clean refusals, and bounded latency, not a high success %.
  The trade-offs are in the README, not buried: hardened sheds a
  no-retry burst (median 215 admitted vs baseline 637), protection
  converts to exact admission only with backoff retries, and the
  baseline's over-admission is nondeterministic (+33…+537 across
  nine runs — the variance is called out as the finding).
- Failure-injection artifacts are stated, not smoothed over:
  `first_success_after_pg_ready` is null in both DB-kill files
  because the node was already full (recovery = immediate correct
  refusals, 7 ms baseline / 2 ms hardened); hardened served more
  500s than baseline during the outage in absolute terms (9,090 vs
  4,071) because its clients cycle faster; the node-drop file's
  `over_admission: 300` is an artifact of subtracting node-a's
  post-injection capacity 0, explained in both the README and the
  result file.

## USAGE.md verification (all run live, 2026-12-15)

Against a locally built binary (current HEAD) + the stage-2
PostgreSQL under /tmp, hardened mode, `NODES=node-a:2,node-b:2`,
port 8087:

- `GET /healthz` → `{"ok":true}`.
- `POST /sessions` ×2 → 201 with session ids; node-a full.
- Third `POST /sessions` → `429` + `Retry-After: 1`,
  `{"error":"node full"}` (headers captured with `curl -i`).
- Unknown node → `404 {"error":"node not found"}`.
- `GET /stats` → the exact JSON shown in USAGE.md (values as
  captured, including the latency snapshot).
- `DELETE /sessions/{id}` → `204`; the backoff client script
  (included in USAGE.md) waited through the 429s and claimed the
  freed slot, printing its 201 body; a second DELETE of the same
  id → `404`, and `used` stayed consistent at 2.
- Baseline mode: startup log line `mode=baseline, pool max
  conns=100` and `/stats` reporting `"mode":"baseline"` both
  verified on a fresh database.

The 503 shed path is described but not demonstrated in USAGE.md:
producing a real shed needs >64 concurrent in-flight requests,
which is what the load harness does (shed totals appear in the
stage-2 results); a hand-run curl cannot reproduce it honestly.

## Deviations

- The stage-1 README's "**Demo video:** _stage 3_" placeholder was
  removed rather than filled: no demo video exists in this stage's
  scope, and the README instead points at the reproducible load
  harness. If a demo is wanted, it is a stage-4 item like
  modelgate's.
- USAGE.md's stats example is pretty-printed across lines for
  readability; the values are the captured ones, unrounded.
