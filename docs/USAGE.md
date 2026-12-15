# Using breakwater

breakwater is a session broker: nodes have a session capacity,
clients ask for a slot with `POST /sessions`, and the broker admits
them or refuses them — exactly, even when thousands ask at once.

Every example below was run against a locally running instance
(hardened mode, `NODES=node-a:2,node-b:2` so "full" arrives after
two sessions; session ids and latencies will differ on your run).

## Quickstart

Run it (Docker Compose brings up Postgres alongside):

```bash
docker compose up -d --build
curl localhost:8087/healthz
```

```json
{"ok":true}
```

Or natively, against any PostgreSQL:

```bash
DATABASE_URL=postgres://breakwater:breakwater@localhost:5438/breakwater?sslmode=disable \
  NODES=node-a:2,node-b:2 go run ./cmd/breakwater
```

## Ask for a session

```bash
curl -s -X POST localhost:8087/sessions \
  -H 'Content-Type: application/json' \
  -d '{"node_id":"node-a","client_id":"client-1"}'
```

```json
{"session_id":"sess-5f81f5952fbb6c42533e3efb","node_id":"node-a"}
```

A second client takes the last slot on node-a. A third is refused —
exactly at capacity, with a `Retry-After` hint:

```bash
curl -s -i -X POST localhost:8087/sessions \
  -H 'Content-Type: application/json' \
  -d '{"node_id":"node-a","client_id":"client-3"}'
```

```
HTTP/1.1 429 Too Many Requests
Content-Type: application/json
Retry-After: 1

{"error":"node full"}
```

An unknown node is a 404, not a refusal:

```json
{"error":"node not found"}
```

When admission control itself is saturated (hardened mode, more
than 64 requests already in flight), the answer is `503` with
`Retry-After: 1` instead — the request is shed at the door rather
than queued into the database. Treat 429 and 503 the same way:
wait, then retry (see the client below).

## Release the session when you are done

```bash
curl -X DELETE localhost:8087/sessions/sess-5f81f5952fbb6c42533e3efb
# HTTP 204 No Content
```

Release is exactly-once: deleting the same session again is a
`404`, never a double release — the slot cannot be handed out twice.

## Read the stats

```bash
curl -s localhost:8087/stats
```

```json
{"mode":"hardened",
 "nodes":[{"id":"node-a","capacity":2,"used":2,"admitted_total":2,
           "refused_total":1,"shed_total":0},
          {"id":"node-b","capacity":2,"used":0,"admitted_total":0,
           "refused_total":0,"shed_total":0}],
 "requests":{"post_total":4,"admitted_total":2,"refused_total":1,
             "shed_total":0,"error_total":0,"delete_total":0},
 "latency_ms":{"count":4,"p50":0.967213,"p95":3.035692,"p99":3.035692}}
```

Per node: capacity, current `used`, and lifetime admitted / refused
/ shed totals. The latency snapshot is p50/p95/p99 over a ring
buffer of recent `POST /sessions` samples — a picture of recent
behaviour, not an all-time histogram. Browsers get the same data as
a plain HTML table (`Accept: text/html`).

## A client that survives the storm

Refusals are part of the protocol. The client discipline that
turns breakwater's protection into admission is: on 429/503, wait
`Retry-After` if one was sent, otherwise exponential backoff with
jitter — never retry immediately in a tight loop (that is the
retry storm the README measures).

```bash
#!/usr/bin/env bash
# acquire.sh — ask breakwater for a session; on 429/503, wait
# Retry-After (or jittered exponential backoff) and try again.
node=${1:-node-a} client=${2:-client-1} backoff=0.1
while true; do
  resp=$(curl -s -i -X POST localhost:8087/sessions \
    -H 'Content-Type: application/json' \
    -d "{\"node_id\":\"$node\",\"client_id\":\"$client\"}")
  code=$(printf '%s' "$resp" | sed -n '1s/.* \([0-9]*\) .*/\1/p')
  if [ "$code" = 201 ]; then printf '%s\n' "$resp" | tail -1; break; fi
  ra=$(printf '%s' "$resp" | awk 'tolower($1)=="retry-after:"{print $2}' | tr -d '\r')
  if [ -n "$ra" ]; then sleep "$ra"; else
    sleep "$(awk -v b="$backoff" 'BEGIN{srand(); printf "%.2f", b*(0.5+rand())}')"
    backoff=$(awk -v b="$backoff" 'BEGIN{printf "%.2f", (b*2>2)?2:b*2}')
  fi
done
```

Verified against the full node-a above: the script waited through
the 429s, and the moment one session was deleted it claimed the
freed slot:

```json
{"session_id":"sess-1feca4078b3a6ede14b41c55","node_id":"node-a"}
```

## Baseline mode

`BASELINE=1` runs the naive admission path (count the session
rows, compare, insert — the race the README measures). It exists
to be compared against, not to serve traffic:

```bash
BASELINE=1 DATABASE_URL=… go run ./cmd/breakwater
# breakwater listening on :8087 (mode=baseline, pool max conns=100, …)
```

`/stats` reports `"mode":"baseline"`, and there is no admission
control: nothing is shed, and under concurrency the node can be
admitted past its capacity.

## Configuration

| Env | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | — (required) | PostgreSQL DSN. No in-memory fallback, by design. |
| `PORT` | `8087` | Listen port. |
| `NODES` | `node-a:500,node-b:500` | Node capacities seeded at startup (`id:capacity` pairs). |
| `BASELINE` | unset | `BASELINE=1` selects the naive mode. |

Deploying on a server: see `DEPLOY.md`.
