-- breakwater schema (stage 1). Idempotent: applied at every boot.
--
-- nodes.used is the per-node session counter. ONLY the hardened
-- admission path maintains it (atomically, in the same statement that
-- checks capacity). The baseline path ignores it and counts rows in
-- sessions instead — that contrast is the point of the experiment.

CREATE TABLE IF NOT EXISTS nodes (
    id       TEXT PRIMARY KEY,
    capacity INT NOT NULL,
    used     INT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sessions (
    id         TEXT PRIMARY KEY,
    node_id    TEXT NOT NULL REFERENCES nodes(id),
    client_id  TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS sessions_node ON sessions (node_id);
