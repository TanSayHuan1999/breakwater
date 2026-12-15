// Package config loads breakwater's environment configuration.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// NodeSeed is one node's id + session capacity, from the NODES env var.
type NodeSeed struct {
	ID       string
	Capacity int
}

// Config is everything the broker needs from the environment.
type Config struct {
	// DatabaseURL is the PostgreSQL DSN. Required: breakwater's whole
	// subject is database admission behaviour, so unlike modelgate
	// there is deliberately no in-memory fallback — running without
	// Postgres would fake the thing being measured.
	DatabaseURL string
	Port        string

	// Baseline selects the naive admission path (BASELINE=1). The
	// baseline exists to be measured against the hardened path.
	Baseline bool

	// Nodes are seeded at startup from NODES ("node-a:500,node-b:500").
	Nodes []NodeSeed
}

func Load() (*Config, error) {
	c := &Config{
		DatabaseURL: os.Getenv("DATABASE_URL"),
		Port:        envOr("PORT", "8087"),
		Baseline:    os.Getenv("BASELINE") == "1",
	}
	if c.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required (no in-memory fallback by design — see package doc)")
	}
	nodes, err := parseNodes(envOr("NODES", "node-a:500,node-b:500"))
	if err != nil {
		return nil, err
	}
	c.Nodes = nodes
	return c, nil
}

func parseNodes(s string) ([]NodeSeed, error) {
	var out []NodeSeed
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, capStr, ok := strings.Cut(part, ":")
		if !ok || id == "" {
			return nil, fmt.Errorf("NODES entry %q: want id:capacity", part)
		}
		capacity, err := strconv.Atoi(capStr)
		if err != nil || capacity < 0 {
			return nil, fmt.Errorf("NODES entry %q: capacity must be a non-negative integer", part)
		}
		out = append(out, NodeSeed{ID: id, Capacity: capacity})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("NODES must name at least one node")
	}
	return out, nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
