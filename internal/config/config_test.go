package config

import "testing"

func TestParseNodes(t *testing.T) {
	nodes, err := parseNodes("node-a:500, node-b:250")
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 2 || nodes[0] != (NodeSeed{ID: "node-a", Capacity: 500}) ||
		nodes[1] != (NodeSeed{ID: "node-b", Capacity: 250}) {
		t.Fatalf("nodes = %+v", nodes)
	}
	for _, bad := range []string{"", "node-a", "node-a:", "node-a:-1", "node-a:abc", ":500"} {
		if _, err := parseNodes(bad); err == nil {
			t.Errorf("parseNodes(%q): expected error", bad)
		}
	}
}
