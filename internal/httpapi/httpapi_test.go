package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/TanSayHuan1999/breakwater/internal/broker"
	"github.com/TanSayHuan1999/breakwater/internal/store"
)

// fakeStore mirrors the Postgres store's semantics in memory
// (TryIncrement atomic under the mutex).
type fakeStore struct {
	mu       sync.Mutex
	nodes    map[string]*fakeNode
	sessions map[string]store.Session
}

type fakeNode struct{ capacity, used int }

func newFakeStore(nodes ...store.Node) *fakeStore {
	f := &fakeStore{nodes: map[string]*fakeNode{}, sessions: map[string]store.Session{}}
	for _, n := range nodes {
		f.nodes[n.ID] = &fakeNode{capacity: n.Capacity}
	}
	return f
}

func (f *fakeStore) SeedNodes(_ context.Context, nodes []store.Node) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range nodes {
		f.nodes[n.ID] = &fakeNode{capacity: n.Capacity}
	}
	return nil
}

func (f *fakeStore) NodeCapacity(_ context.Context, id string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.nodes[id]
	if !ok {
		return 0, store.ErrNotFound
	}
	return n.capacity, nil
}

func (f *fakeStore) SessionCount(_ context.Context, nodeID string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, s := range f.sessions {
		if s.NodeID == nodeID {
			n++
		}
	}
	return n, nil
}

func (f *fakeStore) InsertSession(_ context.Context, s *store.Session) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sessions[s.ID] = *s
	return nil
}

func (f *fakeStore) TryIncrement(_ context.Context, id string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.nodes[id]
	if !ok || n.used >= n.capacity {
		return false, nil
	}
	n.used++
	return true, nil
}

func (f *fakeStore) Decrement(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n, ok := f.nodes[id]; ok && n.used > 0 {
		n.used--
	}
	return nil
}

func (f *fakeStore) DeleteSession(_ context.Context, id string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[id]
	if !ok {
		return "", store.ErrNotFound
	}
	delete(f.sessions, id)
	return s.NodeID, nil
}

func (f *fakeStore) ListNodes(_ context.Context) ([]store.NodeRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	counts := map[string]int{}
	for _, s := range f.sessions {
		counts[s.NodeID]++
	}
	var out []store.NodeRow
	for id, n := range f.nodes {
		out = append(out, store.NodeRow{ID: id, Capacity: n.capacity, Used: n.used, Sessions: counts[id]})
	}
	return out, nil
}

func newTestServer(mode broker.Mode) *httptest.Server {
	st := newFakeStore(store.Node{ID: "node-a", Capacity: 2})
	srv := &Server{Broker: broker.New(st, mode, broker.DefaultInFlightLimit)}
	return httptest.NewServer(srv.Routes())
}

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestHealthz(t *testing.T) {
	ts := newTestServer(broker.ModeHardened)
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if strings.TrimSpace(string(body)) != `{"ok":true}` {
		t.Fatalf("body = %s", body)
	}
}

func TestCreateAndDeleteSession(t *testing.T) {
	ts := newTestServer(broker.ModeHardened)
	defer ts.Close()

	resp := post(t, ts.URL+"/sessions", `{"node_id":"node-a","client_id":"c1"}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}
	var created createSessionResponse
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	if created.SessionID == "" || created.NodeID != "node-a" {
		t.Fatalf("created = %+v", created)
	}

	req, _ := http.NewRequest(http.MethodDelete, ts.URL+"/sessions/"+created.SessionID, nil)
	del, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	del.Body.Close()
	if del.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status = %d, want 204", del.StatusCode)
	}

	// Second delete of the same session is a 404.
	del2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	del2.Body.Close()
	if del2.StatusCode != http.StatusNotFound {
		t.Fatalf("second delete status = %d, want 404", del2.StatusCode)
	}
}

func TestCreateSessionFullAndUnknown(t *testing.T) {
	ts := newTestServer(broker.ModeHardened) // capacity 2
	defer ts.Close()
	for i := 0; i < 2; i++ {
		resp := post(t, ts.URL+"/sessions", `{"node_id":"node-a","client_id":"c"}`)
		resp.Body.Close()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("admit %d status = %d", i, resp.StatusCode)
		}
	}
	resp := post(t, ts.URL+"/sessions", `{"node_id":"node-a","client_id":"c"}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("full status = %d, want 429", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Error("429 response is missing the Retry-After header")
	}

	resp = post(t, ts.URL+"/sessions", `{"node_id":"nope","client_id":"c"}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown node status = %d, want 404", resp.StatusCode)
	}

	resp = post(t, ts.URL+"/sessions", `not json`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad body status = %d, want 400", resp.StatusCode)
	}
}

func TestStatsJSONAndHTML(t *testing.T) {
	ts := newTestServer(broker.ModeBaseline)
	defer ts.Close()
	resp := post(t, ts.URL+"/sessions", `{"node_id":"node-a","client_id":"c1"}`)
	resp.Body.Close()

	resp, err := http.Get(ts.URL + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var snap broker.Snapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatal(err)
	}
	if snap.Mode != "baseline" {
		t.Errorf("mode = %q, want baseline", snap.Mode)
	}
	if len(snap.Nodes) != 1 || snap.Nodes[0].ID != "node-a" || snap.Nodes[0].Used != 1 {
		t.Errorf("nodes = %+v", snap.Nodes)
	}
	if snap.Requests.AdmittedTotal != 1 || snap.Latency.Count != 1 {
		t.Errorf("requests = %+v latency = %+v", snap.Requests, snap.Latency)
	}

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/stats", nil)
	req.Header.Set("Accept", "text/html")
	page, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer page.Body.Close()
	if ct := page.Header.Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("HTML stats content-type = %q", ct)
	}
	body, _ := io.ReadAll(page.Body)
	if !strings.Contains(string(body), "node-a") || !strings.Contains(string(body), "<table") {
		t.Errorf("HTML stats page missing node table:\n%s", body)
	}
}
