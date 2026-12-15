// loadgen is breakwater's load harness. It is a measurement tool,
// not part of the service: every number it reports comes from real
// HTTP requests it made against a running breakwater instance, and
// it writes the raw outcome of a run to a JSON file so the published
// tables can be regenerated from the files, not from memory.
//
// Scenarios:
//
//	steady             fixed concurrency looping admit -> hold ->
//	                   release for a duration
//	herd               N clients fire one POST /sessions at the same
//	                   instant (barrier start), no retries
//	herd-retry-naive   herd, refused clients retry immediately, up to
//	                   -retries extra attempts
//	herd-retry-backoff herd, refused clients retry with exponential
//	                   backoff + full jitter, honouring Retry-After,
//	                   until -deadline
//	herd-failover      herd with backoff; a client that is refused
//	                   repeatedly on its node fails over to
//	                   -fallback-node and keeps trying there
//
// In the herd scenarios admitted sessions are held for the whole
// measurement window and released (DELETE) only after it closes, so
// capacity pressure is real for the full run.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ---- /stats snapshot shape (mirrors internal/broker) ----

type nodeSnapshot struct {
	ID            string `json:"id"`
	Capacity      int    `json:"capacity"`
	Used          int    `json:"used"`
	AdmittedTotal int64  `json:"admitted_total"`
	RefusedTotal  int64  `json:"refused_total"`
	ShedTotal     int64  `json:"shed_total"`
}

type statsSnapshot struct {
	Mode  string         `json:"mode"`
	Nodes []nodeSnapshot `json:"nodes"`
}

// ---- result file ----

type attemptRec struct {
	OffsetMs int64
	Status   int
	Node     string
}

type latencySummary struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

type perNode struct {
	Attempts int `json:"attempts"`
	Admitted int `json:"admitted"`
}

type result struct {
	Scenario            string              `json:"scenario"`
	Mode                string              `json:"mode"`
	StartedAt           string              `json:"started_at"`
	StartedAtUnixMs     int64               `json:"started_at_unix_ms"`
	Environment         map[string]string   `json:"environment"`
	Params              map[string]any      `json:"params"`
	StatsBefore         json.RawMessage     `json:"stats_before"`
	StatsAfter          json.RawMessage     `json:"stats_after"`
	Clients             int                 `json:"clients"`
	Attempts            int                 `json:"attempts"`
	AdmittedClients     int                 `json:"admitted_clients"`
	SuccessPct          *float64            `json:"success_pct,omitempty"`
	AttemptsByStatus    map[string]int      `json:"attempts_by_status"`
	OverAdmission       int                 `json:"over_admission"`
	OverAdmissionByNode map[string]int      `json:"over_admission_by_node,omitempty"`
	LatencyMs           latencySummary      `json:"latency_ms_all_attempts"`
	LatencySuccessMs    latencySummary      `json:"latency_ms_successful_attempts"`
	WallTimeS           float64             `json:"wall_time_s"`
	PerNode             map[string]*perNode `json:"per_node"`
	FailoverClients     int                 `json:"failover_clients,omitempty"`
	Cleanup             map[string]int      `json:"cleanup"`
	Timeline            [][3]any            `json:"timeline"` // [offset_ms, status, node]
}

// ---- shared run state ----

type runner struct {
	client *http.Client
	target string

	mu         sync.Mutex
	attempts   []attemptRec
	latAll     []float64
	latOK      []float64
	byStatus   map[string]int
	perNode    map[string]*perNode
	sessions   []string // admitted session ids held until cleanup
	admitted   int      // clients that got a session (herd scenarios)
	failovers  int
	deleted    int
	deleteErrs int
	start      time.Time
}

// record stores one attempt's metrics. It does not manage sessions;
// callers hold() ids they want kept until cleanup.
func (r *runner) record(node string, status int, lat time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.attempts = append(r.attempts, attemptRec{
		OffsetMs: time.Since(r.start).Milliseconds(),
		Status:   status,
		Node:     node,
	})
	ms := float64(lat.Microseconds()) / 1000.0
	r.latAll = append(r.latAll, ms)
	r.byStatus[strconv.Itoa(status)]++
	pn := r.perNode[node]
	if pn == nil {
		pn = &perNode{}
		r.perNode[node] = pn
	}
	pn.Attempts++
	if status == http.StatusCreated {
		r.latOK = append(r.latOK, ms)
		pn.Admitted++
	}
}

func (r *runner) hold(sessionID string) {
	if sessionID == "" {
		return
	}
	r.mu.Lock()
	r.sessions = append(r.sessions, sessionID)
	r.mu.Unlock()
}

func (r *runner) markAdmitted() {
	r.mu.Lock()
	r.admitted++
	r.mu.Unlock()
}

// attempt makes one POST /sessions and records it. Status 0 means a
// transport-level failure (timeout, connection refused, ...).
func (r *runner) attempt(node, clientID string) (status int, retryAfter time.Duration, sessionID string) {
	body := fmt.Sprintf(`{"node_id":%q,"client_id":%q}`, node, clientID)
	t0 := time.Now()
	resp, err := r.client.Post(r.target+"/sessions", "application/json", strings.NewReader(body))
	lat := time.Since(t0)
	if err != nil {
		r.record(node, 0, lat)
		return 0, 0, ""
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusCreated {
		var v struct {
			SessionID string `json:"session_id"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&v); err == nil {
			sessionID = v.SessionID
		}
	} else {
		_, _ = io.Copy(io.Discard, resp.Body)
	}
	if h := resp.Header.Get("Retry-After"); h != "" {
		if secs, err := strconv.Atoi(h); err == nil {
			retryAfter = time.Duration(secs) * time.Second
		}
	}
	r.record(node, resp.StatusCode, lat)
	return resp.StatusCode, retryAfter, sessionID
}

func (r *runner) deleteSession(id string) {
	req, _ := http.NewRequest(http.MethodDelete, r.target+"/sessions/"+id, nil)
	resp, err := r.client.Do(req)
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil || resp.StatusCode != http.StatusNoContent {
		r.deleteErrs++
	} else {
		r.deleted++
	}
	if resp != nil {
		resp.Body.Close()
	}
}

func backoffSleep(attempt int, ra time.Duration, base, max time.Duration, rnd *rand.Rand) time.Duration {
	d := base << attempt
	if d > max || d <= 0 {
		d = max
	}
	sleep := time.Duration(rnd.Int63n(int64(d) + 1)) // full jitter
	if ra > sleep {
		sleep = ra
	}
	return sleep
}

// runBackoffClient retries with backoff until admitted or deadline.
// If fallback is non-empty, the client fails over to it after 6
// consecutive refusals spanning at least 4s, and keeps trying there.
func (r *runner) runBackoffClient(clientID, node, fallback string, deadline time.Duration, base, max time.Duration, seed int64) {
	rnd := rand.New(rand.NewSource(seed))
	cur := node
	clientStart := time.Now()
	refusals := 0
	switched := false
	for att := 0; ; att++ {
		status, ra, sid := r.attempt(cur, clientID)
		if status == http.StatusCreated {
			r.hold(sid)
			r.markAdmitted()
			return
		}
		refusals++
		if fallback != "" && !switched && cur != fallback &&
			refusals >= 6 && time.Since(clientStart) >= 4*time.Second {
			cur = fallback
			switched = true
			r.mu.Lock()
			r.failovers++
			r.mu.Unlock()
		}
		if time.Since(clientStart) >= deadline {
			return
		}
		time.Sleep(backoffSleep(att, ra, base, max, rnd))
	}
}

func fetchStats(target string) (json.RawMessage, *statsSnapshot, error) {
	resp, err := http.Get(target + "/stats")
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}
	var snap statsSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, nil, err
	}
	return raw, &snap, nil
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(p / 100.0 * float64(len(sorted)))
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func summarize(lat []float64) latencySummary {
	if len(lat) == 0 {
		return latencySummary{}
	}
	s := append([]float64(nil), lat...)
	sort.Float64s(s)
	return latencySummary{
		P50: percentile(s, 50),
		P95: percentile(s, 95),
		P99: percentile(s, 99),
		Max: s[len(s)-1],
	}
}

func main() {
	var (
		target       = flag.String("target", "http://127.0.0.1:18087", "breakwater base URL")
		scenario     = flag.String("scenario", "herd", "steady|herd|herd-retry-naive|herd-retry-backoff|herd-failover")
		clients      = flag.Int("clients", 1200, "number of clients (herd size / steady concurrency)")
		node         = flag.String("node", "node-a", "primary node id")
		fallbackNode = flag.String("fallback-node", "node-b", "failover node id (herd-failover)")
		duration     = flag.Duration("duration", 20*time.Second, "steady: run duration")
		hold         = flag.Duration("hold", time.Second, "steady: how long an admitted session is held before release")
		retries      = flag.Int("retries", 5, "herd-retry-naive: extra immediate attempts after the first")
		deadline     = flag.Duration("deadline", 30*time.Second, "backoff scenarios: per-client retry deadline")
		baseBackoff  = flag.Duration("base-backoff", 100*time.Millisecond, "backoff: initial backoff")
		maxBackoff   = flag.Duration("max-backoff", 2*time.Second, "backoff: backoff cap")
		out          = flag.String("out", "", "result JSON output path (required)")
		vmInfo       = flag.String("vm-info", "unknown", "environment: VM description")
		pgVersion    = flag.String("pg-version", "unknown", "environment: Postgres version")
		gitCommit    = flag.String("git-commit", "unknown", "environment: breakwater git commit")
	)
	flag.Parse()
	if *out == "" {
		fmt.Fprintln(os.Stderr, "loadgen: -out is required")
		os.Exit(2)
	}

	tr := &http.Transport{
		MaxIdleConns:        8192,
		MaxIdleConnsPerHost: 8192,
	}
	r := &runner{
		client:   &http.Client{Transport: tr, Timeout: 120 * time.Second},
		target:   strings.TrimRight(*target, "/"),
		byStatus: map[string]int{},
		perNode:  map[string]*perNode{},
	}

	rawBefore, snapBefore, err := fetchStats(r.target)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadgen: fetching /stats before: %v\n", err)
		os.Exit(1)
	}

	r.start = time.Now()
	startedAt := r.start

	switch *scenario {
	case "steady":
		var wg sync.WaitGroup
		for i := 0; i < *clients; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				cid := fmt.Sprintf("steady-%d", i)
				end := startedAt.Add(*duration)
				for time.Now().Before(end) {
					status, _, sid := r.attempt(*node, cid)
					if status == http.StatusCreated && sid != "" {
						time.Sleep(*hold)
						r.deleteSession(sid)
					} else if status != http.StatusCreated {
						time.Sleep(100 * time.Millisecond)
					}
				}
			}(i)
		}
		wg.Wait()

	case "herd", "herd-retry-naive", "herd-retry-backoff", "herd-failover":
		startCh := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < *clients; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				cid := fmt.Sprintf("client-%d", i)
				<-startCh
				switch *scenario {
				case "herd":
					if status, _, sid := r.attempt(*node, cid); status == http.StatusCreated {
						r.hold(sid)
						r.markAdmitted()
					}
				case "herd-retry-naive":
					for att := 0; att <= *retries; att++ {
						if status, _, sid := r.attempt(*node, cid); status == http.StatusCreated {
							r.hold(sid)
							r.markAdmitted()
							return
						}
					}
				case "herd-retry-backoff":
					r.runBackoffClient(cid, *node, "", *deadline, *baseBackoff, *maxBackoff, int64(i)*7919+13)
				case "herd-failover":
					r.runBackoffClient(cid, *node, *fallbackNode, *deadline, *baseBackoff, *maxBackoff, int64(i)*7919+13)
				}
			}(i)
		}
		close(startCh)
		wg.Wait()

	default:
		fmt.Fprintf(os.Stderr, "loadgen: unknown scenario %q\n", *scenario)
		os.Exit(2)
	}
	wall := time.Since(startedAt)

	// Cleanup: release everything still held (steady releases its
	// own sessions as it goes; herd scenarios hold until here).
	r.cleanupHeld()

	rawAfter, snapAfter, err := fetchStats(r.target)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadgen: fetching /stats after: %v\n", err)
		os.Exit(1)
	}

	res := &result{
		Scenario:        *scenario,
		Mode:            snapBefore.Mode,
		StartedAt:       startedAt.Format(time.RFC3339),
		StartedAtUnixMs: startedAt.UnixMilli(),
		Environment: map[string]string{
			"vm":         *vmInfo,
			"postgres":   *pgVersion,
			"git_commit": *gitCommit,
			"topology":   "loadgen, service and Postgres co-located on one VM",
		},
		Params: map[string]any{
			"clients": *clients, "node": *node, "fallback_node": *fallbackNode,
			"duration_s": duration.Seconds(), "hold_s": hold.Seconds(),
			"retries": *retries, "deadline_s": deadline.Seconds(),
			"base_backoff_ms": baseBackoff.Milliseconds(), "max_backoff_ms": maxBackoff.Milliseconds(),
		},
		StatsBefore:      rawBefore,
		StatsAfter:       rawAfter,
		Clients:          *clients,
		Attempts:         len(r.attempts),
		AttemptsByStatus: r.byStatus,
		LatencyMs:        summarize(r.latAll),
		LatencySuccessMs: summarize(r.latOK),
		WallTimeS:        wall.Seconds(),
		PerNode:          r.perNode,
		FailoverClients:  r.failovers,
		Cleanup:          map[string]int{"deleted": r.deleted, "delete_errors": r.deleteErrs},
	}
	if *scenario == "steady" {
		// Clients loop, so per-client success is meaningless; the
		// admitted-session count is the 201 total.
		res.AdmittedClients = r.byStatus["201"]
	} else {
		res.AdmittedClients = r.admitted
		pct := float64(r.admitted) / float64(*clients) * 100
		res.SuccessPct = &pct
	}

	// Over-admission: sessions admitted to a node beyond its capacity,
	// from the service's own counters (delta over the run). The
	// runner guarantees a fresh, empty DB per run, so for the herd
	// scenarios (sessions held concurrently) a delta above capacity
	// is exactly the overshoot. Steady is excluded: its cumulative
	// admits legitimately exceed capacity over time.
	overByNode := map[string]int{}
	totalOver := 0
	if strings.HasPrefix(*scenario, "herd") {
		beforeAdmitted := map[string]int64{}
		for _, n := range snapBefore.Nodes {
			beforeAdmitted[n.ID] = n.AdmittedTotal
		}
		for _, n := range snapAfter.Nodes {
			delta := n.AdmittedTotal - beforeAdmitted[n.ID]
			if over := int(delta) - n.Capacity; over > 0 {
				overByNode[n.ID] = over
				totalOver += over
			}
		}
	}
	if len(overByNode) > 0 {
		res.OverAdmissionByNode = overByNode
	}
	res.OverAdmission = totalOver

	res.Timeline = make([][3]any, len(r.attempts))
	for i, a := range r.attempts {
		res.Timeline[i] = [3]any{a.OffsetMs, a.Status, a.Node}
	}

	f, err := os.Create(*out)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadgen: creating result: %v\n", err)
		os.Exit(1)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := enc.Encode(res); err != nil {
		fmt.Fprintf(os.Stderr, "loadgen: writing result: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("loadgen: %s mode=%s clients=%d attempts=%d admitted=%d over=%d wall=%.1fs -> %s\n",
		*scenario, res.Mode, *clients, res.Attempts, res.AdmittedClients, res.OverAdmission, res.WallTimeS, *out)
}

// cleanupHeld releases all held sessions with a small worker pool.
func (r *runner) cleanupHeld() {
	r.mu.Lock()
	ids := append([]string(nil), r.sessions...)
	r.sessions = nil
	r.mu.Unlock()
	var wg sync.WaitGroup
	ch := make(chan string)
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range ch {
				r.deleteSession(id)
			}
		}()
	}
	for _, id := range ids {
		ch <- id
	}
	close(ch)
	wg.Wait()
}
