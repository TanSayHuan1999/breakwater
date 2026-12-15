// Package httpapi is breakwater's HTTP surface: session admission,
// release, health, and the /stats JSON + HTML views.
package httpapi

import (
	"encoding/json"
	"errors"
	"html/template"
	"net/http"
	"strings"
	"time"

	"github.com/TanSayHuan1999/breakwater/internal/broker"
)

// Server wires the HTTP handlers to a Broker.
type Server struct {
	Broker *broker.Broker
}

// Routes returns the HTTP handler for the whole service.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /sessions", s.handleCreateSession)
	mux.HandleFunc("DELETE /sessions/{id}", s.handleDeleteSession)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /stats", s.handleStats)
	return mux
}

type createSessionRequest struct {
	NodeID   string `json:"node_id"`
	ClientID string `json:"client_id"`
}

type createSessionResponse struct {
	SessionID string `json:"session_id"`
	NodeID    string `json:"node_id"`
}

func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() { s.Broker.Stats().RecordLatency(time.Since(start)) }()

	var req createSessionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.NodeID == "" || req.ClientID == "" {
		writeError(w, http.StatusBadRequest, "node_id and client_id are required")
		return
	}
	sess, err := s.Broker.Admit(r.Context(), req.NodeID, req.ClientID)
	switch {
	case err == nil:
		writeJSON(w, http.StatusCreated, createSessionResponse{SessionID: sess.ID, NodeID: sess.NodeID})
	case errors.Is(err, broker.ErrNodeNotFound):
		writeError(w, http.StatusNotFound, "node not found")
	case errors.Is(err, broker.ErrNodeFull):
		// Full is a normal, expected answer under load — tell the
		// client when a retry is worth attempting.
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "node full")
	case errors.Is(err, broker.ErrShed):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "shed by admission control")
	default:
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func (s *Server) handleDeleteSession(w http.ResponseWriter, r *http.Request) {
	err := s.Broker.Release(r.Context(), r.PathValue("id"))
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, broker.ErrSessionNotFound):
		writeError(w, http.StatusNotFound, "session not found")
	default:
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// handleStats serves JSON by default and a plain HTML table to
// browsers (Accept: text/html) — same data, no JS framework.
func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	snap, err := s.Broker.Snapshot(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	if strings.Contains(r.Header.Get("Accept"), "text/html") {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = statsPage.Execute(w, snap)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

var statsPage = template.Must(template.New("stats").Parse(`<!DOCTYPE html>
<html lang="en">
<head><meta charset="utf-8"><title>breakwater — stats</title></head>
<body>
<h1>breakwater</h1>
<p>Mode: <strong>{{.Mode}}</strong></p>
<h2>Nodes</h2>
<table border="1" cellspacing="0" cellpadding="4">
<tr><th>Node</th><th>Capacity</th><th>Used</th><th>Admitted</th><th>Refused (full)</th><th>Shed</th></tr>
{{range .Nodes}}<tr><td>{{.ID}}</td><td>{{.Capacity}}</td><td>{{.Used}}</td><td>{{.AdmittedTotal}}</td><td>{{.RefusedTotal}}</td><td>{{.ShedTotal}}</td></tr>
{{end}}</table>
<h2>Requests</h2>
<table border="1" cellspacing="0" cellpadding="4">
<tr><th>POST total</th><th>Admitted</th><th>Refused</th><th>Shed</th><th>Errors</th><th>Deletes</th></tr>
<tr><td>{{.Requests.PostTotal}}</td><td>{{.Requests.AdmittedTotal}}</td><td>{{.Requests.RefusedTotal}}</td><td>{{.Requests.ShedTotal}}</td><td>{{.Requests.ErrorTotal}}</td><td>{{.Requests.DeleteTotal}}</td></tr>
</table>
<h2>Latency — POST /sessions (recent samples, ms)</h2>
<table border="1" cellspacing="0" cellpadding="4">
<tr><th>Samples</th><th>p50</th><th>p95</th><th>p99</th></tr>
<tr><td>{{.Latency.Count}}</td><td>{{printf "%.2f" .Latency.P50}}</td><td>{{printf "%.2f" .Latency.P95}}</td><td>{{printf "%.2f" .Latency.P99}}</td></tr>
</table>
</body>
</html>`))

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
