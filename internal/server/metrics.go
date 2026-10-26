package server

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

// Handler serves /metrics in the text format of Prometheus, and /ready for probes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", s.serveMetrics)
	mux.HandleFunc("GET /ready", s.serveReady)
	return mux
}

// serveReady succeeds if the member belongs to a cluster and hears its leader.
func (s *Server) serveReady(w http.ResponseWriter, r *http.Request) {
	ready, err := callMember(r.Context(), s, 0, func(m *member, done func(bool, error)) {
		done(m.raft.Status().Leader != 0, nil)
	})
	if err != nil || !ready {
		http.Error(w, "no leader", http.StatusServiceUnavailable)
	}
}

func (s *Server) serveMetrics(w http.ResponseWriter, r *http.Request) {
	text, err := runInLoop(r.Context(), s, 0, func(done func(string, error)) error {
		done(s.metrics(), nil)
		return nil
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprint(w, text) //nolint:errcheck // the caller has gone
}

func (s *Server) metrics() string {
	var b strings.Builder
	write := func(name, kind, help string, value any) {
		fmt.Fprintf(&b, "# HELP schedd_%s %s\n# TYPE schedd_%[1]s %[3]s\nschedd_%[1]s %[4]v\n", name, help, kind, value)
	}
	write("waiting_requests", "gauge", "Requests without an answer.", s.requests.Load())
	if s.member == nil {
		return b.String()
	}
	status, stats := s.member.raft.Status(), s.member.scheduler.Stats()
	leading := 0
	if status.Role == raft.Leader {
		leading = 1
	}
	write("leader", "gauge", "1 if this member leads.", leading)
	write("term", "gauge", "Current term.", status.CurrentTerm)
	write("commit_index", "counter", "Last committed entry.", status.CommitIndex)
	write("applied_index", "counter", "Last applied entry.", status.LastApplied)
	write("log_entries", "gauge", "Entries after the base of the log.", status.LastIndex-status.BaseIndex)
	write("dropped_messages_total", "counter", "Messages to members that were too slow.", s.member.transport.dropped.Load())
	write("turns_total", "counter", "Turns of the loop.", s.turns)
	write("turn_seconds_total", "counter", "Time spent in turns, mostly on syncs.", s.turnTime.Seconds())
	write("workflows", "gauge", "Workflows in the state.", stats.Workflows)
	write("ready_tasks", "gauge", "Tasks that wait for a worker.", stats.Ready)
	write("leased_tasks", "gauge", "Tasks with a lease.", stats.Leased)
	write("state_bytes", "gauge", "Used part of the byte budget.", stats.Bytes)
	return b.String()
}
