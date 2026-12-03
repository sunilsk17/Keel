package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"

	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/replica"
	"github.com/sunilsk17/Keel/transport"
)

// Status is a snapshot of a server's state, refreshed on every tick and
// served as JSON at /status.
type Status struct {
	ID        raft.NodeID     `json:"id"`
	State     string          `json:"state"`
	Term      uint64          `json:"term"`
	Leader    raft.NodeID     `json:"leader"`
	Commit    uint64          `json:"commit"`
	Applied   uint64          `json:"applied"`
	LastIndex uint64          `json:"last_index"`
	Voters    []raft.NodeID   `json:"voters"`
	Work      replica.Work    `json:"work"`
	Limit     int             `json:"admission_limit"`
	Inflight  int             `json:"inflight"`
	Transport transport.Stats `json:"transport"`

	PeerQueue   int    `json:"peer_queue"`
	ClientQueue int    `json:"client_queue"`
	PeerDrops   uint64 `json:"peer_drops"`
	ClientDrops uint64 `json:"client_drops"`
	UptimeMS    int64  `json:"uptime_ms"`
	// CPUMS is the CPU time the process has used, in milliseconds, where
	// the platform reports it.
	CPUMS int64 `json:"cpu_ms"`
	PID   int   `json:"pid"`
}

// publishStatus refreshes the status snapshot. It runs on the event loop.
func (s *Server) publishStatus() {
	rs := s.rep.Status()
	st := Status{
		ID:        s.cfg.ID,
		State:     rs.State.String(),
		Term:      rs.Term,
		Leader:    rs.Lead,
		Commit:    rs.Commit,
		Applied:   s.rep.Store().Applied(),
		LastIndex: rs.LastIndex,
		Voters:    rs.Conf.Voters,
		Work:      s.rep.Work(),
		Transport: s.tr.Stats(),
		UptimeMS:  s.now().Milliseconds(),
		CPUMS:     cpuTime().Milliseconds(),
		PID:       os.Getpid(),
	}
	st.Limit, st.Inflight = s.rep.AdmissionLimit()
	s.mu.Lock()
	st.ClientQueue = s.inbox.ClientLen()
	st.PeerQueue = s.inbox.Len() - st.ClientQueue
	st.PeerDrops, st.ClientDrops = s.peerDrops, s.clientDrops
	s.mu.Unlock()
	s.statusMu.Lock()
	s.status = st
	s.statusMu.Unlock()
}

// Status returns the latest status snapshot.
func (s *Server) Status() Status {
	s.statusMu.Lock()
	defer s.statusMu.Unlock()
	return s.status
}

func (s *Server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(s.Status())
	})
	// POST /members?add=4 or /members?remove=2
	mux.HandleFunc("POST /members", func(w http.ResponseWriter, r *http.Request) {
		var cc raft.ConfChange
		q := r.URL.Query()
		switch {
		case q.Get("add") != "":
			cc.Type = raft.ConfChangeAddNode
			cc.Node = parseID(q.Get("add"))
		case q.Get("remove") != "":
			cc.Type = raft.ConfChangeRemoveNode
			cc.Node = parseID(q.Get("remove"))
		}
		if cc.Node == raft.None {
			http.Error(w, "want add=<id> or remove=<id>", http.StatusBadRequest)
			return
		}
		err := s.ChangeMembership(cc)
		switch {
		case errors.Is(err, ErrNotLeader):
			http.Error(w, fmt.Sprintf("not the leader; try node %d", s.Status().Leader), http.StatusConflict)
		case err != nil:
			http.Error(w, err.Error(), http.StatusConflict)
		default:
			fmt.Fprintln(w, "proposed")
		}
	})
	return mux
}

func parseID(s string) raft.NodeID {
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return raft.None
	}
	return raft.NodeID(v)
}
