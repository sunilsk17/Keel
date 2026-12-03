package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/replica"
	"github.com/sunilsk17/Keel/server"
)

// sampler polls every server's /status once per bucket and turns counter
// differences into per-bucket figures. A server that does not answer in
// time (for example, because it is paused) contributes nothing to that
// bucket.
type sampler struct {
	addrs  map[raft.NodeID]string
	client *http.Client

	mu         sync.Mutex
	prev       map[raft.NodeID]server.Status
	lead       raft.NodeID
	leadPID    int
	leaderTerm uint64
}

func newSampler(addrs map[raft.NodeID]string) *sampler {
	return &sampler{addrs: addrs, prev: make(map[raft.NodeID]server.Status), client: &http.Client{}}
}

// leader returns the most recently observed leader and its process ID.
func (s *sampler) leader() (raft.NodeID, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lead, s.leadPID
}

func (s *sampler) run(ctx context.Context, rec *recorder) {
	t := time.NewTicker(rec.width)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			s.sample(ctx, rec, now)
		}
	}
}

func (s *sampler) sample(ctx context.Context, rec *recorder, now time.Time) {
	ctx, cancel := context.WithTimeout(ctx, rec.width*8/10)
	defer cancel()
	type answer struct {
		id raft.NodeID
		st server.Status
		ok bool
	}
	answers := make(chan answer, len(s.addrs))
	for id, addr := range s.addrs {
		go func() {
			var st server.Status
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/status", nil)
			resp, err := s.client.Do(req)
			if err == nil {
				err = json.NewDecoder(resp.Body).Decode(&st)
				resp.Body.Close()
			}
			answers <- answer{id, st, err == nil}
		}()
	}
	cur := make(map[raft.NodeID]server.Status)
	for range s.addrs {
		if a := <-answers; a.ok {
			cur[a.id] = a.st
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	var b bucket
	var leadSt server.Status
	for _, st := range cur {
		if st.State == raft.StateLeader.String() && st.Term >= leadSt.Term {
			leadSt = st
		}
	}
	if leadSt.ID != raft.None {
		b.leader = leadSt.ID
		if leadSt.Term > s.leaderTerm {
			if s.leaderTerm != 0 {
				b.elections++
			}
			s.leaderTerm = leadSt.Term
		}
		s.lead, s.leadPID = leadSt.ID, leadSt.PID
		b.clientQueue, b.peerQueue = leadSt.ClientQueue, leadSt.PeerQueue
		if p, ok := s.prev[leadSt.ID]; ok && leadSt.UptimeMS > p.UptimeMS {
			b.leaderCPU = float64(leadSt.CPUMS-p.CPUMS) / float64(leadSt.UptimeMS-p.UptimeMS)
		}
	}
	for id, st := range cur {
		p, ok := s.prev[id]
		if !ok || st.UptimeMS < p.UptimeMS {
			// First sample, or the node restarted: its counters began at
			// zero.
			p = server.Status{}
		}
		d := diff(st.Work, p.Work)
		if id == leadSt.ID {
			// Commit rates come from the leader alone: a follower catching up
			// after a pause applies a backlog that was committed earlier. As
			// in the simulator, commits include duplicates.
			b.commits = d.AppliedCmds
			b.duplicates = d.DupApplied
		}
		b.proposed += d.Proposed
		b.dropped += d.Dropped
		b.rejected += d.Rejected
		b.coalesced += d.Coalesced
		b.cacheHits += d.CacheHits
		b.peerDrops += sub(st.PeerDrops, p.PeerDrops)
		b.clientDrops += sub(st.ClientDrops, p.ClientDrops)
		s.prev[id] = st
	}

	rec.mu.Lock()
	if dst := rec.at(now.Add(-rec.width / 2)); dst != nil {
		dst.leader, dst.elections, dst.leaderCPU = b.leader, dst.elections+b.elections, b.leaderCPU
		dst.clientQueue, dst.peerQueue = b.clientQueue, b.peerQueue
		dst.commits += b.commits
		dst.duplicates += b.duplicates
		dst.proposed += b.proposed
		dst.dropped += b.dropped
		dst.rejected += b.rejected
		dst.coalesced += b.coalesced
		dst.cacheHits += b.cacheHits
		dst.peerDrops += b.peerDrops
		dst.clientDrops += b.clientDrops
	}
	rec.mu.Unlock()
}

func sub(a, b uint64) uint64 {
	if a < b {
		return 0
	}
	return a - b
}

func diff(a, b replica.Work) replica.Work {
	return replica.Work{
		AppliedCmds: sub(a.AppliedCmds, b.AppliedCmds),
		DupApplied:  sub(a.DupApplied, b.DupApplied),
		Proposed:    sub(a.Proposed, b.Proposed),
		Dropped:     sub(a.Dropped, b.Dropped),
		Rejected:    sub(a.Rejected, b.Rejected),
		Coalesced:   sub(a.Coalesced, b.Coalesced),
		CacheHits:   sub(a.CacheHits, b.CacheHits),
	}
}
