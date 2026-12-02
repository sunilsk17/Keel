package raft

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

func withPreVote(c *Config)     { c.PreVote = true }
func withCheckQuorum(c *Config) { c.CheckQuorum = true }

func TestElectsSingleLeader(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*Config)
	}{
		{"plain", nil},
		{"prevote", []func(*Config){withPreVote}},
		{"prevote+checkquorum", []func(*Config){withPreVote, withCheckQuorum}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, n := range []int{1, 3, 5} {
				nw := newNetwork(t, n, tc.opts...)
				lead := nw.waitLeader()
				term := nw.status(lead).Term
				for _, id := range nw.ids {
					st := nw.status(id)
					if st.Lead != lead || st.Term != term {
						t.Fatalf("n=%d: node %d sees lead=%d term=%d, want lead=%d term=%d", n, id, st.Lead, st.Term, lead, term)
					}
				}
			}
		})
	}
}

func TestReplicatesAndCommits(t *testing.T) {
	nw := newNetwork(t, 3)
	lead := nw.waitLeader()
	for i := range 20 {
		nw.propose(lead, fmt.Sprintf("cmd-%d", i))
	}
	nw.tick(2)
	want := nw.nodes[lead].appliedData()
	if len(want) != 20 {
		t.Fatalf("leader applied %d commands, want 20", len(want))
	}
	for _, id := range nw.ids {
		if got := nw.nodes[id].appliedData(); !slices.Equal(got, want) {
			t.Fatalf("node %d applied %v, want %v", id, got, want)
		}
	}
}

func TestProposeOnFollowerFails(t *testing.T) {
	nw := newNetwork(t, 3)
	lead := nw.waitLeader()
	for _, id := range nw.ids {
		if id == lead {
			continue
		}
		if _, _, err := nw.nodes[id].rn.Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("propose on follower %d: err=%v, want ErrNotLeader", id, err)
		}
	}
}

func TestPartitionedLeaderLosesUncommittedEntries(t *testing.T) {
	nw := newNetwork(t, 3, withPreVote, withCheckQuorum)
	old := nw.waitLeader()
	nw.propose(old, "committed")
	nw.tick(2)

	nw.isolate(old)
	nw.propose(old, "lost") // cannot commit without a quorum
	lead := nw.waitLeader()
	for lead == old {
		nw.tick(1)
		lead = nw.leader()
	}
	if lead == old || lead == None {
		t.Fatalf("expected a new leader, got %d", lead)
	}
	nw.propose(lead, "after")
	nw.heal()
	nw.tick(30)

	want := []string{"committed", "after"}
	for _, id := range nw.ids {
		if got := nw.nodes[id].appliedData(); !slices.Equal(got, want) {
			t.Fatalf("node %d applied %v, want %v", id, got, want)
		}
	}
}

// TestCommitOnlyCurrentTerm checks the rule from §5.4.2 (Figure 8 in the Raft
// paper): a leader may not commit an entry from an earlier term merely because
// it is stored on a majority.
func TestCommitOnlyCurrentTerm(t *testing.T) {
	cfg := testConfig(1, 1)
	st := PersistentState{
		HardState: HardState{Term: 2},
		Snapshot:  &Snapshot{Conf: ConfState{Voters: []NodeID{1, 2, 3}}},
		Entries:   entriesWithTerms(1, 2),
	}
	r, err := newRaft(cfg, st)
	if err != nil {
		t.Fatal(err)
	}
	r.becomeCandidate() // term 3
	r.becomeLeader()    // appends a no-op at index 3, term 3
	r.msgs = nil

	// Node 2 holds the term-2 entry at index 2; with the leader that is a
	// majority, but the entry is from an earlier term.
	r.prs[2].maybeUpdate(2)
	if r.maybeCommit() {
		t.Fatalf("committed index %d from an earlier term", r.log.committed)
	}
	if r.log.committed != 0 {
		t.Fatalf("committed=%d, want 0", r.log.committed)
	}
	// Once the current-term no-op is on a majority, everything before it
	// commits too.
	r.prs[2].maybeUpdate(3)
	if !r.maybeCommit() || r.log.committed != 3 {
		t.Fatalf("committed=%d, want 3", r.log.committed)
	}
}

// TestFigure7Convergence starts the leader of the Raft paper's Figure 7 next to
// each of the follower logs (a)-(f) and checks that replication converges.
func TestFigure7Convergence(t *testing.T) {
	leaderLog := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	followers := map[string][]uint64{
		"a": {1, 1, 1, 4, 4, 5, 5, 6, 6},
		"b": {1, 1, 1, 4},
		"c": {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},
		"d": {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7},
		"e": {1, 1, 1, 4, 4, 4, 4},
		"f": {1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
	}
	for name, flog := range followers {
		t.Run(name, func(t *testing.T) {
			nw := &network{t: t, nodes: map[NodeID]*testNode{}, cut: map[[2]NodeID]bool{}, seed: 7}
			conf := ConfState{Voters: []NodeID{1, 2, 3}}
			mk := func(terms []uint64) *memStorage {
				return &memStorage{hs: HardState{Term: 7}, snap: &Snapshot{Conf: conf.Clone()}, ents: entriesWithTerms(terms...)}
			}
			nw.addNode(1, mk(leaderLog))
			nw.addNode(2, mk(flog))
			nw.addNode(3, mk(leaderLog))
			if err := nw.nodes[1].rn.Campaign(); err != nil {
				t.Fatal(err)
			}
			nw.deliver()
			if nw.leader() != 1 {
				t.Fatalf("node 1 did not win the election (leader=%d)", nw.leader())
			}
			nw.propose(1, "x")
			nw.tick(5)
			want, _ := nw.nodes[1].rn.Entries(1, nw.status(1).LastIndex)
			got, err := nw.nodes[2].rn.Entries(1, nw.status(2).LastIndex)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(want) {
				t.Fatalf("follower has %d entries, leader %d", len(got), len(want))
			}
			for i := range want {
				if got[i].Term != want[i].Term || string(got[i].Data) != string(want[i].Data) {
					t.Fatalf("entry %d differs: %+v vs %+v", i+1, got[i], want[i])
				}
			}
		})
	}
}

func TestFastBacktrackingBoundsRoundTrips(t *testing.T) {
	// The follower has 50 uncommitted entries from term 2 that the leader
	// (term 3 entries) must overwrite. Probing one index at a time would take
	// ~50 rejections; the term-based hint should need only a couple.
	leaderTerms := []uint64{1, 1}
	followerTerms := []uint64{1, 1}
	for range 50 {
		leaderTerms = append(leaderTerms, 3)
		followerTerms = append(followerTerms, 2)
	}
	nw := &network{t: t, nodes: map[NodeID]*testNode{}, cut: map[[2]NodeID]bool{}, seed: 3}
	conf := ConfState{Voters: []NodeID{1, 2, 3}}
	nw.addNode(1, &memStorage{hs: HardState{Term: 3}, snap: &Snapshot{Conf: conf.Clone()}, ents: entriesWithTerms(leaderTerms...)})
	nw.addNode(2, &memStorage{hs: HardState{Term: 3}, snap: &Snapshot{Conf: conf.Clone()}, ents: entriesWithTerms(followerTerms...)})
	nw.addNode(3, &memStorage{hs: HardState{Term: 3}, snap: &Snapshot{Conf: conf.Clone()}, ents: entriesWithTerms(leaderTerms...)})

	rejections := 0
	nw.filter = func(m Message) bool {
		if m.Type == MsgAppResp && m.Reject && m.From == 2 {
			rejections++
		}
		return true
	}
	if err := nw.nodes[1].rn.Campaign(); err != nil {
		t.Fatal(err)
	}
	nw.deliver()
	nw.tick(3)
	if rejections > 3 {
		t.Fatalf("follower rejected %d appends; fast backtracking should need at most 3", rejections)
	}
	if a, b := nw.status(1).LastIndex, nw.status(2).LastIndex; a != b {
		t.Fatalf("follower last index %d, leader %d", b, a)
	}
}

func TestCheckQuorumStepsDownIsolatedLeader(t *testing.T) {
	nw := newNetwork(t, 3, withCheckQuorum)
	lead := nw.waitLeader()
	nw.isolate(lead)
	nw.tick(2 * nw.nodes[lead].cfg.ElectionTick)
	if st := nw.status(lead); st.State == StateLeader {
		t.Fatalf("isolated leader %d did not step down (term %d)", lead, st.Term)
	}
}

func TestLeaderWithoutCheckQuorumStaysLeaderWhenIsolated(t *testing.T) {
	nw := newNetwork(t, 3)
	lead := nw.waitLeader()
	nw.isolate(lead)
	nw.tick(5 * nw.nodes[lead].cfg.ElectionTick)
	if st := nw.status(lead); st.State != StateLeader {
		t.Fatalf("leader stepped down without check-quorum: %v", st.State)
	}
}

func TestPreVotePreventsDisruption(t *testing.T) {
	run := func(t *testing.T, opts ...func(*Config)) (disrupted bool) {
		nw := newNetwork(t, 3, opts...)
		lead := nw.waitLeader()
		term := nw.status(lead).Term
		var victim NodeID
		for _, id := range nw.ids {
			if id != lead {
				victim = id
				break
			}
		}
		nw.isolate(victim)
		nw.tick(100)
		nw.heal()
		nw.tick(20)
		return nw.leader() != lead || nw.status(nw.leader()).Term != term
	}
	if run(t, withPreVote, withCheckQuorum) {
		t.Fatal("a rejoining follower disrupted the leader despite pre-vote")
	}
	if !run(t) {
		t.Fatal("expected disruption without pre-vote (test is not exercising the scenario)")
	}
}

func TestPreVoteDoesNotInflateTerm(t *testing.T) {
	nw := newNetwork(t, 3, withPreVote)
	lead := nw.waitLeader()
	var victim NodeID
	for _, id := range nw.ids {
		if id != lead {
			victim = id
		}
	}
	before := nw.status(victim).Term
	nw.isolate(victim)
	nw.tick(200)
	if after := nw.status(victim).Term; after != before {
		t.Fatalf("isolated pre-voting node moved from term %d to %d", before, after)
	}
}

func TestReadIndexNeedsQuorum(t *testing.T) {
	nw := newNetwork(t, 3, withCheckQuorum, withPreVote)
	lead := nw.waitLeader()
	nw.propose(lead, "v1")

	if err := nw.nodes[lead].rn.ReadIndex(42); err != nil {
		t.Fatal(err)
	}
	nw.deliver()
	reads := nw.nodes[lead].reads
	if len(reads) != 1 || reads[0].Ctx != 42 || reads[0].Index < 2 {
		t.Fatalf("reads=%+v, want one read for ctx 42 at index >= 2", reads)
	}

	nw.isolate(lead)
	if err := nw.nodes[lead].rn.ReadIndex(43); err != nil {
		t.Fatal(err)
	}
	nw.tick(5)
	if got := nw.nodes[lead].reads; len(got) != 1 {
		t.Fatalf("isolated leader confirmed a read: %+v", got)
	}
}

func TestReadIndexWaitsForCommitInTerm(t *testing.T) {
	cfg := testConfig(1, 1)
	r, err := newRaft(cfg, PersistentState{Snapshot: &Snapshot{Conf: ConfState{Voters: []NodeID{1, 2, 3}}}})
	if err != nil {
		t.Fatal(err)
	}
	r.becomeCandidate()
	r.becomeLeader()
	r.msgs = nil
	if err := r.readIndex(7); err != nil {
		t.Fatal(err)
	}
	if len(r.msgs) != 0 || len(r.pendingReads) != 1 {
		t.Fatalf("read issued before the leader committed in its term: msgs=%v pending=%v", r.msgs, r.pendingReads)
	}
	r.prs[2].maybeUpdate(1)
	r.maybeCommit()
	if len(r.pendingReads) != 0 {
		t.Fatal("pending read not issued after commit")
	}
	heartbeats := 0
	for _, m := range r.msgs {
		if m.Type == MsgHeartbeat && m.Context == 7 {
			heartbeats++
		}
	}
	if heartbeats != 2 {
		t.Fatalf("sent %d heartbeats with the read context, want 2", heartbeats)
	}
}

func TestSnapshotCatchUp(t *testing.T) {
	nw := newNetwork(t, 3)
	lead := nw.waitLeader()
	var lagger NodeID
	for _, id := range nw.ids {
		if id != lead {
			lagger = id
			break
		}
	}
	nw.isolate(lagger)
	for i := range 30 {
		nw.propose(lead, fmt.Sprintf("c%d", i))
	}
	ln := nw.nodes[lead]
	applied := ln.rn.Status().Applied
	snap := []byte("state-machine-image")
	if err := ln.rn.Compact(applied, snap); err != nil {
		t.Fatal(err)
	}
	ln.store.compact(ln.rn.Snapshot())

	var sawSnap bool
	nw.filter = func(m Message) bool {
		if m.Type == MsgSnap {
			sawSnap = true
		}
		return true
	}
	nw.heal()
	nw.tick(5)
	if !sawSnap {
		t.Fatal("leader did not send a snapshot")
	}
	if got := nw.nodes[lagger].snapApplied; got != applied {
		t.Fatalf("lagger applied snapshot %d, want %d", got, applied)
	}
	nw.propose(lead, "after-snap")
	nw.tick(2)
	if got := nw.nodes[lagger].appliedData(); !slices.Equal(got, []string{"after-snap"}) {
		t.Fatalf("lagger applied %v after snapshot", got)
	}
	if a, b := nw.status(lead).Commit, nw.status(lagger).Commit; a != b {
		t.Fatalf("commit mismatch: leader %d lagger %d", a, b)
	}
}

func TestLostSnapshotIsResent(t *testing.T) {
	nw := newNetwork(t, 3)
	lead := nw.waitLeader()
	var lagger NodeID
	for _, id := range nw.ids {
		if id != lead {
			lagger = id
		}
	}
	nw.isolate(lagger)
	for i := range 5 {
		nw.propose(lead, fmt.Sprintf("c%d", i))
	}
	ln := nw.nodes[lead]
	if err := ln.rn.Compact(ln.rn.Status().Applied, []byte("img")); err != nil {
		t.Fatal(err)
	}
	ln.store.compact(ln.rn.Snapshot())
	nw.heal()
	dropped := 0
	nw.filter = func(m Message) bool {
		if m.Type == MsgSnap && dropped == 0 {
			dropped++
			return false
		}
		return true
	}
	nw.tick(40)
	if dropped != 1 {
		t.Fatal("test did not drop the first snapshot")
	}
	if nw.nodes[lagger].snapApplied == 0 {
		t.Fatal("snapshot was never resent")
	}
}

func TestRestartKeepsVote(t *testing.T) {
	nw := newNetwork(t, 3)
	// Node 1 campaigns and node 2 votes for it, but node 1 never learns the
	// result.
	nw.filter = func(m Message) bool { return m.Type != MsgVoteResp }
	if err := nw.nodes[1].rn.Campaign(); err != nil {
		t.Fatal(err)
	}
	nw.deliver()
	term := nw.status(1).Term
	if st := nw.status(2); st.Vote != 1 || st.Term != term {
		t.Fatalf("node 2 vote=%d term=%d, want vote=1 term=%d", st.Vote, st.Term, term)
	}
	nw.restart(2)
	if st := nw.status(2); st.Vote != 1 || st.Term != term {
		t.Fatalf("after restart node 2 vote=%d term=%d", st.Vote, st.Term)
	}
	// A competing candidate in the same term must be refused.
	nw.filter = nil
	r3 := nw.nodes[3].rn.r
	_ = r3.step(Message{Type: MsgVoteResp, From: 2, To: 3, Term: term, Reject: true}) // move node 3 to the term
	r3.becomeCandidate()                                                              // term+1 ...
	r3.term = term                                                                    // ... rewound so it competes in the same term
	r3.msgs = nil
	r3.send(Message{Type: MsgVote, To: 2, Term: term, Index: r3.log.lastIndex(), LogTerm: r3.log.lastTerm()})
	nw.deliver()
	if st := nw.status(2); st.Vote != 1 || st.Term != term {
		t.Fatalf("restarted node changed its vote within term %d: vote=%d term=%d", term, st.Vote, st.Term)
	}
}

func TestStaleAppendDoesNotTruncate(t *testing.T) {
	cfg := testConfig(2, 1)
	r, err := newRaft(cfg, PersistentState{Snapshot: &Snapshot{Conf: ConfState{Voters: []NodeID{1, 2, 3}}}})
	if err != nil {
		t.Fatal(err)
	}
	ents := entriesWithTerms(1, 1, 1, 1, 1)
	full := Message{Type: MsgApp, From: 1, To: 2, Term: 1, Index: 0, LogTerm: 0, Entries: ents}
	stale := Message{Type: MsgApp, From: 1, To: 2, Term: 1, Index: 0, LogTerm: 0, Entries: ents[:3]}
	_ = r.step(full)
	_ = r.step(stale) // delivered late, after the longer one
	if li := r.log.lastIndex(); li != 5 {
		t.Fatalf("stale append truncated the log to %d entries", li)
	}
	resp := r.msgs[len(r.msgs)-1]
	if resp.Type != MsgAppResp || resp.Reject || resp.Index != 3 {
		t.Fatalf("unexpected response %v", resp)
	}
}

func TestCommitIndexBoundedByLastNewEntry(t *testing.T) {
	cfg := testConfig(2, 1)
	// Follower holds index 3 from term 1 that the term-2 leader does not have.
	r, err := newRaft(cfg, PersistentState{
		HardState: HardState{Term: 2},
		Snapshot:  &Snapshot{Conf: ConfState{Voters: []NodeID{1, 2, 3}}},
		Entries:   entriesWithTerms(1, 1, 1),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Heartbeat-style append matching only index 2, with a leader commit of 5.
	_ = r.step(Message{Type: MsgApp, From: 1, To: 2, Term: 2, Index: 2, LogTerm: 1, Commit: 5})
	if r.log.committed != 2 {
		t.Fatalf("committed=%d; must not exceed the last entry known to match (2)", r.log.committed)
	}
}

func TestDeterministicReplay(t *testing.T) {
	run := func() []string {
		nw := newNetwork(t, 5, withPreVote, withCheckQuorum)
		lead := nw.waitLeader()
		for i := range 10 {
			nw.propose(lead, fmt.Sprint(i))
		}
		nw.isolate(lead)
		nw.tick(40)
		nw.heal()
		nw.tick(20)
		return nw.trace
	}
	a, b := run(), run()
	if !slices.Equal(a, b) {
		t.Fatal("identical seeds produced different message traces")
	}
}

func TestSingleNodeCommitsImmediately(t *testing.T) {
	nw := newNetwork(t, 1)
	lead := nw.waitLeader()
	nw.propose(lead, "solo")
	if got := nw.nodes[lead].appliedData(); !slices.Equal(got, []string{"solo"}) {
		t.Fatalf("applied %v", got)
	}
	if err := nw.nodes[lead].rn.ReadIndex(9); err != nil {
		t.Fatal(err)
	}
	nw.deliver()
	if r := nw.nodes[lead].reads; len(r) != 1 || r[0].Ctx != 9 {
		t.Fatalf("reads=%+v", r)
	}
}
