package raft

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

func (nw *network) confChange(id NodeID, cc ConfChange) error {
	_, _, err := nw.nodes[id].rn.ProposeConfChange(cc)
	nw.deliver()
	return err
}

func TestAddVoter(t *testing.T) {
	nw := newNetwork(t, 3, withPreVote, withCheckQuorum)
	lead := nw.waitLeader()
	for i := range 5 {
		nw.propose(lead, fmt.Sprintf("pre-%d", i))
	}
	// Node 4 joins empty: it is not a voter until the change reaches it.
	nw.addNode(4, &memStorage{snap: &Snapshot{}}, withPreVote, withCheckQuorum)
	if err := nw.confChange(lead, ConfChange{Type: ConfChangeAddNode, Node: 4}); err != nil {
		t.Fatal(err)
	}
	nw.tick(5)
	for _, id := range nw.ids {
		if got := nw.status(id).Conf.Voters; !slices.Equal(got, []NodeID{1, 2, 3, 4}) {
			t.Fatalf("node %d conf %v", id, got)
		}
	}
	if got := nw.nodes[4].appliedData(); len(got) != 5 {
		t.Fatalf("new node applied %v", got)
	}
	// With four voters, a quorum is three: losing two nodes stalls commits.
	others := []NodeID{}
	for _, id := range nw.ids {
		if id != lead {
			others = append(others, id)
		}
	}
	nw.isolate(others[0])
	nw.isolate(others[1])
	before := nw.status(lead).Commit
	if _, _, err := nw.nodes[lead].rn.Propose([]byte("needs-three")); err != nil {
		t.Fatal(err)
	}
	nw.deliver()
	if nw.status(lead).Commit != before {
		t.Fatal("committed with two of four voters")
	}
}

func TestRemoveFollower(t *testing.T) {
	nw := newNetwork(t, 3)
	lead := nw.waitLeader()
	var victim NodeID
	for _, id := range nw.ids {
		if id != lead {
			victim = id
			break
		}
	}
	if err := nw.confChange(lead, ConfChange{Type: ConfChangeRemoveNode, Node: victim}); err != nil {
		t.Fatal(err)
	}
	nw.tick(3)
	// The two remaining voters form a quorum on their own.
	nw.isolate(victim)
	nw.propose(lead, "two-of-two")
	nw.tick(2)
	if got := nw.nodes[lead].appliedData(); !slices.Equal(got, []string{"two-of-two"}) {
		t.Fatalf("leader applied %v", got)
	}
}

func TestRemoveLeaderStepsDown(t *testing.T) {
	nw := newNetwork(t, 3, withPreVote, withCheckQuorum)
	lead := nw.waitLeader()
	if err := nw.confChange(lead, ConfChange{Type: ConfChangeRemoveNode, Node: lead}); err != nil {
		t.Fatal(err)
	}
	nw.tick(1)
	if st := nw.status(lead); st.State == StateLeader {
		t.Fatal("removed leader is still leading after the change committed")
	}
	nw.tick(50)
	next := nw.leader()
	if next == None || next == lead {
		t.Fatalf("expected a new leader among the remaining voters, got %d", next)
	}
	nw.propose(next, "after-removal")
	nw.tick(2)
	for _, id := range nw.ids {
		if id == lead {
			continue
		}
		if got := nw.nodes[id].appliedData(); !slices.Equal(got, []string{"after-removal"}) {
			t.Fatalf("node %d applied %v", id, got)
		}
	}
	if nw.status(lead).State != StateFollower {
		t.Fatal("removed node campaigned")
	}
}

func TestConfChangeRules(t *testing.T) {
	cfg := testConfig(1, 1)
	r, err := newRaft(cfg, PersistentState{Snapshot: &Snapshot{Conf: ConfState{Voters: []NodeID{1, 2, 3}}}})
	if err != nil {
		t.Fatal(err)
	}
	r.becomeCandidate()
	r.becomeLeader()
	// The no-op from this term is not committed yet.
	if _, _, err := r.proposeConfChange(ConfChange{Type: ConfChangeAddNode, Node: 4}); !errors.Is(err, ErrConfChangePending) {
		t.Fatalf("conf change before committing in term: err=%v", err)
	}
	r.prs[2].maybeUpdate(r.log.lastIndex())
	r.maybeCommit()
	if _, _, err := r.proposeConfChange(ConfChange{Type: ConfChangeAddNode, Node: 4}); err != nil {
		t.Fatal(err)
	}
	// The new membership takes effect as soon as it is in the log.
	if got := r.conf().Voters; !slices.Equal(got, []NodeID{1, 2, 3, 4}) {
		t.Fatalf("conf=%v", got)
	}
	if _, _, err := r.proposeConfChange(ConfChange{Type: ConfChangeRemoveNode, Node: 3}); !errors.Is(err, ErrConfChangePending) {
		t.Fatalf("second change while first pending: err=%v", err)
	}
	// Commit the first change (needs 3 of 4).
	idx := r.log.lastIndex()
	r.prs[2].maybeUpdate(idx)
	r.prs[3].maybeUpdate(idx)
	r.maybeCommit()
	if r.log.committed != idx {
		t.Fatalf("committed=%d want %d", r.log.committed, idx)
	}
	if _, _, err := r.proposeConfChange(ConfChange{Type: ConfChangeAddNode, Node: 2}); err == nil {
		t.Fatal("adding an existing voter succeeded")
	}
	if _, _, err := r.proposeConfChange(ConfChange{Type: ConfChangeRemoveNode, Node: 9}); err == nil {
		t.Fatal("removing a non-member succeeded")
	}
}

func TestTruncatedConfChangeIsReverted(t *testing.T) {
	cfg := testConfig(2, 1)
	r, err := newRaft(cfg, PersistentState{Snapshot: &Snapshot{Conf: ConfState{Voters: []NodeID{1, 2, 3}}}})
	if err != nil {
		t.Fatal(err)
	}
	cc := Entry{Index: 1, Term: 1, Type: EntryConfChange, Data: ConfChange{Type: ConfChangeAddNode, Node: 4}.Encode()}
	_ = r.step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: []Entry{cc}})
	if !r.conf().Contains(4) {
		t.Fatal("appended conf change not in effect")
	}
	// A leader of term 2 overwrites index 1.
	_ = r.step(Message{Type: MsgApp, From: 3, To: 2, Term: 2, Entries: []Entry{{Index: 1, Term: 2}}})
	if r.conf().Contains(4) {
		t.Fatalf("conf change survived truncation: %v", r.conf())
	}
}

func TestConfChangeRoundTrip(t *testing.T) {
	cc := ConfChange{Type: ConfChangeRemoveNode, Node: 12345}
	got, err := DecodeConfChange(cc.Encode())
	if err != nil || got != cc {
		t.Fatalf("got %v, %v", got, err)
	}
	for _, bad := range [][]byte{nil, {1}, append([]byte{9}, make([]byte, 8)...), make([]byte, 9)} {
		if _, err := DecodeConfChange(bad); err == nil {
			t.Fatalf("decoded invalid payload %v", bad)
		}
	}
}

func TestSnapshotCarriesMembership(t *testing.T) {
	nw := newNetwork(t, 3)
	lead := nw.waitLeader()
	nw.addNode(4, &memStorage{snap: &Snapshot{}})
	nw.isolate(4)
	if err := nw.confChange(lead, ConfChange{Type: ConfChangeAddNode, Node: 4}); err != nil {
		t.Fatal(err)
	}
	// Commit without node 4 (3 of 4), then compact past the change.
	nw.tick(2)
	nw.propose(lead, "x")
	ln := nw.nodes[lead]
	if err := ln.rn.Compact(ln.rn.Status().Applied, nil); err != nil {
		t.Fatal(err)
	}
	ln.store.compact(ln.rn.Snapshot())
	if got := ln.rn.Snapshot().Conf.Voters; !slices.Equal(got, []NodeID{1, 2, 3, 4}) {
		t.Fatalf("snapshot conf %v", got)
	}
	nw.heal()
	nw.tick(10)
	if got := nw.status(4).Conf.Voters; !slices.Equal(got, []NodeID{1, 2, 3, 4}) {
		t.Fatalf("node 4 conf after snapshot %v", got)
	}
}
