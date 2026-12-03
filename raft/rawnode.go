package raft

import (
	"errors"
	"fmt"
)

// PersistentState is what a node recovers from stable storage on start.
//
// A brand-new member of an existing group starts with a Snapshot whose Conf
// is empty: it is not a voter until a membership change adds it. The founding
// members of a group start with a Snapshot at index 0 whose Conf lists the
// initial voters.
type PersistentState struct {
	HardState HardState
	Snapshot  *Snapshot
	Entries   []Entry
}

// RawNode is the driver-facing handle to a Raft state machine. It is not safe
// for concurrent use.
type RawNode struct {
	r        *raft
	prevSoft SoftState
	prevHard HardState
}

// NewRawNode restores a node from persisted state.
func NewRawNode(cfg Config, st PersistentState) (*RawNode, error) {
	r, err := newRaft(cfg, st)
	if err != nil {
		return nil, err
	}
	return &RawNode{r: r, prevSoft: r.softState(), prevHard: st.HardState}, nil
}

// Tick advances the logical clock by one tick.
func (rn *RawNode) Tick() { rn.r.tick() }

// Campaign starts an election immediately (subject to pre-vote if enabled).
func (rn *RawNode) Campaign() error {
	if !rn.r.promotable() {
		return errors.New("raft: node is not a voter")
	}
	if rn.r.state == StateLeader {
		return nil
	}
	rn.r.campaign(rn.r.preVote)
	return nil
}

// Step feeds a message received from a peer.
func (rn *RawNode) Step(m Message) error {
	if m.Type < MsgApp || m.Type > MsgSnap {
		return fmt.Errorf("raft: unknown message type %d", m.Type)
	}
	if m.From == None {
		return errors.New("raft: message has no sender")
	}
	return rn.r.step(m)
}

// Propose appends a command to the leader's log and returns its index and
// term. The command is committed if and when an entry with that index and
// term is applied; if a different entry is applied at that index, the
// proposal was lost.
func (rn *RawNode) Propose(data []byte) (index, term uint64, err error) {
	return rn.r.propose([][]byte{data})
}

// ProposeBatch appends several commands with one round of replication. They
// receive consecutive indexes starting at first.
func (rn *RawNode) ProposeBatch(datas [][]byte) (first, term uint64, err error) {
	return rn.r.propose(datas)
}

// ProposeConfChange proposes a single-server membership change.
func (rn *RawNode) ProposeConfChange(cc ConfChange) (index, term uint64, err error) {
	return rn.r.proposeConfChange(cc)
}

// ReadIndex requests a linearizable read. When the leader has confirmed that
// it was still the leader after the request arrived, a ReadState with the same
// non-zero ctx appears in a later Ready. ctx values must be unique while
// pending. If leadership is lost first, no ReadState is produced; drivers
// should abandon pending reads when SoftState reports a change.
func (rn *RawNode) ReadIndex(ctx uint64) error { return rn.r.readIndex(ctx) }

// HasReady reports whether Ready would return anything to act on.
func (rn *RawNode) HasReady() bool {
	r := rn.r
	if r.softState() != rn.prevSoft {
		return true
	}
	if hs := r.hardState(); !hs.IsEmpty() && hs != rn.prevHard {
		return true
	}
	if r.pendingSnapshot != nil {
		return true
	}
	if len(r.log.unstable()) > 0 || len(r.msgs) > 0 || len(r.readStates) > 0 {
		return true
	}
	return r.log.nextCommitted() != nil
}

// Ready returns the work the driver must do. See the Ready type for the
// required processing order. Advance must be called before any further input
// is given to the node.
func (rn *RawNode) Ready() Ready {
	r := rn.r
	rd := Ready{
		Entries:    r.log.unstable(),
		Messages:   r.msgs,
		ReadStates: r.readStates,
	}
	if r.pendingSnapshot != nil {
		rd.Snapshot = r.pendingSnapshot
	} else {
		rd.CommittedEntries = r.log.nextCommitted()
		if n := r.maxCommitted; n > 0 && len(rd.CommittedEntries) > n {
			rd.CommittedEntries = rd.CommittedEntries[:n:n]
		}
	}
	if ss := r.softState(); ss != rn.prevSoft {
		rd.SoftState = &ss
	}
	if hs := r.hardState(); hs != rn.prevHard {
		rd.HardState = hs
	}
	rd.MustSync = len(rd.Entries) > 0 || rd.Snapshot != nil ||
		(!rd.HardState.IsEmpty() && (rd.HardState.Term != rn.prevHard.Term || rd.HardState.Vote != rn.prevHard.Vote))
	return rd
}

// Advance acknowledges that rd has been fully processed.
func (rn *RawNode) Advance(rd Ready) {
	r := rn.r
	if rd.SoftState != nil {
		rn.prevSoft = *rd.SoftState
	}
	if !rd.HardState.IsEmpty() {
		rn.prevHard = rd.HardState
	}
	if rd.Snapshot != nil {
		r.log.applied = rd.Snapshot.Index
		r.pendingSnapshot = nil
	}
	if n := len(rd.Entries); n > 0 {
		r.log.stabled = rd.Entries[n-1].Index
	}
	if n := len(rd.CommittedEntries); n > 0 {
		r.log.applied = rd.CommittedEntries[n-1].Index
	}
	r.msgs = nil
	r.readStates = nil
}

// Compact discards log entries up to and including index, replacing them with
// a snapshot whose state machine image is data. index must already be applied
// and the driver must have persisted the snapshot.
func (rn *RawNode) Compact(index uint64, data []byte) error { return rn.r.compact(index, data) }

// Snapshot returns the node's latest snapshot.
func (rn *RawNode) Snapshot() *Snapshot { return rn.r.snapshot }

// Term returns the term of the entry at index i.
func (rn *RawNode) Term(i uint64) (uint64, error) { return rn.r.log.term(i) }

// Entries returns a copy of the entries in [lo, hi].
func (rn *RawNode) Entries(lo, hi uint64) ([]Entry, error) {
	l := rn.r.log
	if lo <= l.offset {
		return nil, ErrCompacted
	}
	if hi > l.lastIndex() || lo > hi+1 {
		return nil, ErrUnavailable
	}
	return append([]Entry(nil), l.entries[lo-l.offset-1:hi-l.offset]...), nil
}

// Status describes a node for monitoring and testing.
type Status struct {
	ID        NodeID
	Term      uint64
	Vote      NodeID
	Lead      NodeID
	State     StateType
	Commit    uint64
	Applied   uint64
	FirstIdx  uint64
	LastIndex uint64
	LastTerm  uint64
	Conf      ConfState
	// Progress is populated on the leader only.
	Progress map[NodeID]ProgressStatus
}

// ProgressStatus is the leader's view of one follower.
type ProgressStatus struct {
	Match, Next uint64
	State       string
}

// Status returns a snapshot of the node's state.
func (rn *RawNode) Status() Status {
	r := rn.r
	st := Status{
		ID:        r.id,
		Term:      r.term,
		Vote:      r.vote,
		Lead:      r.lead,
		State:     r.state,
		Commit:    r.log.committed,
		Applied:   r.log.applied,
		FirstIdx:  r.log.firstIndex(),
		LastIndex: r.log.lastIndex(),
		LastTerm:  r.log.lastTerm(),
		Conf:      r.conf().Clone(),
	}
	if r.state == StateLeader {
		st.Progress = make(map[NodeID]ProgressStatus, len(r.prs))
		for id, pr := range r.prs {
			st.Progress[id] = ProgressStatus{Match: pr.match, Next: pr.next, State: pr.state.String()}
		}
	}
	return st
}

// Bootstrap returns the initial persistent state for a founding member of a
// new group. The founding membership is written as committed term-1
// membership entries, so a server that joins later can reconstruct it by
// replaying the log.
func Bootstrap(voters []NodeID) PersistentState {
	ents := make([]Entry, len(voters))
	for i, id := range voters {
		ents[i] = Entry{
			Term:  1,
			Index: uint64(i + 1),
			Type:  EntryConfChange,
			Data:  ConfChange{Type: ConfChangeAddNode, Node: id}.Encode(),
		}
	}
	return PersistentState{
		HardState: HardState{Term: 1, Commit: uint64(len(voters))},
		Snapshot:  &Snapshot{},
		Entries:   ents,
	}
}
