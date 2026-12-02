// Package raft implements the Raft consensus protocol as a deterministic state
// machine.
//
// The package performs no I/O, starts no goroutines and never reads the clock.
// Time advances only through Tick, and every source of randomness comes from
// Config.Rand. A driver feeds inputs (ticks, proposals, peer messages) into a
// RawNode and acts on the Ready values it produces: it persists state, sends
// messages and applies committed entries. Because the core is a pure function of
// its inputs, the same code runs unmodified under the production runtime and
// under the deterministic simulator in package sim.
//
// Supported protocol features: leader election with randomized timeouts,
// pre-vote, check-quorum, pipelined log replication with flow control and
// fast log backtracking, linearizable reads through ReadIndex, log compaction
// with snapshot transfer, and single-server membership changes.
package raft

import "fmt"

// NodeID identifies a member of a Raft group. Zero is reserved to mean "no
// node".
type NodeID uint64

// None is the zero NodeID, used for "no leader" and "no vote".
const None NodeID = 0

// EntryType distinguishes ordinary commands from configuration changes.
type EntryType uint8

const (
	// EntryNormal carries an opaque application command. A leader appends an
	// EntryNormal with nil Data at the start of its term.
	EntryNormal EntryType = iota
	// EntryConfChange carries an encoded ConfChange.
	EntryConfChange
)

// Entry is a single log entry.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// MessageType enumerates the messages exchanged between peers.
type MessageType uint8

const (
	MsgApp MessageType = iota + 1
	MsgAppResp
	MsgVote
	MsgVoteResp
	MsgPreVote
	MsgPreVoteResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnap
)

var msgTypeNames = map[MessageType]string{
	MsgApp:           "MsgApp",
	MsgAppResp:       "MsgAppResp",
	MsgVote:          "MsgVote",
	MsgVoteResp:      "MsgVoteResp",
	MsgPreVote:       "MsgPreVote",
	MsgPreVoteResp:   "MsgPreVoteResp",
	MsgHeartbeat:     "MsgHeartbeat",
	MsgHeartbeatResp: "MsgHeartbeatResp",
	MsgSnap:          "MsgSnap",
}

func (t MessageType) String() string {
	if s, ok := msgTypeNames[t]; ok {
		return s
	}
	return fmt.Sprintf("MessageType(%d)", uint8(t))
}

// Message is a peer-to-peer protocol message. Field meanings depend on Type:
//
//   - MsgApp: Index/LogTerm identify the entry preceding Entries; Commit is the
//     leader's commit index.
//   - MsgAppResp: on success Index is the highest index known to match the
//     leader. On rejection Index echoes the rejected MsgApp's Index and
//     RejectHint/LogTerm carry a guess of where the logs diverge.
//   - MsgVote, MsgPreVote: Index/LogTerm describe the candidate's last entry.
//   - MsgHeartbeat: Commit is min(follower match, leader commit). Context is a
//     non-zero read context when the heartbeat confirms a ReadIndex request.
//   - MsgHeartbeatResp: Context echoes the heartbeat's Context.
//   - MsgSnap: Snapshot holds the leader's latest snapshot.
type Message struct {
	Type       MessageType
	From       NodeID
	To         NodeID
	Term       uint64
	LogTerm    uint64
	Index      uint64
	Entries    []Entry
	Commit     uint64
	Reject     bool
	RejectHint uint64
	Snapshot   *Snapshot
	Context    uint64
}

func (m Message) String() string {
	s := fmt.Sprintf("%s %d->%d t=%d i=%d lt=%d c=%d", m.Type, m.From, m.To, m.Term, m.Index, m.LogTerm, m.Commit)
	if len(m.Entries) > 0 {
		s += fmt.Sprintf(" ents=[%d..%d]", m.Entries[0].Index, m.Entries[len(m.Entries)-1].Index)
	}
	if m.Reject {
		s += fmt.Sprintf(" reject hint=%d", m.RejectHint)
	}
	if m.Snapshot != nil {
		s += fmt.Sprintf(" snap=%d/%d", m.Snapshot.Index, m.Snapshot.Term)
	}
	if m.Context != 0 {
		s += fmt.Sprintf(" ctx=%d", m.Context)
	}
	return s
}

// HardState is the part of a node's state that must be persisted before any
// message that depends on it is sent.
type HardState struct {
	Term   uint64
	Vote   NodeID
	Commit uint64
}

// IsEmpty reports whether h is the zero HardState.
func (h HardState) IsEmpty() bool { return h == HardState{} }

// ConfState is a group membership: the set of voting members, sorted
// ascending.
type ConfState struct {
	Voters []NodeID
}

// Contains reports whether id is a voter.
func (c ConfState) Contains(id NodeID) bool {
	for _, v := range c.Voters {
		if v == id {
			return true
		}
	}
	return false
}

// Quorum returns the number of votes needed for a majority.
func (c ConfState) Quorum() int { return len(c.Voters)/2 + 1 }

// Clone returns a deep copy of c.
func (c ConfState) Clone() ConfState {
	return ConfState{Voters: append([]NodeID(nil), c.Voters...)}
}

func (c ConfState) String() string { return fmt.Sprint(c.Voters) }

// Snapshot is a compacted prefix of the log together with the state machine
// image that results from applying it.
type Snapshot struct {
	Index uint64
	Term  uint64
	Conf  ConfState
	Data  []byte
}

// StateType is the role a node currently plays.
type StateType uint8

const (
	StateFollower StateType = iota
	StatePreCandidate
	StateCandidate
	StateLeader
)

func (s StateType) String() string {
	switch s {
	case StateFollower:
		return "follower"
	case StatePreCandidate:
		return "pre-candidate"
	case StateCandidate:
		return "candidate"
	case StateLeader:
		return "leader"
	}
	return fmt.Sprintf("StateType(%d)", uint8(s))
}

// SoftState is volatile state that drivers usually want to observe: who the
// leader is and which role this node plays.
type SoftState struct {
	Lead  NodeID
	State StateType
}

// ReadState reports that a ReadIndex request identified by Ctx may be served
// once the local state machine has applied at least Index.
type ReadState struct {
	Index uint64
	Ctx   uint64
}

// Ready bundles everything a driver must act on. The driver must process a
// Ready in this order before calling Advance:
//
//  1. Persist Snapshot (if non-nil), then Entries and HardState. Entries replace
//     any previously persisted entries with an index >= Entries[0].Index. If
//     MustSync is set the write must be durable before continuing.
//  2. Send Messages.
//  3. Restore the state machine from Snapshot (if non-nil), then apply
//     CommittedEntries in order.
//
// No input may be stepped into the RawNode between Ready and Advance.
type Ready struct {
	SoftState        *SoftState
	HardState        HardState
	Snapshot         *Snapshot
	Entries          []Entry
	CommittedEntries []Entry
	Messages         []Message
	ReadStates       []ReadState
	MustSync         bool
}
