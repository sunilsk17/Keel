// Package bugs holds switches for deliberately broken behavior. They exist
// to show that the simulator's oracles catch real bugs: each switch
// reintroduces a mistake that is easy to make when implementing Raft or a
// replicated state machine.
//
// Every switch is off. They can only be turned on in builds with the
// simbugs tag, so production binaries cannot enable them.
package bugs

// Bug identifies a deliberate bug.
type Bug int

const (
	// CommitPrevTerm lets a leader commit an entry from an earlier term by
	// counting replicas (the error shown in Figure 8 of the Raft paper).
	CommitPrevTerm Bug = iota
	// VoteAnyLog grants votes without checking that the candidate's log is
	// at least as up to date as the voter's.
	VoteAnyLog
	// ForgetVote does not persist the vote, so a restarted node may vote
	// twice in one term.
	ForgetVote
	// ReadNoQuorum answers ReadIndex without confirming leadership with a
	// quorum, so a deposed leader serves stale reads.
	ReadNoQuorum
	// NoDedup re-executes retried commands instead of answering them from
	// the session table.
	NoDedup
	// AnswerLostEntry tracks proposals by log index alone: a leader that
	// steps down keeps its pending proposals, and answers each one with the
	// result of whatever entry is eventually applied at its index, even if
	// another leader replaced it.
	AnswerLostEntry
	// ReadBeforeApply serves a read before the state machine has applied
	// the read index.
	ReadBeforeApply

	count
)

var names = [...]string{
	CommitPrevTerm:  "commit-prev-term",
	VoteAnyLog:      "vote-any-log",
	ForgetVote:      "forget-vote",
	ReadNoQuorum:    "read-no-quorum",
	NoDedup:         "no-dedup",
	AnswerLostEntry: "answer-lost-entry",
	ReadBeforeApply: "read-before-apply",
}

func (b Bug) String() string { return names[b] }

// All returns every bug.
func All() []Bug {
	out := make([]Bug, count)
	for i := range out {
		out[i] = Bug(i)
	}
	return out
}

var on [count]bool

// On reports whether bug b is enabled.
func On(b Bug) bool { return on[b] }
