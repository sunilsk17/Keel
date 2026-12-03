package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/sunilsk17/Keel/internal/bugs"
)

var (
	// ErrNotLeader is returned for operations that only a leader may perform.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrConfChangePending is returned when a membership change cannot be
	// proposed yet, either because an earlier change is not committed or
	// because the leader has not committed an entry in its own term.
	ErrConfChangePending = errors.New("raft: membership change already in progress")
)

// Config parameterizes a RawNode.
type Config struct {
	// ID is this node's identity. It must be non-zero.
	ID NodeID
	// ElectionTick is the number of ticks a follower waits without hearing
	// from a leader before it campaigns. The actual timeout is randomized in
	// [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is the number of ticks between leader heartbeats.
	HeartbeatTick int
	// PreVote enables the pre-vote phase (dissertation §9.6): a node first
	// checks that it could win an election before disturbing the cluster with
	// a higher term.
	PreVote bool
	// CheckQuorum makes a leader step down when it has not heard from a quorum
	// within an election timeout, and makes followers that recently heard from
	// a leader ignore vote requests.
	CheckQuorum bool
	// MaxEntriesPerMsg and MaxBytesPerMsg bound the size of a single MsgApp.
	// Zero means no limit.
	MaxEntriesPerMsg int
	MaxBytesPerMsg   uint64
	// MaxInflightMsgs bounds the number of unacknowledged MsgApps per follower
	// in the replicate state.
	MaxInflightMsgs int
	// MaxCommittedPerReady bounds the number of committed entries handed out
	// in one Ready, so that a large commit does not stall the driver's event
	// loop. Zero means no limit.
	MaxCommittedPerReady int
	// Rand supplies randomness for election timeouts. Deterministic tests and
	// the simulator pass a seeded source.
	Rand *rand.Rand
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("raft: config ID must be non-zero")
	}
	if c.HeartbeatTick <= 0 {
		return errors.New("raft: HeartbeatTick must be positive")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("raft: ElectionTick must exceed HeartbeatTick")
	}
	if c.MaxInflightMsgs <= 0 {
		c.MaxInflightMsgs = 256
	}
	if c.Rand == nil {
		return errors.New("raft: Config.Rand must be set")
	}
	return nil
}

// confAt records the membership in effect from a log index onwards.
type confAt struct {
	index uint64
	conf  ConfState
}

type voteResult uint8

const (
	votePending voteResult = iota
	voteWon
	voteLost
)

type raft struct {
	id    NodeID
	term  uint64
	vote  NodeID
	lead  NodeID
	state StateType

	log *raftLog
	// snapshot is the latest snapshot, sent to followers whose next entry has
	// been compacted away.
	snapshot *Snapshot
	// pendingSnapshot is a snapshot received from the leader that the driver
	// has not yet persisted and applied.
	pendingSnapshot *Snapshot

	// confs is the membership history of the log. confs[0] describes the
	// membership at log.offset; each later element corresponds to an
	// EntryConfChange in the log. A server uses the latest membership in its
	// log, committed or not (dissertation §4.1).
	confs []confAt

	prs   map[NodeID]*progress
	votes map[NodeID]bool

	electionTimeout           int
	heartbeatTimeout          int
	randomizedElectionTimeout int
	electionElapsed           int
	heartbeatElapsed          int

	preVote      bool
	checkQuorum  bool
	maxEntries   int
	maxBytes     uint64
	maxInflight  int
	maxCommitted int

	// pendingConfIndex is the index of the latest membership change the
	// leader proposed; another may not be proposed until it commits.
	pendingConfIndex uint64
	reads            *readQueue
	// pendingReads holds ReadIndex contexts received before the leader has
	// committed an entry in its term. Until then its commit index may lag
	// behind entries committed by its predecessor (dissertation §6.4).
	pendingReads []uint64

	msgs       []Message
	readStates []ReadState

	rand *rand.Rand
}

func newRaft(cfg Config, st PersistentState) (*raft, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	snap := st.Snapshot
	if snap == nil {
		snap = &Snapshot{}
	}
	var ents []Entry
	for _, e := range st.Entries {
		if e.Index > snap.Index {
			ents = append(ents, e)
		}
	}
	if len(ents) > 0 && ents[0].Index != snap.Index+1 {
		return nil, fmt.Errorf("raft: persisted entries start at %d, snapshot ends at %d", ents[0].Index, snap.Index)
	}
	r := &raft{
		id:               cfg.ID,
		log:              newLog(snap.Index, snap.Term, ents),
		snapshot:         snap,
		electionTimeout:  cfg.ElectionTick,
		heartbeatTimeout: cfg.HeartbeatTick,
		preVote:          cfg.PreVote,
		checkQuorum:      cfg.CheckQuorum,
		maxEntries:       cfg.MaxEntriesPerMsg,
		maxBytes:         cfg.MaxBytesPerMsg,
		maxInflight:      cfg.MaxInflightMsgs,
		maxCommitted:     cfg.MaxCommittedPerReady,
		reads:            newReadQueue(),
		rand:             cfg.Rand,
	}
	r.confs = []confAt{{index: snap.Index, conf: snap.Conf.Clone()}}
	r.trackConfChanges(r.log.entries)

	hs := st.HardState
	commit := max(hs.Commit, snap.Index)
	if commit > r.log.lastIndex() {
		return nil, fmt.Errorf("raft: persisted commit index %d beyond last index %d", commit, r.log.lastIndex())
	}
	r.log.committed = commit
	r.term = hs.Term
	r.vote = hs.Vote
	r.becomeFollower(r.term, None)
	return r, nil
}

// conf returns the membership currently in effect.
func (r *raft) conf() ConfState { return r.confs[len(r.confs)-1].conf }

// confIndex returns the log index of the membership currently in effect.
func (r *raft) confIndex() uint64 { return r.confs[len(r.confs)-1].index }

// confAtIndex returns the membership in effect at log index i.
func (r *raft) confAtIndex(i uint64) ConfState {
	for k := len(r.confs) - 1; k >= 0; k-- {
		if r.confs[k].index <= i {
			return r.confs[k].conf
		}
	}
	return r.confs[0].conf
}

// trackConfChanges folds the membership changes in ents into the history.
// Invalid changes are skipped deterministically, so every replica applying the
// same log reaches the same membership.
func (r *raft) trackConfChanges(ents []Entry) {
	changed := false
	for _, e := range ents {
		if e.Type != EntryConfChange {
			continue
		}
		cc, err := DecodeConfChange(e.Data)
		if err != nil {
			continue
		}
		next, err := applyConfChange(r.conf(), cc)
		if err != nil {
			continue
		}
		r.confs = append(r.confs, confAt{index: e.Index, conf: next})
		changed = true
	}
	if changed && r.state == StateLeader {
		r.syncProgress()
	}
}

// truncateConfs forgets membership changes recorded at or after index i.
func (r *raft) truncateConfs(i uint64) {
	n := len(r.confs)
	for n > 1 && r.confs[n-1].index >= i {
		n--
	}
	if n != len(r.confs) {
		r.confs = r.confs[:n]
		if r.state == StateLeader {
			r.syncProgress()
		}
	}
}

// compactConfs collapses membership history at or below i into a single base
// element at i.
func (r *raft) compactConfs(i uint64) {
	base := r.confAtIndex(i)
	rest := []confAt{{index: i, conf: base}}
	for _, c := range r.confs {
		if c.index > i {
			rest = append(rest, c)
		}
	}
	r.confs = rest
}

// syncProgress makes the leader's progress table match the current voters.
func (r *raft) syncProgress() {
	conf := r.conf()
	for _, id := range conf.Voters {
		if id == r.id {
			continue
		}
		if _, ok := r.prs[id]; !ok {
			r.prs[id] = newProgress(r.log.lastIndex()+1, r.maxInflight)
		}
	}
	for id := range r.prs {
		if !conf.Contains(id) {
			delete(r.prs, id)
		}
	}
}

func (r *raft) promotable() bool { return r.conf().Contains(r.id) }

func (r *raft) hardState() HardState {
	if bugs.On(bugs.ForgetVote) {
		return HardState{Term: r.term, Commit: r.log.committed}
	}
	return HardState{Term: r.term, Vote: r.vote, Commit: r.log.committed}
}

func (r *raft) softState() SoftState { return SoftState{Lead: r.lead, State: r.state} }

func (r *raft) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

func (r *raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + r.rand.IntN(r.electionTimeout)
}

func (r *raft) reset(term uint64) {
	if r.term != term {
		r.term = term
		r.vote = None
	}
	r.lead = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.resetRandomizedElectionTimeout()
	r.votes = make(map[NodeID]bool)
	r.prs = nil
	r.pendingConfIndex = 0
	r.reads.reset()
	r.pendingReads = nil
}

func (r *raft) becomeFollower(term uint64, lead NodeID) {
	r.reset(term)
	r.lead = lead
	r.state = StateFollower
}

func (r *raft) becomePreCandidate() {
	if r.state == StateLeader {
		panic("raft: leader cannot become pre-candidate")
	}
	// The term and vote are left alone: a pre-vote round must not disturb
	// anything unless it succeeds.
	r.votes = make(map[NodeID]bool)
	r.lead = None
	r.state = StatePreCandidate
	r.resetRandomizedElectionTimeout()
}

func (r *raft) becomeCandidate() {
	if r.state == StateLeader {
		panic("raft: leader cannot become candidate")
	}
	r.reset(r.term + 1)
	r.vote = r.id
	r.state = StateCandidate
}

func (r *raft) becomeLeader() {
	if r.state == StateFollower {
		panic("raft: follower cannot become leader without an election")
	}
	r.reset(r.term)
	r.lead = r.id
	r.state = StateLeader
	r.prs = make(map[NodeID]*progress)
	r.syncProgress()
	// Any membership change still in the log must commit before another may
	// be proposed.
	r.pendingConfIndex = r.log.lastIndex()
	// Appending an empty entry lets the leader commit entries from earlier
	// terms (§5.4.2) and learn the cluster's true commit index, which
	// ReadIndex and membership changes depend on.
	r.appendEntries([]Entry{{Type: EntryNormal}})
}

// campaign starts a pre-vote round or an election.
func (r *raft) campaign(preVote bool) {
	if !r.promotable() || r.state == StateLeader {
		return
	}
	var term uint64
	var msgType MessageType
	if preVote {
		r.becomePreCandidate()
		msgType = MsgPreVote
		term = r.term + 1
	} else {
		r.becomeCandidate()
		msgType = MsgVote
		term = r.term
	}
	if r.poll(r.id, true) == voteWon {
		// Single-voter group.
		if preVote {
			r.campaign(false)
		} else {
			r.becomeLeader()
		}
		return
	}
	for _, id := range r.conf().Voters {
		if id == r.id {
			continue
		}
		r.send(Message{Type: msgType, To: id, Term: term, Index: r.log.lastIndex(), LogTerm: r.log.lastTerm()})
	}
}

// poll records a vote and reports whether the election is decided.
func (r *raft) poll(id NodeID, granted bool) voteResult {
	if _, ok := r.votes[id]; !ok {
		r.votes[id] = granted
	}
	conf := r.conf()
	yes, no := 0, 0
	for _, v := range conf.Voters {
		g, ok := r.votes[v]
		switch {
		case !ok:
		case g:
			yes++
		default:
			no++
		}
	}
	q := conf.Quorum()
	switch {
	case yes >= q:
		return voteWon
	case no > len(conf.Voters)-q:
		return voteLost
	}
	return votePending
}

func (r *raft) tick() {
	if r.state == StateLeader {
		r.tickLeader()
	} else {
		r.tickElection()
	}
}

func (r *raft) tickElection() {
	r.electionElapsed++
	if r.promotable() && r.electionElapsed >= r.randomizedElectionTimeout {
		r.electionElapsed = 0
		r.campaign(r.preVote)
	}
}

func (r *raft) tickLeader() {
	r.heartbeatElapsed++
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if r.checkQuorum && !r.quorumActive() {
			r.becomeFollower(r.term, None)
			return
		}
	}
	for _, id := range r.conf().Voters {
		pr := r.prs[id]
		if pr == nil || pr.state != stateSnapshot {
			continue
		}
		pr.snapshotTicks++
		if pr.snapshotTicks >= r.electionTimeout {
			// The snapshot or its acknowledgement was probably lost. Fall
			// back to probing; the follower's reply leads to a resend.
			pr.resetState(stateProbe)
			pr.next = pr.match + 1
		}
	}
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		r.bcastHeartbeat(r.reads.lastCtx())
	}
}

// quorumActive reports whether a quorum responded since the last check and
// starts a new check-quorum round.
func (r *raft) quorumActive() bool {
	conf := r.conf()
	active := 0
	for _, id := range conf.Voters {
		if id == r.id {
			active++
			continue
		}
		if pr := r.prs[id]; pr != nil && pr.recentActive {
			active++
		}
	}
	for _, pr := range r.prs {
		pr.recentActive = false
	}
	return active >= conf.Quorum()
}

func (r *raft) step(m Message) error {
	switch {
	case m.Term > r.term:
		if m.Type == MsgVote || m.Type == MsgPreVote {
			// A node that heard from a leader within the election timeout
			// ignores vote requests. Without this, a partitioned node that
			// rejoins with a higher term would depose a healthy leader.
			guarded := r.checkQuorum || (m.Type == MsgPreVote && r.preVote)
			if guarded && r.lead != None && r.electionElapsed < r.electionTimeout {
				return nil
			}
		}
		switch {
		case m.Type == MsgPreVote:
			// A pre-vote request never changes our term.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// A granted pre-vote carries the term we would campaign in.
		default:
			if m.Type == MsgApp || m.Type == MsgHeartbeat || m.Type == MsgSnap {
				r.becomeFollower(m.Term, m.From)
			} else {
				r.becomeFollower(m.Term, None)
			}
		}
	case m.Term < r.term:
		if (r.checkQuorum || r.preVote) && (m.Type == MsgHeartbeat || m.Type == MsgApp) {
			// Tell a stale leader about the newer term. With check-quorum or
			// pre-vote a node isolated with a higher term could otherwise
			// never rejoin: it ignores the leader and nobody grants its
			// votes.
			r.send(Message{Type: MsgAppResp, To: m.From})
		} else if m.Type == MsgPreVote {
			r.send(Message{Type: MsgPreVoteResp, To: m.From, Term: r.term, Reject: true})
		}
		return nil
	}

	switch m.Type {
	case MsgVote, MsgPreVote:
		r.handleVote(m)
		return nil
	}

	switch r.state {
	case StateLeader:
		r.stepLeader(m)
	case StateCandidate, StatePreCandidate:
		r.stepCandidate(m)
	default:
		r.stepFollower(m)
	}
	return nil
}

func (r *raft) handleVote(m Message) {
	respType := MsgVoteResp
	if m.Type == MsgPreVote {
		respType = MsgPreVoteResp
	}
	canVote := r.vote == m.From ||
		(r.vote == None && r.lead == None) ||
		(m.Type == MsgPreVote && m.Term > r.term)
	if canVote && (r.log.isUpToDate(m.Index, m.LogTerm) || bugs.On(bugs.VoteAnyLog)) {
		// The response carries the requested term so a pre-candidate can tell
		// which round it belongs to. For a real vote it equals r.term.
		r.send(Message{Type: respType, To: m.From, Term: m.Term})
		if m.Type == MsgVote {
			r.electionElapsed = 0
			r.vote = m.From
		}
		return
	}
	r.send(Message{Type: respType, To: m.From, Term: r.term, Reject: true})
}

func (r *raft) stepFollower(m Message) {
	switch m.Type {
	case MsgApp:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleAppend(m)
	case MsgHeartbeat:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleHeartbeat(m)
	case MsgSnap:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleSnapshot(m)
	}
}

func (r *raft) stepCandidate(m Message) {
	respType := MsgVoteResp
	if r.state == StatePreCandidate {
		respType = MsgPreVoteResp
	}
	switch m.Type {
	case MsgApp:
		r.becomeFollower(m.Term, m.From)
		r.handleAppend(m)
	case MsgHeartbeat:
		r.becomeFollower(m.Term, m.From)
		r.handleHeartbeat(m)
	case MsgSnap:
		r.becomeFollower(m.Term, m.From)
		r.handleSnapshot(m)
	case respType:
		switch r.poll(m.From, !m.Reject) {
		case voteWon:
			if r.state == StatePreCandidate {
				r.campaign(false)
			} else {
				r.becomeLeader()
				r.bcastAppend()
			}
		case voteLost:
			r.becomeFollower(r.term, None)
		}
	}
}

func (r *raft) stepLeader(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	switch m.Type {
	case MsgAppResp:
		pr.recentActive = true
		if m.Reject {
			hint := m.RejectHint
			if m.LogTerm > 0 {
				// Skip past every entry of ours whose term exceeds the
				// follower's term at the hint; none of them can match.
				hint, _ = r.log.findConflictByTerm(m.RejectHint, m.LogTerm)
			}
			if pr.maybeDecrTo(m.Index, hint) {
				if pr.state == stateReplicate {
					pr.becomeProbe()
				}
				r.maybeSendAppend(m.From, true)
			}
			return
		}
		wasPaused := pr.isPaused()
		if pr.maybeUpdate(m.Index) || (pr.match == m.Index && pr.state == stateProbe) {
			switch {
			case pr.state == stateProbe:
				pr.becomeReplicate()
			case pr.state == stateSnapshot && pr.match+1 >= r.log.firstIndex():
				pr.becomeProbe()
				pr.becomeReplicate()
			case pr.state == stateReplicate:
				pr.inflights.freeLE(m.Index)
			}
			if r.maybeCommit() {
				if r.state != StateLeader {
					return
				}
				r.bcastAppend()
			} else if wasPaused {
				r.maybeSendAppend(m.From, true)
			}
			for r.maybeSendAppend(m.From, false) {
			}
		}
	case MsgHeartbeatResp:
		pr.recentActive = true
		pr.probeSent = false
		if pr.state == stateReplicate && pr.inflights.full() {
			pr.inflights.freeFirst()
		}
		if pr.match < r.log.lastIndex() {
			r.maybeSendAppend(m.From, true)
		}
		if m.Context != 0 {
			conf := r.conf()
			if r.reads.ack(m.From, m.Context, conf) >= conf.Quorum() {
				for _, rr := range r.reads.release(m.Context) {
					r.readStates = append(r.readStates, ReadState{Index: rr.index, Ctx: rr.ctx})
				}
			}
		}
	}
}

func (r *raft) handleAppend(m Message) {
	if m.Index < r.log.committed {
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.committed})
		return
	}
	lastNew, written, ok := r.log.maybeAppend(m.Index, m.LogTerm, m.Commit, m.Entries)
	if ok {
		if written != 0 {
			r.truncateConfs(written)
			r.trackConfChanges(m.Entries[written-m.Index-1:])
		}
		r.send(Message{Type: MsgAppResp, To: m.From, Index: lastNew})
		return
	}
	// Our log does not contain the entry the leader expects. Help it skip
	// ahead: report the largest index <= m.Index whose term is <= m.LogTerm,
	// since every entry of ours with a larger term must be replaced.
	hintIndex := min(m.Index, r.log.lastIndex())
	hintIndex, hintTerm := r.log.findConflictByTerm(hintIndex, m.LogTerm)
	r.send(Message{Type: MsgAppResp, To: m.From, Index: m.Index, Reject: true, RejectHint: hintIndex, LogTerm: hintTerm})
}

func (r *raft) handleHeartbeat(m Message) {
	// The leader never sends a commit index beyond what it knows we hold.
	r.log.commitTo(m.Commit)
	r.send(Message{Type: MsgHeartbeatResp, To: m.From, Context: m.Context})
}

func (r *raft) handleSnapshot(m Message) {
	s := m.Snapshot
	if s == nil {
		return
	}
	switch {
	case s.Index <= r.log.committed:
		// Stale or redundant; report what we have.
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.committed})
	case r.log.matchTerm(s.Index, s.Term):
		// We already hold the entries the snapshot covers.
		r.log.commitTo(s.Index)
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.lastIndex()})
	default:
		r.log.restore(s)
		r.snapshot = s
		r.pendingSnapshot = s
		r.confs = []confAt{{index: s.Index, conf: s.Conf.Clone()}}
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.lastIndex()})
	}
}

// maybeSendAppend sends the next batch of entries to a follower, or a snapshot
// if the entries it needs were compacted. It returns true if a message was
// sent.
func (r *raft) maybeSendAppend(to NodeID, sendIfEmpty bool) bool {
	pr := r.prs[to]
	if pr == nil || pr.isPaused() {
		return false
	}
	prevIndex := pr.next - 1
	prevTerm, errTerm := r.log.term(prevIndex)
	ents, errEnts := r.log.slice(pr.next, r.maxEntries, r.maxBytes)
	if errTerm != nil || errEnts != nil {
		if !pr.recentActive || r.snapshot == nil || r.snapshot.Index < r.log.offset {
			return false
		}
		pr.becomeSnapshot(r.snapshot.Index)
		r.send(Message{Type: MsgSnap, To: to, Snapshot: r.snapshot})
		return true
	}
	if len(ents) == 0 && !sendIfEmpty {
		return false
	}
	r.send(Message{Type: MsgApp, To: to, Index: prevIndex, LogTerm: prevTerm, Entries: ents, Commit: r.log.committed})
	last := prevIndex
	if n := len(ents); n > 0 {
		last = ents[n-1].Index
	}
	pr.sentEntries(last, len(ents))
	return true
}

func (r *raft) bcastAppend() {
	for _, id := range r.conf().Voters {
		if id != r.id {
			r.maybeSendAppend(id, true)
		}
	}
}

func (r *raft) bcastHeartbeat(ctx uint64) {
	for _, id := range r.conf().Voters {
		if id == r.id {
			continue
		}
		pr := r.prs[id]
		if pr == nil {
			continue
		}
		r.send(Message{Type: MsgHeartbeat, To: id, Commit: min(pr.match, r.log.committed), Context: ctx})
	}
}

// appendEntries assigns terms and indexes to ents and appends them to the
// leader's log.
func (r *raft) appendEntries(ents []Entry) {
	li := r.log.lastIndex()
	for i := range ents {
		ents[i].Term = r.term
		ents[i].Index = li + 1 + uint64(i)
	}
	r.log.append(ents...)
	r.trackConfChanges(ents)
	r.maybeCommit()
}

// maybeCommit advances the commit index to the highest index replicated on a
// quorum, provided that entry is from the current term (§5.4.2). Entries from
// earlier terms are committed only indirectly, by committing a later entry.
func (r *raft) maybeCommit() bool {
	conf := r.conf()
	if len(conf.Voters) == 0 {
		return false
	}
	matches := make([]uint64, 0, len(conf.Voters))
	for _, id := range conf.Voters {
		switch pr := r.prs[id]; {
		case id == r.id:
			matches = append(matches, r.log.lastIndex())
		case pr != nil:
			matches = append(matches, pr.match)
		default:
			matches = append(matches, 0)
		}
	}
	slices.Sort(matches)
	mci := matches[len(matches)-conf.Quorum()]
	if mci <= r.log.committed {
		return false
	}
	if t, err := r.log.term(mci); err != nil || (t != r.term && !bugs.On(bugs.CommitPrevTerm)) {
		return false
	}
	r.log.commitTo(mci)
	r.onCommit()
	return true
}

func (r *raft) committedInTerm() bool {
	t, err := r.log.term(r.log.committed)
	return err == nil && t == r.term
}

func (r *raft) onCommit() {
	if len(r.pendingReads) > 0 && r.committedInTerm() {
		pending := r.pendingReads
		r.pendingReads = nil
		for _, ctx := range pending {
			r.issueRead(ctx)
		}
	}
	// A leader that has committed its own removal steps down; the remaining
	// members elect a successor once their election timers fire.
	if !r.promotable() && r.confIndex() <= r.log.committed {
		r.becomeFollower(r.term, None)
	}
}

func (r *raft) propose(datas [][]byte) (first, term uint64, err error) {
	if r.state != StateLeader {
		return 0, 0, ErrNotLeader
	}
	if len(datas) == 0 {
		return 0, 0, errors.New("raft: empty proposal")
	}
	ents := make([]Entry, len(datas))
	for i, d := range datas {
		ents[i] = Entry{Type: EntryNormal, Data: d}
	}
	first = r.log.lastIndex() + 1
	term = r.term
	r.appendEntries(ents)
	if r.state == StateLeader {
		r.bcastAppend()
	}
	return first, term, nil
}

func (r *raft) proposeConfChange(cc ConfChange) (index, term uint64, err error) {
	if r.state != StateLeader {
		return 0, 0, ErrNotLeader
	}
	if r.pendingConfIndex > r.log.committed {
		return 0, 0, ErrConfChangePending
	}
	// A leader must commit an entry in its own term before changing
	// membership. Otherwise a change from an earlier, uncommitted term and
	// this one can both take effect with disjoint majorities (Ongaro,
	// raft-dev, 2015).
	if !r.committedInTerm() {
		return 0, 0, ErrConfChangePending
	}
	if _, err := applyConfChange(r.conf(), cc); err != nil {
		return 0, 0, err
	}
	ents := []Entry{{Type: EntryConfChange, Data: cc.Encode()}}
	r.appendEntries(ents)
	r.pendingConfIndex = ents[0].Index
	if r.state == StateLeader {
		r.bcastAppend()
	}
	return ents[0].Index, ents[0].Term, nil
}

func (r *raft) readIndex(ctx uint64) error {
	if r.state != StateLeader {
		return ErrNotLeader
	}
	if ctx == 0 {
		return errors.New("raft: read context must be non-zero")
	}
	if !r.committedInTerm() {
		r.pendingReads = append(r.pendingReads, ctx)
		return nil
	}
	r.issueRead(ctx)
	return nil
}

func (r *raft) issueRead(ctx uint64) {
	conf := r.conf()
	self := conf.Contains(r.id)
	if (self && conf.Quorum() == 1) || bugs.On(bugs.ReadNoQuorum) {
		r.readStates = append(r.readStates, ReadState{Index: r.log.committed, Ctx: ctx})
		return
	}
	rr := r.reads.add(ctx, r.log.committed)
	if rr == nil {
		return
	}
	if self {
		rr.acks[r.id] = struct{}{}
	}
	r.bcastHeartbeat(ctx)
}

func (r *raft) compact(index uint64, data []byte) error {
	if index > r.log.applied {
		return fmt.Errorf("raft: cannot snapshot at %d beyond applied index %d", index, r.log.applied)
	}
	if index <= r.log.offset {
		return ErrCompacted
	}
	term, err := r.log.term(index)
	if err != nil {
		return err
	}
	snap := &Snapshot{Index: index, Term: term, Conf: r.confAtIndex(index).Clone(), Data: data}
	if err := r.log.compact(index); err != nil {
		return err
	}
	r.compactConfs(index)
	r.snapshot = snap
	return nil
}
