// Package replica is one member of a replicated key-value store: a Raft node,
// the key-value state machine, request tracking and Keel's admission control,
// combined into a single deterministic object.
//
// A replica performs no I/O of its own and never reads the clock. A runtime
// drives it in iterations:
//
//  1. Take a batch of events from the node's Inbox and feed them in with Step
//     (peer messages) and HandleRequest (client requests).
//  2. Call Tick for every elapsed tick.
//  3. Call Process. It proposes the admitted writes, issues one ReadIndex for
//     the admitted reads, persists through Storage, applies committed entries,
//     answers clients through their Reply callbacks and returns the peer
//     messages to send. If HasReady still reports work afterwards, the next
//     iteration should start without waiting for new events.
//
// The production server (package server) and the simulator (package sim) are
// two such runtimes, so the code under test in simulation is the code that
// runs in production.
package replica

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/internal/bugs"
	"github.com/sunilsk17/Keel/keel"
	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/raft"
)

// Config parameterizes a replica.
type Config struct {
	ID               raft.NodeID
	ElectionTicks    int
	HeartbeatTicks   int
	PreVote          bool
	CheckQuorum      bool
	MaxEntriesPerMsg int
	MaxBytesPerMsg   uint64
	MaxInflightMsgs  int
	// MaxApplyPerProcess bounds the number of committed entries one call to
	// Process applies. A large commit (for example after a follower catches
	// up) is then applied over several iterations instead of stalling the
	// event loop, and with it heartbeats, for the whole batch. Zero means no
	// limit.
	MaxApplyPerProcess int
	// SnapshotEvery triggers log compaction after this many entries have
	// been applied since the previous snapshot. Zero disables compaction.
	SnapshotEvery uint64
	Keel          keel.Config
	Sessions      kv.Limits
	// Seed fixes election-timeout randomization and retry-hint jitter.
	Seed  uint64
	Hooks Hooks
}

// DefaultConfig returns a configuration for node id with pre-vote and
// check-quorum enabled and Keel disabled.
func DefaultConfig(id raft.NodeID) Config {
	return Config{
		ID:                 id,
		ElectionTicks:      50,
		HeartbeatTicks:     5,
		PreVote:            true,
		CheckQuorum:        true,
		MaxEntriesPerMsg:   512,
		MaxBytesPerMsg:     1 << 20,
		MaxInflightMsgs:    256,
		MaxApplyPerProcess: 256,
		SnapshotEvery:      20000,
		Sessions:           kv.DefaultLimits,
		Seed:               uint64(id),
	}
}

// Hooks let a runtime observe a replica. The simulator uses them to check
// safety invariants. Any hook may be nil.
type Hooks struct {
	// OnApply is called for every applied entry, in log order.
	OnApply func(e raft.Entry)
	// OnRestore is called when the state machine is replaced by a snapshot.
	OnRestore func(s *raft.Snapshot)
	// OnRole is called when the node's role or known leader changes.
	OnRole func(ss raft.SoftState, term uint64)
}

// Storage persists Raft state. Implementations must make the write durable
// before returning when rd.MustSync is set.
type Storage interface {
	// Save persists rd.Snapshot (if any), rd.Entries (replacing any stored
	// entries at or after the first index) and rd.HardState (if non-empty).
	Save(rd *raft.Ready) error
	// SaveSnapshot persists a snapshot taken locally and may discard stored
	// entries up to and including s.Index.
	SaveSnapshot(s *raft.Snapshot) error
}

// Work counts what a replica has done. The simulator's cost model charges
// CPU time per unit of work, and experiments report it as metrics.
type Work struct {
	PeerMsgsIn     uint64 // peer messages stepped
	EntriesIn      uint64 // entries carried by those messages
	ClientRequests uint64 // client requests handled (any outcome)
	NotLeader      uint64 // answered with a redirect
	Dropped        uint64 // expired requests dropped (K2)
	Rejected       uint64 // requests refused by admission control (K4)
	CacheHits      uint64 // retries answered from the session table (K3)
	Coalesced      uint64 // retries attached to an in-flight entry (K3)
	Proposed       uint64 // commands appended to the log
	ReadsIssued    uint64 // ReadIndex rounds started
	ReadsServed    uint64 // reads answered
	Applied        uint64 // entries applied (all types)
	AppliedCmds    uint64 // client commands applied
	DupApplied     uint64 // commands applied after an earlier copy executed
	Answered       uint64 // successful responses sent
	Abandoned      uint64 // responses telling the client the outcome is unknown
	MsgsOut        uint64 // peer messages produced
	EntriesOut     uint64 // entries carried by those messages
	Syncs          uint64 // durable writes
	BytesPersisted uint64
	SnapshotsTaken uint64
	SnapshotsIn    uint64 // snapshots installed from the leader
	Ticks          uint64
}

type sessionKey struct{ client, seq uint64 }

type waiter struct {
	id    uint64
	reply func(api.Response)
}

type proposal struct {
	key        sessionKey
	data       []byte
	index      uint64
	term       uint64
	proposedAt time.Duration
	waiters    []waiter
}

type read struct {
	waiter
	key string
}

type readBatch struct {
	index uint64
	reads []read
}

// Replica is a single replica. It is not safe for concurrent use.
type Replica struct {
	cfg     Config
	rn      *raft.RawNode
	store   *kv.Store
	storage Storage
	keel    *keel.Controller

	lead  raft.NodeID
	state raft.StateType
	term  uint64

	// byIndex tracks proposals by log index until they apply.
	byIndex map[uint64]*proposal
	// bySession finds the in-flight proposal for a command, for coalescing.
	bySession map[sessionKey]*proposal

	newWrites  []*proposal
	newReads   []read
	reads      map[uint64]*readBatch
	readyReads []*readBatch
	nextCtx    uint64

	snapIndex uint64
	work      Work
	// dupBase carries the duplicate count of state machines replaced by
	// snapshots, so that Work stays cumulative.
	dupBase uint64
}

// New restores a replica from persisted state.
func New(cfg Config, storage Storage, st raft.PersistentState) (*Replica, error) {
	store := kv.New(cfg.Sessions)
	snapIndex := uint64(0)
	if st.Snapshot != nil {
		snapIndex = st.Snapshot.Index
		if len(st.Snapshot.Data) > 0 {
			if err := store.Restore(st.Snapshot.Data); err != nil {
				return nil, err
			}
		}
	}
	rn, err := raft.NewRawNode(raft.Config{
		ID:                   cfg.ID,
		ElectionTick:         cfg.ElectionTicks,
		HeartbeatTick:        cfg.HeartbeatTicks,
		PreVote:              cfg.PreVote,
		CheckQuorum:          cfg.CheckQuorum,
		MaxEntriesPerMsg:     cfg.MaxEntriesPerMsg,
		MaxBytesPerMsg:       cfg.MaxBytesPerMsg,
		MaxInflightMsgs:      cfg.MaxInflightMsgs,
		MaxCommittedPerReady: cfg.MaxApplyPerProcess,
		Rand:                 rand.New(rand.NewPCG(cfg.Seed, uint64(cfg.ID))),
	}, st)
	if err != nil {
		return nil, err
	}
	st0 := rn.Status()
	return &Replica{
		cfg:       cfg,
		rn:        rn,
		store:     store,
		storage:   storage,
		keel:      keel.New(cfg.Keel, cfg.Seed^uint64(cfg.ID)<<32),
		lead:      st0.Lead,
		state:     st0.State,
		term:      st0.Term,
		byIndex:   make(map[uint64]*proposal),
		bySession: make(map[sessionKey]*proposal),
		reads:     make(map[uint64]*readBatch),
		snapIndex: snapIndex,
	}, nil
}

// ID returns the replica's node ID.
func (r *Replica) ID() raft.NodeID { return r.cfg.ID }

// Config returns the replica's configuration.
func (r *Replica) Config() Config { return r.cfg }

// Work returns cumulative work counters.
func (r *Replica) Work() Work {
	w := r.work
	w.DupApplied = r.dupBase + r.store.Duplicates
	return w
}

// Status returns the Raft status.
func (r *Replica) Status() raft.Status { return r.rn.Status() }

// IsLeader reports whether the replica currently leads.
func (r *Replica) IsLeader() bool { return r.state == raft.StateLeader }

// Leader returns the leader the replica knows of, or zero.
func (r *Replica) Leader() raft.NodeID { return r.lead }

// Term returns the replica's current term.
func (r *Replica) Term() uint64 { return r.term }

// AdmissionLimit returns the current in-flight limit and occupancy.
func (r *Replica) AdmissionLimit() (limit, inflight int) {
	return r.keel.Limit(), r.keel.Inflight()
}

// Store exposes the state machine for inspection by tests and the simulator.
func (r *Replica) Store() *kv.Store { return r.store }

// RawNode exposes the Raft node for inspection by tests and the simulator.
func (r *Replica) RawNode() *raft.RawNode { return r.rn }

// Step delivers a peer message.
func (r *Replica) Step(m raft.Message) error {
	r.work.PeerMsgsIn++
	r.work.EntriesIn += uint64(len(m.Entries))
	return r.rn.Step(m)
}

// Tick advances the replica's logical clock by one tick.
func (r *Replica) Tick(now time.Duration) {
	r.work.Ticks++
	r.rn.Tick()
	r.keel.Tick(now)
}

// HandleRequest decides what to do with a client request dequeued at now.
// Writes and reads that are admitted are held until the next Process.
func (r *Replica) HandleRequest(cr ClientRequest, now time.Duration) {
	r.work.ClientRequests++
	req := cr.Req
	if r.state != raft.StateLeader {
		r.work.NotLeader++
		cr.Reply(api.Response{ID: req.ID, Code: api.CodeNotLeader, Leader: r.lead})
		return
	}
	if r.keel.Expired(now, cr.Arrival, req.Budget) {
		r.work.Dropped++
		return
	}
	write := req.Command.Op.IsWrite()
	w := waiter{id: req.ID, reply: cr.Reply}
	key := sessionKey{req.Command.ClientID, req.Command.Seq}
	if write && r.cfg.Keel.Coalesce {
		// Answering a retry from the session table or attaching it to the
		// entry already in flight costs the log nothing, so it happens
		// before admission control.
		if res, ok := r.store.Cached(key.client, key.seq); ok {
			r.work.CacheHits++
			r.answer(w, res)
			return
		}
		if p := r.bySession[key]; p != nil {
			r.work.Coalesced++
			p.waiters = append(p.waiters, w)
			return
		}
	}
	if decision, retryAfter := r.keel.Admit(now, cr.Arrival, write); decision == keel.Reject {
		r.work.Rejected++
		cr.Reply(api.Response{ID: req.ID, Code: api.CodeOverloaded, Leader: r.cfg.ID, RetryAfter: retryAfter})
		return
	}
	if !write {
		r.newReads = append(r.newReads, read{waiter: w, key: req.Command.Key})
		return
	}
	p := &proposal{key: key, data: req.Command.Encode(), waiters: []waiter{w}}
	r.newWrites = append(r.newWrites, p)
	if r.cfg.Keel.Coalesce {
		r.bySession[key] = p
	}
}

// ProposeConfChange proposes a membership change. The outcome is visible
// through Hooks.OnApply and Status.
func (r *Replica) ProposeConfChange(cc raft.ConfChange) error {
	_, _, err := r.rn.ProposeConfChange(cc)
	return err
}

// Campaign makes the replica start an election now.
func (r *Replica) Campaign() error { return r.rn.Campaign() }

func (r *Replica) answer(w waiter, res kv.Result) {
	r.work.Answered++
	w.reply(api.Response{ID: w.id, Code: api.CodeOK, Result: res})
}

func (r *Replica) abandon(w waiter) {
	r.work.Abandoned++
	w.reply(api.Response{ID: w.id, Code: api.CodeUnavailable, Leader: r.lead})
}

func (r *Replica) redirect(w waiter) {
	r.work.NotLeader++
	w.reply(api.Response{ID: w.id, Code: api.CodeNotLeader, Leader: r.lead})
}

// flush proposes the writes and starts a ReadIndex round for the reads
// admitted since the last Process.
func (r *Replica) flush(now time.Duration) {
	if len(r.newWrites) > 0 {
		writes := r.newWrites
		r.newWrites = nil
		datas := make([][]byte, len(writes))
		for i, p := range writes {
			datas[i] = p.data
		}
		first, term, err := r.rn.ProposeBatch(datas)
		if err != nil {
			// Leadership was lost while the batch was being collected.
			// Nothing was appended, so the client may safely retry.
			r.keel.Abandoned(len(writes))
			for _, p := range writes {
				delete(r.bySession, p.key)
				for _, w := range p.waiters {
					r.redirect(w)
				}
			}
		} else {
			for i, p := range writes {
				p.index, p.term, p.proposedAt, p.data = first+uint64(i), term, now, nil
				r.byIndex[p.index] = p
			}
			r.work.Proposed += uint64(len(writes))
		}
	}
	if len(r.newReads) > 0 {
		reads := r.newReads
		r.newReads = nil
		r.nextCtx++
		if err := r.rn.ReadIndex(r.nextCtx); err != nil {
			for _, rd := range reads {
				r.redirect(rd.waiter)
			}
		} else {
			r.reads[r.nextCtx] = &readBatch{reads: reads}
			r.work.ReadsIssued++
		}
	}
}

// HasReady reports whether Process has work to do even without new input,
// because the previous call stopped at MaxApplyPerProcess.
func (r *Replica) HasReady() bool { return r.rn.HasReady() }

// Process proposes pending work, runs the Raft Ready loop and returns the
// peer messages to send. It stops once it has applied MaxApplyPerProcess
// entries; see HasReady. Client responses are delivered through their Reply
// callbacks before Process returns. An error means storage failed and the
// replica must stop.
func (r *Replica) Process(now time.Duration) ([]raft.Message, error) {
	r.flush(now)
	var msgs []raft.Message
	applied := 0
	for r.rn.HasReady() {
		rd := r.rn.Ready()
		if err := r.storage.Save(&rd); err != nil {
			return nil, fmt.Errorf("replica %d: persist: %w", r.cfg.ID, err)
		}
		if rd.MustSync {
			r.work.Syncs++
		}
		for _, e := range rd.Entries {
			r.work.BytesPersisted += uint64(len(e.Data))
		}
		msgs = append(msgs, rd.Messages...)
		r.work.MsgsOut += uint64(len(rd.Messages))
		for _, m := range rd.Messages {
			r.work.EntriesOut += uint64(len(m.Entries))
		}
		if !rd.HardState.IsEmpty() {
			r.term = rd.HardState.Term
		}
		if rd.SoftState != nil {
			r.onRole(*rd.SoftState, now)
		}
		if rd.Snapshot != nil {
			if err := r.restore(rd.Snapshot); err != nil {
				return nil, err
			}
		}
		for _, e := range rd.CommittedEntries {
			if err := r.apply(e, now); err != nil {
				return nil, err
			}
		}
		applied += len(rd.CommittedEntries)
		for _, rs := range rd.ReadStates {
			if b := r.reads[rs.Ctx]; b != nil {
				delete(r.reads, rs.Ctx)
				b.index = rs.Index
				r.readyReads = append(r.readyReads, b)
			}
		}
		r.rn.Advance(rd)
		if limit := r.cfg.MaxApplyPerProcess; limit > 0 && applied >= limit {
			break
		}
	}
	r.serveReads()
	if err := r.maybeSnapshot(); err != nil {
		return nil, err
	}
	return msgs, nil
}

func (r *Replica) onRole(ss raft.SoftState, now time.Duration) {
	wasLeader := r.state == raft.StateLeader
	r.lead, r.state = ss.Lead, ss.State
	if wasLeader && ss.State != raft.StateLeader && !bugs.On(bugs.AnswerLostEntry) {
		// Commands proposed in our term may still commit under the next
		// leader, or may be lost. Either way the client must retry with the
		// same sequence number; the session table makes that safe.
		//
		// The answers go out in index order, not map order, so that a
		// simulated run stays a function of its seed.
		for _, idx := range slices.Sorted(maps.Keys(r.byIndex)) {
			for _, w := range r.byIndex[idx].waiters {
				r.abandon(w)
			}
			delete(r.byIndex, idx)
		}
		clear(r.bySession)
		r.keel.Abandoned(r.keel.Inflight())
		for _, ctx := range slices.Sorted(maps.Keys(r.reads)) {
			for _, rd := range r.reads[ctx].reads {
				r.abandon(rd.waiter)
			}
			delete(r.reads, ctx)
		}
		// Reads whose ReadIndex was already confirmed stay valid: leadership
		// was proven after they arrived, so serving them once the local
		// state machine catches up is still linearizable.
	}
	if !wasLeader && ss.State == raft.StateLeader {
		r.keel.BecameLeader(now)
	}
	if r.cfg.Hooks.OnRole != nil {
		r.cfg.Hooks.OnRole(ss, r.term)
	}
}

func (r *Replica) restore(s *raft.Snapshot) error {
	r.work.SnapshotsIn++
	store := kv.New(r.cfg.Sessions)
	if len(s.Data) > 0 {
		if err := store.Restore(s.Data); err != nil {
			return fmt.Errorf("replica %d: restore snapshot %d: %w", r.cfg.ID, s.Index, err)
		}
	}
	store.SetApplied(s.Index)
	r.dupBase += r.store.Duplicates
	r.store = store
	r.snapIndex = s.Index
	if r.cfg.Hooks.OnRestore != nil {
		r.cfg.Hooks.OnRestore(s)
	}
	return nil
}

func (r *Replica) apply(e raft.Entry, now time.Duration) error {
	r.work.Applied++
	if e.Type == raft.EntryNormal && len(e.Data) > 0 {
		cmd, err := kv.DecodeCommand(e.Data)
		if err != nil {
			return fmt.Errorf("replica %d: committed entry %d is corrupt: %w", r.cfg.ID, e.Index, err)
		}
		res, _ := r.store.Apply(e.Index, cmd)
		r.work.AppliedCmds++
		if p := r.byIndex[e.Index]; p != nil {
			delete(r.byIndex, e.Index)
			if r.bySession[p.key] == p {
				delete(r.bySession, p.key)
			}
			if p.term == e.Term || bugs.On(bugs.AnswerLostEntry) {
				r.keel.Committed(now, p.proposedAt)
				for _, w := range p.waiters {
					r.answer(w, res)
				}
			} else {
				// Our entry was overwritten by another leader's.
				for _, w := range p.waiters {
					r.abandon(w)
				}
			}
		}
	} else {
		r.store.SetApplied(e.Index)
	}
	if r.cfg.Hooks.OnApply != nil {
		r.cfg.Hooks.OnApply(e)
	}
	return nil
}

func (r *Replica) serveReads() {
	applied := r.store.Applied()
	kept := r.readyReads[:0]
	for _, b := range r.readyReads {
		if b.index > applied && !bugs.On(bugs.ReadBeforeApply) {
			kept = append(kept, b)
			continue
		}
		for _, rd := range b.reads {
			r.work.ReadsServed++
			r.answer(rd.waiter, r.store.Get(rd.key))
		}
	}
	clear(r.readyReads[len(kept):])
	r.readyReads = kept
}

func (r *Replica) maybeSnapshot() error {
	every := r.cfg.SnapshotEvery
	applied := r.store.Applied()
	if every == 0 || applied < r.snapIndex+every {
		return nil
	}
	if err := r.rn.Compact(applied, r.store.Snapshot()); err != nil {
		if errors.Is(err, raft.ErrCompacted) {
			return nil
		}
		return fmt.Errorf("replica %d: compact: %w", r.cfg.ID, err)
	}
	if err := r.storage.SaveSnapshot(r.rn.Snapshot()); err != nil {
		return fmt.Errorf("replica %d: save snapshot: %w", r.cfg.ID, err)
	}
	r.snapIndex = applied
	r.work.SnapshotsTaken++
	return nil
}
