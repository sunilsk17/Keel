// Package kv is the replicated state machine: an in-memory key-value map plus
// the per-client session table that makes retried commands execute exactly
// once.
//
// Sessions follow the design of RIFL (Lee et al., SOSP 2015): each command
// carries a client ID and a per-client sequence number, and the store keeps
// the result of every command whose result the client has not yet
// acknowledged. A client acknowledges results implicitly by sending Ack, the
// lowest sequence number it is still waiting on; results below Ack are
// discarded. Everything here is a deterministic function of the applied log,
// so every replica holds an identical session table and the table travels
// inside snapshots.
package kv

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/sunilsk17/Keel/internal/bugs"
	"github.com/sunilsk17/Keel/wire"
)

// Op is a state machine operation.
type Op uint8

const (
	OpGet Op = iota + 1
	OpPut
	OpDelete
	OpAppend
	OpCAS
)

func (o Op) String() string {
	switch o {
	case OpGet:
		return "get"
	case OpPut:
		return "put"
	case OpDelete:
		return "delete"
	case OpAppend:
		return "append"
	case OpCAS:
		return "cas"
	}
	return fmt.Sprintf("Op(%d)", uint8(o))
}

// IsWrite reports whether the operation modifies state and must go through
// the log.
func (o Op) IsWrite() bool { return o != OpGet }

// Command is one client operation as stored in a log entry.
type Command struct {
	ClientID uint64
	Seq      uint64
	// Ack is the lowest sequence number for which the client still awaits a
	// result. Results for smaller sequence numbers may be discarded.
	Ack    uint64
	Op     Op
	Key    string
	Value  []byte
	Expect []byte // OpCAS: the value that must currently be stored
}

// Encode returns the log-entry form of c.
func (c *Command) Encode() []byte {
	w := wire.NewWriter(make([]byte, 0, 24+len(c.Key)+len(c.Value)+len(c.Expect)))
	w.Uvarint(c.ClientID)
	w.Uvarint(c.Seq)
	w.Uvarint(c.Ack)
	w.Byte(byte(c.Op))
	w.String(c.Key)
	w.Blob(c.Value)
	w.Blob(c.Expect)
	return w.Bytes()
}

// DecodeCommand parses a log entry payload.
func DecodeCommand(b []byte) (Command, error) {
	r := wire.NewReader(b)
	c := Command{
		ClientID: r.Uvarint(),
		Seq:      r.Uvarint(),
		Ack:      r.Uvarint(),
		Op:       Op(r.Byte()),
		Key:      r.String(),
		Value:    r.Blob(),
		Expect:   r.Blob(),
	}
	if err := r.Done(); err != nil {
		return Command{}, err
	}
	if c.Op < OpGet || c.Op > OpCAS {
		return Command{}, fmt.Errorf("kv: unknown op %d", c.Op)
	}
	return c, nil
}

// Status is the outcome of a command.
type Status uint8

const (
	StatusOK Status = iota + 1
	// StatusNotFound: a Get, Delete or CAS named a missing key.
	StatusNotFound
	// StatusCASMismatch: the stored value differed from Expect; Value holds
	// the stored value.
	StatusCASMismatch
	// StatusStale: the command's sequence number is below the client's own
	// acknowledgement watermark, so its result was already delivered and
	// discarded. Only a duplicate delayed in the network can see this.
	StatusStale
)

func (s Status) String() string {
	switch s {
	case StatusOK:
		return "ok"
	case StatusNotFound:
		return "not-found"
	case StatusCASMismatch:
		return "cas-mismatch"
	case StatusStale:
		return "stale"
	}
	return fmt.Sprintf("Status(%d)", uint8(s))
}

// Result is what a command returns to its client.
type Result struct {
	Status Status
	Value  []byte
}

type session struct {
	ack     uint64
	results map[uint64]Result
	// lastIndex is the log index of the session's most recent command. It
	// orders sessions for eviction.
	lastIndex uint64
}

// Limits bound the memory used by sessions. When a limit is exceeded the
// oldest state is evicted deterministically. Evicting a result that a client
// has not acknowledged forfeits exactly-once execution for that one command,
// so limits should be far above what well-behaved clients need.
type Limits struct {
	MaxSessions          int
	MaxResultsPerSession int
}

// DefaultLimits are generous enough that only misbehaving clients hit them.
var DefaultLimits = Limits{MaxSessions: 100_000, MaxResultsPerSession: 100_000}

// Store is the key-value state machine. It is not safe for concurrent use.
type Store struct {
	data     map[string][]byte
	sessions map[uint64]*session
	limits   Limits
	applied  uint64

	// Duplicates counts commands that reached the state machine after an
	// earlier copy had already executed. Each one consumed log space and
	// replication work on every replica without changing state.
	Duplicates uint64
}

// New returns an empty store.
func New(limits Limits) *Store {
	return &Store{data: make(map[string][]byte), sessions: make(map[uint64]*session), limits: limits}
}

// Applied returns the index of the last applied entry.
func (s *Store) Applied() uint64 { return s.applied }

// Len returns the number of keys.
func (s *Store) Len() int { return len(s.data) }

// SetApplied records that the entry at index was applied without producing a
// command (a leader no-op or membership change).
func (s *Store) SetApplied(index uint64) {
	if index > s.applied {
		s.applied = index
	}
}

// Apply executes a committed command. dup is true if the command had already
// executed, in which case the original result is returned and state is
// unchanged.
func (s *Store) Apply(index uint64, c Command) (res Result, dup bool) {
	s.SetApplied(index)
	sess := s.sessions[c.ClientID]
	if sess == nil {
		sess = &session{results: make(map[uint64]Result)}
		s.sessions[c.ClientID] = sess
		s.evictSessions(c.ClientID)
	}
	sess.lastIndex = index
	if c.Ack > sess.ack {
		for seq := range sess.results {
			if seq < c.Ack {
				delete(sess.results, seq)
			}
		}
		sess.ack = c.Ack
	}
	if c.Seq < sess.ack {
		s.Duplicates++
		return Result{Status: StatusStale}, true
	}
	if r, ok := sess.results[c.Seq]; ok && !bugs.On(bugs.NoDedup) {
		s.Duplicates++
		return r, true
	}
	res = s.execute(c)
	sess.results[c.Seq] = res
	if limit := s.limits.MaxResultsPerSession; limit > 0 && len(sess.results) > limit {
		delete(sess.results, slices.Min(slices.Collect(maps.Keys(sess.results))))
	}
	return res, false
}

// Cached returns the stored result of a command that already executed, which
// lets a leader answer a retry without proposing it again.
func (s *Store) Cached(clientID, seq uint64) (Result, bool) {
	sess := s.sessions[clientID]
	if sess == nil {
		return Result{}, false
	}
	if seq < sess.ack {
		return Result{Status: StatusStale}, true
	}
	r, ok := sess.results[seq]
	return r, ok
}

func (s *Store) execute(c Command) Result {
	cur, exists := s.data[c.Key]
	switch c.Op {
	case OpGet:
		if !exists {
			return Result{Status: StatusNotFound}
		}
		return Result{Status: StatusOK, Value: bytes.Clone(cur)}
	case OpPut:
		s.data[c.Key] = bytes.Clone(c.Value)
		return Result{Status: StatusOK}
	case OpDelete:
		if !exists {
			return Result{Status: StatusNotFound}
		}
		delete(s.data, c.Key)
		return Result{Status: StatusOK}
	case OpAppend:
		next := make([]byte, 0, len(cur)+len(c.Value))
		s.data[c.Key] = append(append(next, cur...), c.Value...)
		return Result{Status: StatusOK}
	case OpCAS:
		if !exists {
			return Result{Status: StatusNotFound}
		}
		if !bytes.Equal(cur, c.Expect) {
			return Result{Status: StatusCASMismatch, Value: bytes.Clone(cur)}
		}
		s.data[c.Key] = bytes.Clone(c.Value)
		return Result{Status: StatusOK}
	}
	panic(fmt.Sprintf("kv: unknown op %d", c.Op))
}

// evictSessions drops the least recently used session when there are too
// many. The newly created session (keep) is never chosen.
func (s *Store) evictSessions(keep uint64) {
	limit := s.limits.MaxSessions
	if limit <= 0 || len(s.sessions) <= limit {
		return
	}
	var victim uint64
	var victimIdx uint64
	first := true
	for id, sess := range s.sessions {
		if id == keep {
			continue
		}
		if first || sess.lastIndex < victimIdx || (sess.lastIndex == victimIdx && id < victim) {
			victim, victimIdx, first = id, sess.lastIndex, false
		}
	}
	delete(s.sessions, victim)
}

// Get reads a key directly, for linearizable reads served after ReadIndex.
func (s *Store) Get(key string) Result {
	return s.execute(Command{Op: OpGet, Key: key})
}

// Snapshot returns a deterministic encoding of the whole state: identical
// stores produce identical bytes.
func (s *Store) Snapshot() []byte {
	w := wire.NewWriter(nil)
	w.Uvarint(s.applied)
	w.Uvarint(s.Duplicates)
	keys := slices.Sorted(maps.Keys(s.data))
	w.Uvarint(uint64(len(keys)))
	for _, k := range keys {
		w.String(k)
		w.Blob(s.data[k])
	}
	ids := slices.Sorted(maps.Keys(s.sessions))
	w.Uvarint(uint64(len(ids)))
	for _, id := range ids {
		sess := s.sessions[id]
		w.Uvarint(id)
		w.Uvarint(sess.ack)
		w.Uvarint(sess.lastIndex)
		seqs := slices.Sorted(maps.Keys(sess.results))
		w.Uvarint(uint64(len(seqs)))
		for _, seq := range seqs {
			r := sess.results[seq]
			w.Uvarint(seq)
			w.Byte(byte(r.Status))
			w.Blob(r.Value)
		}
	}
	return w.Bytes()
}

// Restore replaces the store's contents with a snapshot.
func (s *Store) Restore(b []byte) error {
	r := wire.NewReader(b)
	applied := r.Uvarint()
	dups := r.Uvarint()
	data := make(map[string][]byte)
	for range r.Count(2) {
		k := r.String()
		data[k] = bytes.Clone(r.Blob())
	}
	sessions := make(map[uint64]*session)
	for range r.Count(4) {
		id := r.Uvarint()
		sess := &session{ack: r.Uvarint(), lastIndex: r.Uvarint(), results: make(map[uint64]Result)}
		for range r.Count(3) {
			seq := r.Uvarint()
			sess.results[seq] = Result{Status: Status(r.Byte()), Value: bytes.Clone(r.Blob())}
		}
		sessions[id] = sess
	}
	if err := r.Done(); err != nil {
		return fmt.Errorf("kv: corrupt snapshot: %w", err)
	}
	s.applied, s.Duplicates, s.data, s.sessions = applied, dups, data, sessions
	return nil
}

// Equal reports whether two stores hold the same keys, values and sessions.
// It is used by tests and by the simulator's replica-divergence check.
func (s *Store) Equal(o *Store) bool {
	return bytes.Equal(s.Snapshot(), o.Snapshot())
}

// Keys returns the stored keys in sorted order.
func (s *Store) Keys() []string {
	return slices.SortedFunc(maps.Keys(s.data), cmp.Compare[string])
}
