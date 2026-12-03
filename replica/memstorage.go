package replica

import (
	"slices"

	"github.com/sunilsk17/Keel/raft"
)

// MemStorage is a Storage that keeps everything in memory. Whatever it holds
// is treated as durable: the simulator models a crash by discarding the
// Replica and rebuilding it from MemStorage.State.
type MemStorage struct {
	hs   raft.HardState
	snap *raft.Snapshot
	ents []raft.Entry
}

// NewMemStorage returns storage initialized with st, typically the output of
// raft.Bootstrap.
func NewMemStorage(st raft.PersistentState) *MemStorage {
	s := &MemStorage{hs: st.HardState, snap: st.Snapshot, ents: slices.Clone(st.Entries)}
	if s.snap == nil {
		s.snap = &raft.Snapshot{}
	}
	return s
}

// Save implements Storage.
func (s *MemStorage) Save(rd *raft.Ready) error {
	if rd.Snapshot != nil {
		s.snap = rd.Snapshot
		s.ents = nil
	}
	if len(rd.Entries) > 0 {
		first := rd.Entries[0].Index
		n := len(s.ents)
		for n > 0 && s.ents[n-1].Index >= first {
			n--
		}
		if n < len(s.ents) {
			// Replacing a suffix: copy, so that a State handed out earlier
			// keeps the entries it had.
			s.ents = append(s.ents[:n:n], rd.Entries...)
		} else {
			s.ents = append(s.ents, rd.Entries...)
		}
	}
	if !rd.HardState.IsEmpty() {
		s.hs = rd.HardState
	}
	return nil
}

// SaveSnapshot implements Storage.
func (s *MemStorage) SaveSnapshot(snap *raft.Snapshot) error {
	s.snap = snap
	i := 0
	for i < len(s.ents) && s.ents[i].Index <= snap.Index {
		i++
	}
	s.ents = slices.Clone(s.ents[i:])
	return nil
}

// State returns what a restarting node would recover.
func (s *MemStorage) State() raft.PersistentState {
	return raft.PersistentState{HardState: s.hs, Snapshot: s.snap, Entries: slices.Clone(s.ents)}
}

// LastIndex returns the index of the last stored entry.
func (s *MemStorage) LastIndex() uint64 {
	if n := len(s.ents); n > 0 {
		return s.ents[n-1].Index
	}
	return s.snap.Index
}
