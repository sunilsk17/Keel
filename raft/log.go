package raft

import (
	"errors"
	"fmt"
)

var (
	// ErrCompacted is returned when an index has been folded into a snapshot.
	ErrCompacted = errors.New("raft: requested index is compacted")
	// ErrUnavailable is returned when an index lies beyond the end of the log.
	ErrUnavailable = errors.New("raft: requested index is unavailable")
)

// raftLog is the in-memory log. Entries at or below offset have been compacted
// into a snapshot; offsetTerm is the term of the entry at offset.
//
// The log keeps every entry that has not been compacted, persisted or not.
// stabled tracks how much of it the driver has made durable, so that Ready can
// hand out only the unpersisted suffix.
type raftLog struct {
	offset     uint64
	offsetTerm uint64
	entries    []Entry

	committed uint64
	applied   uint64
	stabled   uint64
}

func newLog(offset, offsetTerm uint64, ents []Entry) *raftLog {
	l := &raftLog{
		offset:     offset,
		offsetTerm: offsetTerm,
		entries:    append([]Entry(nil), ents...),
		committed:  offset,
		applied:    offset,
	}
	for i, e := range l.entries {
		if want := offset + 1 + uint64(i); e.Index != want {
			panic(fmt.Sprintf("raft: restored entry has index %d, want %d", e.Index, want))
		}
	}
	l.stabled = l.lastIndex()
	return l
}

func (l *raftLog) firstIndex() uint64 { return l.offset + 1 }

func (l *raftLog) lastIndex() uint64 { return l.offset + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	t, err := l.term(l.lastIndex())
	if err != nil {
		panic(err)
	}
	return t
}

func (l *raftLog) term(i uint64) (uint64, error) {
	switch {
	case i < l.offset:
		return 0, ErrCompacted
	case i == l.offset:
		return l.offsetTerm, nil
	case i > l.lastIndex():
		return 0, ErrUnavailable
	}
	return l.entries[i-l.offset-1].Term, nil
}

// entry returns the entry at index i, which must be present in memory.
func (l *raftLog) entry(i uint64) Entry {
	if i <= l.offset || i > l.lastIndex() {
		panic(fmt.Sprintf("raft: entry %d out of range (%d, %d]", i, l.offset, l.lastIndex()))
	}
	return l.entries[i-l.offset-1]
}

func (l *raftLog) matchTerm(i, t uint64) bool {
	got, err := l.term(i)
	return err == nil && got == t
}

// isUpToDate reports whether a log ending at (lasti, term) is at least as
// up-to-date as this one (Raft §5.4.1).
func (l *raftLog) isUpToDate(lasti, term uint64) bool {
	lt := l.lastTerm()
	return term > lt || (term == lt && lasti >= l.lastIndex())
}

// slice returns entries in [lo, lastIndex], capped at maxEntries entries and
// roughly maxBytes of payload (always at least one entry). The returned slice
// aliases the log and must not be modified.
func (l *raftLog) slice(lo uint64, maxEntries int, maxBytes uint64) ([]Entry, error) {
	if lo <= l.offset {
		return nil, ErrCompacted
	}
	if lo > l.lastIndex()+1 {
		return nil, ErrUnavailable
	}
	ents := l.entries[lo-l.offset-1:]
	if maxEntries > 0 && len(ents) > maxEntries {
		ents = ents[:maxEntries]
	}
	if maxBytes > 0 {
		var size uint64
		for i, e := range ents {
			size += uint64(len(e.Data))
			if size > maxBytes && i > 0 {
				ents = ents[:i]
				break
			}
		}
	}
	// Capping the capacity keeps a holder of the slice from writing into
	// the log's backing array.
	return ents[:len(ents):len(ents)], nil
}

// findConflict returns the index of the first entry in ents that is either
// absent from the log or has a different term, or zero if every entry is
// already present.
func (l *raftLog) findConflict(ents []Entry) uint64 {
	for _, e := range ents {
		if !l.matchTerm(e.Index, e.Term) {
			return e.Index
		}
	}
	return 0
}

// findConflictByTerm returns the largest index <= index whose term is <= term,
// together with that term. If the term at some index is unknown (compacted or
// beyond the log) the index is returned with term 0, meaning "possible match".
func (l *raftLog) findConflictByTerm(index, term uint64) (uint64, uint64) {
	for ; index > 0; index-- {
		t, err := l.term(index)
		if err != nil {
			return index, 0
		}
		if t <= term {
			return index, t
		}
	}
	return 0, 0
}

// maybeAppend applies the consistency check of AppendEntries. If the entry at
// prevIndex has prevTerm, conflicting entries are replaced by ents, the commit
// index advances to min(committed, prevIndex+len(ents)) and the index of the
// last entry covered by the message is returned. Entries that are already
// present are left untouched: truncating them would discard entries that a
// later, reordered message may already have made durable and acknowledged.
//
// written is the index of the first entry actually written, or zero if the
// log was not modified.
func (l *raftLog) maybeAppend(prevIndex, prevTerm, committed uint64, ents []Entry) (lastNew, written uint64, ok bool) {
	if !l.matchTerm(prevIndex, prevTerm) {
		return 0, 0, false
	}
	lastNew = prevIndex + uint64(len(ents))
	if ci := l.findConflict(ents); ci != 0 {
		if ci <= l.committed {
			panic(fmt.Sprintf("raft: entry %d conflicts with committed entry (committed=%d)", ci, l.committed))
		}
		l.append(ents[ci-prevIndex-1:]...)
		written = ci
	}
	l.commitTo(min(committed, lastNew))
	return lastNew, written, true
}

// append adds ents to the log, first discarding any existing entries at or
// after ents[0].Index.
func (l *raftLog) append(ents ...Entry) {
	if len(ents) == 0 {
		return
	}
	first := ents[0].Index
	if first <= l.committed {
		panic(fmt.Sprintf("raft: appending at %d would overwrite committed entries (committed=%d)", first, l.committed))
	}
	if first > l.lastIndex()+1 {
		panic(fmt.Sprintf("raft: appending at %d leaves a gap after %d", first, l.lastIndex()))
	}
	keep := first - l.offset - 1
	if keep < uint64(len(l.entries)) {
		// Overwriting a suffix: limiting the capacity forces a fresh backing
		// array, so slices previously handed out in messages or Ready values
		// never observe the change.
		l.entries = append(l.entries[:keep:keep], ents...)
	} else {
		l.entries = append(l.entries, ents...)
	}
	if l.stabled >= first {
		l.stabled = first - 1
	}
}

func (l *raftLog) commitTo(i uint64) {
	if i <= l.committed {
		return
	}
	if i > l.lastIndex() {
		panic(fmt.Sprintf("raft: commit index %d beyond last index %d", i, l.lastIndex()))
	}
	l.committed = i
}

// unstable returns entries that have not yet been handed to the driver for
// persistence.
func (l *raftLog) unstable() []Entry {
	if l.stabled >= l.lastIndex() {
		return nil
	}
	return l.entries[l.stabled-l.offset : len(l.entries) : len(l.entries)]
}

func (l *raftLog) hasNextCommitted() bool { return l.committed > l.applied }

// nextCommitted returns committed entries that have not been applied.
func (l *raftLog) nextCommitted() []Entry {
	if l.committed <= l.applied || l.applied < l.offset {
		// Either nothing to apply, or a snapshot that jumps past applied is
		// still waiting to be applied by the driver.
		return nil
	}
	return l.entries[l.applied-l.offset : l.committed-l.offset : l.committed-l.offset]
}

// restore discards the whole log and starts over from a snapshot.
func (l *raftLog) restore(s *Snapshot) {
	l.offset = s.Index
	l.offsetTerm = s.Term
	l.entries = nil
	l.committed = s.Index
	l.stabled = s.Index
	// applied stays where it is until the driver applies the snapshot.
}

// compact drops entries up to and including i, which must be applied.
func (l *raftLog) compact(i uint64) error {
	if i <= l.offset {
		return ErrCompacted
	}
	if i > l.applied {
		return fmt.Errorf("raft: cannot compact to %d beyond applied index %d", i, l.applied)
	}
	t, err := l.term(i)
	if err != nil {
		return err
	}
	l.entries = append([]Entry(nil), l.entries[i-l.offset:]...)
	l.offset = i
	l.offsetTerm = t
	return nil
}
