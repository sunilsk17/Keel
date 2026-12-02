package raft

import (
	"errors"
	"testing"
)

func logWithTerms(terms ...uint64) *raftLog { return newLog(0, 0, entriesWithTerms(terms...)) }

func TestLogTermAndBounds(t *testing.T) {
	l := newLog(5, 2, []Entry{{Index: 6, Term: 2}, {Index: 7, Term: 3}})
	if l.firstIndex() != 6 || l.lastIndex() != 7 || l.lastTerm() != 3 {
		t.Fatalf("first=%d last=%d lastTerm=%d", l.firstIndex(), l.lastIndex(), l.lastTerm())
	}
	if tm, err := l.term(5); err != nil || tm != 2 {
		t.Fatalf("term(offset)=%d,%v", tm, err)
	}
	if _, err := l.term(4); !errors.Is(err, ErrCompacted) {
		t.Fatalf("term(4) err=%v", err)
	}
	if _, err := l.term(8); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("term(8) err=%v", err)
	}
}

func TestFindConflictByTerm(t *testing.T) {
	l := logWithTerms(1, 1, 2, 2, 5, 5, 5)
	for _, tc := range []struct {
		index, term     uint64
		wantIdx, wantTm uint64
	}{
		{7, 5, 7, 5},
		{7, 4, 4, 2},
		{7, 2, 4, 2},
		{7, 1, 2, 1},
		{7, 0, 0, 0},
		{3, 1, 2, 1},
		{9, 5, 9, 0}, // beyond the log: unknown term, possible match
	} {
		gi, gt := l.findConflictByTerm(tc.index, tc.term)
		if gi != tc.wantIdx || gt != tc.wantTm {
			t.Errorf("findConflictByTerm(%d,%d)=(%d,%d), want (%d,%d)", tc.index, tc.term, gi, gt, tc.wantIdx, tc.wantTm)
		}
	}
}

func TestMaybeAppend(t *testing.T) {
	t.Run("mismatch", func(t *testing.T) {
		l := logWithTerms(1, 1, 2)
		if _, _, ok := l.maybeAppend(3, 1, 0, nil); ok {
			t.Fatal("accepted mismatched prev term")
		}
	})
	t.Run("overwrite conflicting suffix", func(t *testing.T) {
		l := logWithTerms(1, 1, 2, 2)
		last, written, ok := l.maybeAppend(2, 1, 3, []Entry{{Index: 3, Term: 3}})
		if !ok || last != 3 || written != 3 || l.lastIndex() != 3 || l.lastTerm() != 3 {
			t.Fatalf("ok=%v last=%d written=%d log last=%d/%d", ok, last, written, l.lastIndex(), l.lastTerm())
		}
		if l.committed != 3 {
			t.Fatalf("committed=%d", l.committed)
		}
	})
	t.Run("existing entries untouched", func(t *testing.T) {
		l := logWithTerms(1, 1, 2, 2)
		_, written, ok := l.maybeAppend(1, 1, 0, []Entry{{Index: 2, Term: 1}})
		if !ok || written != 0 || l.lastIndex() != 4 {
			t.Fatalf("ok=%v written=%d last=%d", ok, written, l.lastIndex())
		}
	})
	t.Run("conflict with committed panics", func(t *testing.T) {
		l := logWithTerms(1, 1, 2)
		l.commitTo(3)
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic")
			}
		}()
		l.maybeAppend(1, 1, 0, []Entry{{Index: 2, Term: 9}})
	})
}

func TestAppendDoesNotMutateHandedOutSlices(t *testing.T) {
	l := logWithTerms(1, 1, 1)
	handed, _ := l.slice(1, 0, 0)
	l.append(Entry{Index: 2, Term: 2})
	if handed[1].Term != 1 {
		t.Fatal("overwriting the log changed a previously returned slice")
	}
}

func TestSliceLimits(t *testing.T) {
	l := newLog(0, 0, []Entry{
		{Index: 1, Term: 1, Data: make([]byte, 10)},
		{Index: 2, Term: 1, Data: make([]byte, 10)},
		{Index: 3, Term: 1, Data: make([]byte, 10)},
	})
	if ents, _ := l.slice(1, 2, 0); len(ents) != 2 {
		t.Fatalf("count limit: got %d", len(ents))
	}
	if ents, _ := l.slice(1, 0, 15); len(ents) != 1 {
		t.Fatalf("byte limit: got %d", len(ents))
	}
	if ents, _ := l.slice(1, 0, 1); len(ents) != 1 {
		t.Fatal("byte limit must still return one entry")
	}
	if ents, err := l.slice(4, 0, 0); err != nil || len(ents) != 0 {
		t.Fatalf("slice past end: %v %v", ents, err)
	}
	if _, err := l.slice(5, 0, 0); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err=%v", err)
	}
}

func TestCompact(t *testing.T) {
	l := logWithTerms(1, 2, 3, 4)
	l.commitTo(3)
	l.applied = 3
	if err := l.compact(4); err == nil {
		t.Fatal("compacted beyond applied")
	}
	if err := l.compact(2); err != nil {
		t.Fatal(err)
	}
	if l.firstIndex() != 3 || l.offsetTerm != 2 || l.lastIndex() != 4 {
		t.Fatalf("first=%d offsetTerm=%d last=%d", l.firstIndex(), l.offsetTerm, l.lastIndex())
	}
	if err := l.compact(2); !errors.Is(err, ErrCompacted) {
		t.Fatalf("err=%v", err)
	}
}

func TestUnstableTracksTruncation(t *testing.T) {
	l := logWithTerms(1, 1, 1)
	if len(l.unstable()) != 0 {
		t.Fatal("restored entries should be stable")
	}
	l.append(Entry{Index: 2, Term: 2})
	u := l.unstable()
	if len(u) != 1 || u[0].Index != 2 || l.stabled != 1 {
		t.Fatalf("unstable=%v stabled=%d", u, l.stabled)
	}
}

func TestInflights(t *testing.T) {
	in := newInflights(3)
	in.add(1)
	in.add(2)
	in.add(3)
	if !in.full() {
		t.Fatal("not full")
	}
	in.freeLE(2)
	if in.count != 1 {
		t.Fatalf("count=%d", in.count)
	}
	in.add(4)
	in.add(5)
	in.freeFirst()
	in.freeLE(4)
	if in.count != 1 || in.buf[in.start] != 5 {
		t.Fatalf("count=%d head=%d", in.count, in.buf[in.start])
	}
}

func TestProgressTransitions(t *testing.T) {
	p := newProgress(5, 4)
	if p.state != stateProbe || p.isPaused() {
		t.Fatal("fresh progress should probe and not be paused")
	}
	p.sentEntries(4, 0)
	if !p.isPaused() {
		t.Fatal("probe not paused after send")
	}
	if p.maybeDecrTo(9, 2) {
		t.Fatal("accepted stale rejection")
	}
	if !p.maybeDecrTo(4, 2) || p.next != 3 || p.isPaused() {
		t.Fatalf("next=%d paused=%v", p.next, p.isPaused())
	}
	p.maybeUpdate(3)
	p.becomeReplicate()
	for i := uint64(4); i < 8; i++ {
		p.sentEntries(i, 1)
	}
	if !p.isPaused() || p.next != 8 {
		t.Fatalf("next=%d paused=%v", p.next, p.isPaused())
	}
	if p.maybeDecrTo(3, 0) {
		t.Fatal("rejection at or below match is stale in replicate state")
	}
	p.becomeSnapshot(20)
	if !p.isPaused() {
		t.Fatal("snapshot state must pause")
	}
	p.becomeProbe()
	if p.next != 21 {
		t.Fatalf("after snapshot, next=%d want 21", p.next)
	}
}
