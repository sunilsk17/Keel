package wal

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/replica"
	"github.com/sunilsk17/Keel/wire"
)

func ents(term uint64, lo, hi uint64) []raft.Entry {
	var out []raft.Entry
	for i := lo; i <= hi; i++ {
		out = append(out, raft.Entry{Term: term, Index: i, Data: []byte(fmt.Sprintf("e%d.%d", term, i))})
	}
	return out
}

func open(t *testing.T, dir string, opts Options) *WAL {
	t.Helper()
	w, err := Open(dir, opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	return w
}

// sameState compares recovered states, treating nil and empty entry slices
// alike.
func sameState(a, b raft.PersistentState) bool {
	if a.HardState != b.HardState || !reflect.DeepEqual(a.Snapshot, b.Snapshot) || len(a.Entries) != len(b.Entries) {
		return false
	}
	for i := range a.Entries {
		if !reflect.DeepEqual(a.Entries[i], b.Entries[i]) {
			return false
		}
	}
	return true
}

func TestBootstrapAndReopen(t *testing.T) {
	dir := t.TempDir()
	boot := raft.Bootstrap([]raft.NodeID{1, 2, 3})
	w, err := Open(dir, Options{}, &boot)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Save(&raft.Ready{Entries: ents(2, 4, 6), HardState: raft.HardState{Term: 2, Vote: 1, Commit: 5}, MustSync: true}); err != nil {
		t.Fatal(err)
	}
	w.Close()
	got := open(t, dir, Options{}).State()
	want := raft.PersistentState{
		HardState: raft.HardState{Term: 2, Vote: 1, Commit: 5},
		Snapshot:  &raft.Snapshot{},
		Entries:   append(slices.Clone(boot.Entries), ents(2, 4, 6)...),
	}
	if !sameState(got, want) {
		t.Fatalf("recovered %+v\nwant %+v", got, want)
	}
	// A second Open with a boot state must not overwrite existing state.
	w2, err := Open(dir, Options{}, &boot)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if !sameState(w2.State(), want) {
		t.Fatal("bootstrap state overwrote an existing log")
	}
}

func TestOverwrittenSuffix(t *testing.T) {
	dir := t.TempDir()
	w := open(t, dir, Options{})
	w.Save(&raft.Ready{Entries: ents(1, 1, 10), MustSync: true})
	w.Save(&raft.Ready{Entries: ents(2, 6, 8), MustSync: true})
	w.Close()
	got := open(t, dir, Options{}).State().Entries
	want := append(ents(1, 1, 5), ents(2, 6, 8)...)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v", got)
	}
}

func TestTornTailIsTruncated(t *testing.T) {
	dir := t.TempDir()
	w := open(t, dir, Options{})
	w.Save(&raft.Ready{Entries: ents(1, 1, 3), HardState: raft.HardState{Term: 1, Commit: 2}, MustSync: true})
	w.Close()
	seg := filepath.Join(dir, w.Segments()[0])
	before, _ := os.ReadFile(seg)
	f, _ := os.OpenFile(seg, os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{40, 0, 0, 0, 1, 2, 3, 4, recEntry, 9, 9}) // a record cut short
	f.Close()

	w2 := open(t, dir, Options{})
	if got := w2.State().Entries; len(got) != 3 {
		t.Fatalf("recovered %d entries", len(got))
	}
	after, _ := os.ReadFile(seg)
	if !slices.Equal(before, after) {
		t.Fatal("torn tail not truncated")
	}
	// The log stays usable.
	if err := w2.Save(&raft.Ready{Entries: ents(1, 4, 4), MustSync: true}); err != nil {
		t.Fatal(err)
	}
	w2.Close()
	if got := open(t, dir, Options{}).State().Entries; len(got) != 4 {
		t.Fatalf("after append: %d entries", len(got))
	}
}

func TestCorruptionBeforeTailIsAnError(t *testing.T) {
	dir := t.TempDir()
	w := open(t, dir, Options{SegmentSize: 200})
	for i := uint64(1); i <= 60; i++ {
		w.Save(&raft.Ready{Entries: ents(1, i, i), MustSync: true})
	}
	w.Close()
	segs := w.Segments()
	if len(segs) < 3 {
		t.Fatalf("expected rotation, got %v", segs)
	}
	path := filepath.Join(dir, segs[0])
	data, _ := os.ReadFile(path)
	data[len(data)-3] ^= 0xff
	os.WriteFile(path, data, 0o644)
	if _, err := Open(dir, Options{}, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func TestSnapshotCompactsSegments(t *testing.T) {
	dir := t.TempDir()
	w := open(t, dir, Options{SegmentSize: 300})
	hs := raft.HardState{Term: 3, Vote: 2, Commit: 0}
	for i := uint64(1); i <= 40; i++ {
		hs.Commit = i
		w.Save(&raft.Ready{Entries: ents(3, i, i), HardState: hs, MustSync: true})
	}
	n := len(w.Segments())
	snap := &raft.Snapshot{Index: 30, Term: 3, Conf: raft.ConfState{Voters: []raft.NodeID{1, 2, 3}}, Data: []byte("state@30")}
	if err := w.SaveSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	if m := len(w.Segments()); m >= n {
		t.Fatalf("segments %d -> %d: nothing deleted", n, m)
	}
	w.Close()
	st := open(t, dir, Options{}).State()
	if !reflect.DeepEqual(st.Snapshot, snap) || st.HardState != hs {
		t.Fatalf("snapshot %+v hardstate %+v", st.Snapshot, st.HardState)
	}
	if !reflect.DeepEqual(st.Entries, ents(3, 31, 40)) {
		t.Fatalf("entries %v", st.Entries)
	}
}

func TestReceivedSnapshotDiscardsLog(t *testing.T) {
	dir := t.TempDir()
	w := open(t, dir, Options{})
	w.Save(&raft.Ready{Entries: ents(1, 1, 10), MustSync: true})
	snap := &raft.Snapshot{Index: 5, Term: 2, Data: []byte("leader state")}
	w.Save(&raft.Ready{Snapshot: snap, HardState: raft.HardState{Term: 2, Commit: 5}, MustSync: true})
	w.Save(&raft.Ready{Entries: ents(2, 6, 7), MustSync: true})
	w.Close()
	st := open(t, dir, Options{}).State()
	if !reflect.DeepEqual(st.Snapshot, snap) || !reflect.DeepEqual(st.Entries, ents(2, 6, 7)) {
		t.Fatalf("got snapshot %+v entries %v", st.Snapshot, st.Entries)
	}
}

// TestCrashAtAnyByte saves a random sequence of writes, then simulates a
// crash by cutting the log at every possible length. Recovery must yield
// exactly the state after the last record that is completely on disk. (A
// crash in the middle of a write may leave a prefix of its records; none of
// them was acknowledged, so any prefix is a valid state.)
func TestCrashAtAnyByte(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		rng := rand.New(rand.NewPCG(seed, 0))
		dir := t.TempDir()
		w := open(t, dir, Options{NoSync: true})
		var last uint64
		term := uint64(1)
		for range 40 {
			rd := raft.Ready{MustSync: true}
			switch rng.IntN(5) {
			case 0:
				if last > 2 {
					// A new leader replaces a suffix.
					term++
					from := last - uint64(rng.IntN(3))
					rd.Entries = ents(term, from, from+uint64(rng.IntN(3)))
				}
			case 1:
				rd.HardState = raft.HardState{Term: term, Vote: raft.NodeID(rng.IntN(4)), Commit: last / 2}
			default:
				rd.Entries = ents(term, last+1, last+1+uint64(rng.IntN(4)))
			}
			if len(rd.Entries) == 0 && rd.HardState.IsEmpty() {
				continue
			}
			if err := w.Save(&rd); err != nil {
				t.Fatal(err)
			}
			if n := len(rd.Entries); n > 0 {
				last = rd.Entries[n-1].Index
			}
		}
		w.Close()
		seg := filepath.Join(dir, w.Segments()[0])
		full, _ := os.ReadFile(seg)

		// Replay the records one at a time into a model, noting where each
		// one ends.
		model := replica.NewMemStorage(raft.PersistentState{})
		states := []raft.PersistentState{model.State()}
		ends := []int64{0}
		_, err := w.replay(1, func(typ byte, payload []byte) error {
			r := wire.NewReader(payload)
			switch typ {
			case recEntry:
				e := r.Entry()
				e.Data = slices.Clone(e.Data)
				model.Save(&raft.Ready{Entries: []raft.Entry{e}})
			case recHardState:
				model.Save(&raft.Ready{HardState: r.HardState()})
			}
			states = append(states, model.State())
			ends = append(ends, ends[len(ends)-1]+headerSize+1+int64(len(payload)))
			return r.Err()
		})
		if err != nil || ends[len(ends)-1] != int64(len(full)) {
			t.Fatalf("seed %d: replay %v, %d of %d bytes", seed, err, ends[len(ends)-1], len(full))
		}
		for cut := int64(0); cut <= int64(len(full)); cut++ {
			crashDir := t.TempDir()
			os.WriteFile(filepath.Join(crashDir, filepath.Base(seg)), full[:cut], 0o644)
			w2, err := Open(crashDir, Options{NoSync: true}, nil)
			if err != nil {
				t.Fatalf("seed %d cut %d: %v", seed, cut, err)
			}
			k := 0
			for k+1 < len(ends) && ends[k+1] <= cut {
				k++
			}
			want := states[k]
			want.Snapshot = &raft.Snapshot{}
			if got := w2.State(); !sameState(got, want) {
				t.Fatalf("seed %d cut %d: recovered %+v\nwant state after record %d: %+v", seed, cut, got, k, want)
			}
			w2.Close()
		}
	}
}

func TestReplicaStorageInterface(t *testing.T) {
	var _ replica.Storage = (*WAL)(nil)
}

func BenchmarkSaveNoSync(b *testing.B) {
	w, err := Open(b.TempDir(), Options{NoSync: true}, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()
	data := make([]byte, 128)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		e := []raft.Entry{{Term: 1, Index: uint64(i + 1), Data: data}}
		if err := w.Save(&raft.Ready{Entries: e, HardState: raft.HardState{Term: 1, Commit: uint64(i)}}); err != nil {
			b.Fatal(err)
		}
	}
}
