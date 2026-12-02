package kv

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"
)

func cmd(client, seq, ack uint64, op Op, key, val string) Command {
	return Command{ClientID: client, Seq: seq, Ack: ack, Op: op, Key: key, Value: []byte(val)}
}

func TestOperations(t *testing.T) {
	s := New(DefaultLimits)
	steps := []struct {
		c    Command
		want Result
	}{
		{cmd(1, 1, 1, OpGet, "k", ""), Result{Status: StatusNotFound}},
		{cmd(1, 2, 2, OpPut, "k", "a"), Result{Status: StatusOK}},
		{cmd(1, 3, 3, OpAppend, "k", "b"), Result{Status: StatusOK}},
		{cmd(1, 4, 4, OpGet, "k", ""), Result{Status: StatusOK, Value: []byte("ab")}},
		{Command{ClientID: 1, Seq: 5, Ack: 5, Op: OpCAS, Key: "k", Expect: []byte("zz"), Value: []byte("c")}, Result{Status: StatusCASMismatch, Value: []byte("ab")}},
		{Command{ClientID: 1, Seq: 6, Ack: 6, Op: OpCAS, Key: "k", Expect: []byte("ab"), Value: []byte("c")}, Result{Status: StatusOK}},
		{Command{ClientID: 1, Seq: 7, Ack: 7, Op: OpCAS, Key: "missing", Expect: nil, Value: []byte("c")}, Result{Status: StatusNotFound}},
		{cmd(1, 8, 8, OpDelete, "k", ""), Result{Status: StatusOK}},
		{cmd(1, 9, 9, OpDelete, "k", ""), Result{Status: StatusNotFound}},
		{cmd(1, 10, 10, OpAppend, "n", "x"), Result{Status: StatusOK}},
	}
	for i, st := range steps {
		got, dup := s.Apply(uint64(i+1), st.c)
		if dup || !reflect.DeepEqual(got, st.want) {
			t.Fatalf("step %d (%v): got %+v dup=%v, want %+v", i, st.c.Op, got, dup, st.want)
		}
	}
	if r := s.Get("n"); string(r.Value) != "x" {
		t.Fatalf("get n = %+v", r)
	}
}

func TestDuplicateExecutesOnce(t *testing.T) {
	s := New(DefaultLimits)
	first, _ := s.Apply(1, cmd(7, 1, 1, OpAppend, "k", "x"))
	again, dup := s.Apply(2, cmd(7, 1, 1, OpAppend, "k", "x"))
	if !dup || !reflect.DeepEqual(first, again) {
		t.Fatalf("dup=%v first=%+v again=%+v", dup, first, again)
	}
	if v := s.Get("k").Value; string(v) != "x" {
		t.Fatalf("value %q after duplicate append", v)
	}
	if s.Duplicates != 1 {
		t.Fatalf("Duplicates=%d", s.Duplicates)
	}
}

func TestOutOfOrderSequencesAndAckGC(t *testing.T) {
	s := New(DefaultLimits)
	// A client with several requests in flight; they commit out of order.
	s.Apply(1, cmd(3, 2, 1, OpPut, "b", "2"))
	s.Apply(2, cmd(3, 1, 1, OpPut, "a", "1"))
	if _, ok := s.Cached(3, 1); !ok {
		t.Fatal("result for seq 1 missing")
	}
	// The client has received both results and acknowledges them.
	s.Apply(3, cmd(3, 3, 3, OpPut, "c", "3"))
	if r, ok := s.Cached(3, 1); !ok || r.Status != StatusStale {
		t.Fatalf("seq 1 after ack: %+v %v", r, ok)
	}
	if n := len(s.sessions[3].results); n != 1 {
		t.Fatalf("session retains %d results, want 1", n)
	}
	// A delayed duplicate below the watermark must not re-execute.
	r, dup := s.Apply(4, cmd(3, 1, 1, OpPut, "a", "overwrite"))
	if !dup || r.Status != StatusStale || string(s.Get("a").Value) != "1" {
		t.Fatalf("stale duplicate: %+v dup=%v a=%q", r, dup, s.Get("a").Value)
	}
}

func TestSnapshotRoundTripAndDeterminism(t *testing.T) {
	a, b := New(DefaultLimits), New(DefaultLimits)
	for i := range 50 {
		c := cmd(uint64(i%7+1), uint64(i/7+1), 1, OpPut, fmt.Sprintf("k%d", i%13), fmt.Sprint(i))
		a.Apply(uint64(i+1), c)
		b.Apply(uint64(i+1), c)
	}
	if !bytes.Equal(a.Snapshot(), b.Snapshot()) {
		t.Fatal("identical histories produced different snapshots")
	}
	c := New(DefaultLimits)
	if err := c.Restore(a.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if !c.Equal(a) || c.Applied() != 50 {
		t.Fatal("restored store differs")
	}
	// The session table is part of the snapshot: a retry after restore is
	// recognised as a duplicate.
	if _, dup := c.Apply(51, cmd(1, 1, 1, OpPut, "k0", "again")); !dup {
		t.Fatal("restored store re-executed a completed command")
	}
	if err := c.Restore(a.Snapshot()[:10]); err == nil {
		t.Fatal("truncated snapshot accepted")
	}
}

func TestSessionEvictionIsDeterministic(t *testing.T) {
	limits := Limits{MaxSessions: 3, MaxResultsPerSession: 2}
	s := New(limits)
	for i := uint64(1); i <= 5; i++ {
		s.Apply(i, cmd(i, 1, 1, OpPut, "k", "v"))
	}
	if len(s.sessions) != 3 {
		t.Fatalf("%d sessions", len(s.sessions))
	}
	for _, gone := range []uint64{1, 2} {
		if _, ok := s.sessions[gone]; ok {
			t.Fatalf("session %d should have been evicted", gone)
		}
	}
	for seq := uint64(1); seq <= 4; seq++ {
		s.Apply(10+seq, cmd(5, seq, 1, OpPut, "k", "v"))
	}
	if n := len(s.sessions[5].results); n != 2 {
		t.Fatalf("results per session=%d, want 2", n)
	}
}

func TestCommandCodec(t *testing.T) {
	c := Command{ClientID: 9, Seq: 3, Ack: 2, Op: OpCAS, Key: "key", Value: []byte("new"), Expect: []byte("old")}
	got, err := DecodeCommand(c.Encode())
	if err != nil || !reflect.DeepEqual(got, c) {
		t.Fatalf("got %+v err=%v", got, err)
	}
	if _, err := DecodeCommand([]byte{1, 2}); err == nil {
		t.Fatal("decoded garbage")
	}
	bad := c
	bad.Op = 99
	if _, err := DecodeCommand(bad.Encode()); err == nil {
		t.Fatal("decoded unknown op")
	}
}

func FuzzRestore(f *testing.F) {
	s := New(DefaultLimits)
	s.Apply(1, cmd(1, 1, 1, OpPut, "a", "b"))
	f.Add(s.Snapshot())
	f.Fuzz(func(t *testing.T, b []byte) {
		st := New(DefaultLimits)
		if err := st.Restore(b); err != nil {
			return
		}
		again := New(DefaultLimits)
		if err := again.Restore(st.Snapshot()); err != nil || !again.Equal(st) {
			t.Fatalf("restore of re-encoded snapshot failed: %v", err)
		}
	})
}
