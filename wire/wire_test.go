package wire

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/sunilsk17/Keel/raft"
)

func TestPrimitivesRoundTrip(t *testing.T) {
	w := NewWriter(nil)
	w.Uvarint(0)
	w.Uvarint(1<<64 - 1)
	w.Byte(7)
	w.Bool(true)
	w.Blob([]byte("hello"))
	w.Blob(nil)
	w.String("world")

	r := NewReader(w.Bytes())
	if r.Uvarint() != 0 || r.Uvarint() != 1<<64-1 || r.Byte() != 7 || !r.Bool() {
		t.Fatal("scalar mismatch")
	}
	if got := r.Blob(); !bytes.Equal(got, []byte("hello")) {
		t.Fatalf("blob=%q", got)
	}
	if got := r.Blob(); got != nil {
		t.Fatalf("empty blob decoded as %v", got)
	}
	if got := r.String(); got != "world" {
		t.Fatalf("string=%q", got)
	}
	if err := r.Done(); err != nil {
		t.Fatal(err)
	}
}

func TestReaderRejectsTruncatedAndTrailing(t *testing.T) {
	w := NewWriter(nil)
	w.Blob([]byte("abcdef"))
	b := w.Bytes()
	r := NewReader(b[:4])
	r.Blob()
	if r.Err() == nil {
		t.Fatal("truncated blob accepted")
	}
	r = NewReader(append(b, 0))
	r.Blob()
	if r.Done() == nil {
		t.Fatal("trailing byte accepted")
	}
	r = NewReader([]byte{2})
	r.Bool()
	if r.Err() == nil {
		t.Fatal("invalid bool accepted")
	}
}

func TestCountBoundsAllocation(t *testing.T) {
	w := NewWriter(nil)
	w.Uvarint(1 << 40) // claims a trillion elements
	r := NewReader(w.Bytes())
	if n := r.Count(1); n != 0 || r.Err() == nil {
		t.Fatalf("count=%d err=%v", n, r.Err())
	}
}

func sampleMessages() []raft.Message {
	return []raft.Message{
		{Type: raft.MsgVote, From: 1, To: 2, Term: 5, Index: 10, LogTerm: 4},
		{Type: raft.MsgAppResp, From: 2, To: 1, Term: 5, Index: 9, Reject: true, RejectHint: 7, LogTerm: 3},
		{Type: raft.MsgHeartbeat, From: 1, To: 3, Term: 5, Commit: 8, Context: 99},
		{Type: raft.MsgApp, From: 1, To: 2, Term: 5, Index: 9, LogTerm: 4, Commit: 9, Entries: []raft.Entry{
			{Term: 5, Index: 10, Type: raft.EntryNormal, Data: []byte("cmd")},
			{Term: 5, Index: 11, Type: raft.EntryConfChange, Data: raft.ConfChange{Type: raft.ConfChangeAddNode, Node: 4}.Encode()},
			{Term: 5, Index: 12},
		}},
		{Type: raft.MsgSnap, From: 1, To: 2, Term: 6, Snapshot: &raft.Snapshot{
			Index: 100, Term: 6, Conf: raft.ConfState{Voters: []raft.NodeID{1, 2, 3}}, Data: []byte("image"),
		}},
	}
}

func TestMessageRoundTrip(t *testing.T) {
	for _, m := range sampleMessages() {
		got, err := DecodeMessage(EncodeMessage(m))
		if err != nil {
			t.Fatalf("%v: %v", m, err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Fatalf("round trip changed message:\n got %+v\nwant %+v", got, m)
		}
	}
}

func FuzzDecodeMessage(f *testing.F) {
	for _, m := range sampleMessages() {
		f.Add(EncodeMessage(m))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := DecodeMessage(b)
		if err != nil {
			return
		}
		// Anything that decodes must re-encode to something that decodes to
		// the same message.
		again, err := DecodeMessage(EncodeMessage(m))
		if err != nil || !reflect.DeepEqual(again, m) {
			t.Fatalf("unstable round trip: %v %+v %+v", err, m, again)
		}
	})
}
