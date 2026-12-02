package wire

import (
	"fmt"

	"github.com/sunilsk17/Keel/raft"
)

// PutEntry encodes a log entry.
func (w *Writer) PutEntry(e raft.Entry) {
	w.Uvarint(e.Term)
	w.Uvarint(e.Index)
	w.Byte(byte(e.Type))
	w.Blob(e.Data)
}

// Entry decodes a log entry.
func (r *Reader) Entry() raft.Entry {
	e := raft.Entry{Term: r.Uvarint(), Index: r.Uvarint(), Type: raft.EntryType(r.Byte()), Data: r.Blob()}
	if e.Type != raft.EntryNormal && e.Type != raft.EntryConfChange {
		r.fail(fmt.Errorf("wire: unknown entry type %d", e.Type))
	}
	return e
}

// PutHardState encodes a HardState.
func (w *Writer) PutHardState(hs raft.HardState) {
	w.Uvarint(hs.Term)
	w.Uvarint(uint64(hs.Vote))
	w.Uvarint(hs.Commit)
}

// HardState decodes a HardState.
func (r *Reader) HardState() raft.HardState {
	return raft.HardState{Term: r.Uvarint(), Vote: raft.NodeID(r.Uvarint()), Commit: r.Uvarint()}
}

// PutConf encodes a membership.
func (w *Writer) PutConf(c raft.ConfState) {
	w.Uvarint(uint64(len(c.Voters)))
	for _, v := range c.Voters {
		w.Uvarint(uint64(v))
	}
}

// Conf decodes a membership.
func (r *Reader) Conf() raft.ConfState {
	n := r.Count(1)
	var c raft.ConfState
	for range n {
		c.Voters = append(c.Voters, raft.NodeID(r.Uvarint()))
	}
	return c
}

// PutSnapshot encodes a snapshot.
func (w *Writer) PutSnapshot(s *raft.Snapshot) {
	w.Uvarint(s.Index)
	w.Uvarint(s.Term)
	w.PutConf(s.Conf)
	w.Blob(s.Data)
}

// Snapshot decodes a snapshot.
func (r *Reader) Snapshot() *raft.Snapshot {
	return &raft.Snapshot{Index: r.Uvarint(), Term: r.Uvarint(), Conf: r.Conf(), Data: r.Blob()}
}

// minEntrySize is the smallest possible encoded entry: three one-byte
// varints, the type byte and an empty blob length.
const minEntrySize = 5

// PutMessage encodes a peer message.
func (w *Writer) PutMessage(m raft.Message) {
	w.Byte(byte(m.Type))
	w.Uvarint(uint64(m.From))
	w.Uvarint(uint64(m.To))
	w.Uvarint(m.Term)
	w.Uvarint(m.LogTerm)
	w.Uvarint(m.Index)
	w.Uvarint(m.Commit)
	w.Bool(m.Reject)
	w.Uvarint(m.RejectHint)
	w.Uvarint(m.Context)
	w.Uvarint(uint64(len(m.Entries)))
	for _, e := range m.Entries {
		w.PutEntry(e)
	}
	w.Bool(m.Snapshot != nil)
	if m.Snapshot != nil {
		w.PutSnapshot(m.Snapshot)
	}
}

// Message decodes a peer message.
func (r *Reader) Message() raft.Message {
	m := raft.Message{
		Type:       raft.MessageType(r.Byte()),
		From:       raft.NodeID(r.Uvarint()),
		To:         raft.NodeID(r.Uvarint()),
		Term:       r.Uvarint(),
		LogTerm:    r.Uvarint(),
		Index:      r.Uvarint(),
		Commit:     r.Uvarint(),
		Reject:     r.Bool(),
		RejectHint: r.Uvarint(),
		Context:    r.Uvarint(),
	}
	if n := r.Count(minEntrySize); n > 0 {
		m.Entries = make([]raft.Entry, n)
		for i := range m.Entries {
			m.Entries[i] = r.Entry()
		}
	}
	if r.Bool() {
		m.Snapshot = r.Snapshot()
	}
	return m
}

// EncodeMessage returns the encoding of m.
func EncodeMessage(m raft.Message) []byte {
	w := NewWriter(make([]byte, 0, 64))
	w.PutMessage(m)
	return w.Bytes()
}

// DecodeMessage decodes a message produced by EncodeMessage.
func DecodeMessage(b []byte) (raft.Message, error) {
	r := NewReader(b)
	m := r.Message()
	return m, r.Done()
}
