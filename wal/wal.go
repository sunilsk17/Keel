// Package wal stores a replica's Raft state durably: a write-ahead log of
// entries and hard state in numbered segment files, plus the latest local
// snapshot in its own file.
//
// Each record is framed as
//
//	length  uint32, little endian: size of type and payload
//	crc     uint32, little endian: CRC-32C of type and payload
//	type    byte
//	payload
//
// Recovery replays the segments in order. A record that is cut short or
// fails its checksum at the end of the last segment is the remains of a
// write interrupted by a crash; it was never acknowledged, so the file is
// truncated there. The same damage anywhere else is reported as corruption.
//
// Snapshots taken locally are written to the snapshot file, after which
// segments that only hold compacted entries are deleted. Snapshots received
// from a leader are appended to the log as a record, which on replay
// discards every entry before it: a follower that installs a snapshot drops
// its whole log, and the log must say so in the same durable write.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"sort"

	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/wire"
)

const (
	recEntry     byte = 1
	recHardState byte = 2
	recSnapshot  byte = 3

	headerSize = 8
	// maxRecord bounds a record's size so that a corrupt length field cannot
	// trigger a huge allocation.
	maxRecord = 256 << 20

	snapFile = "snapshot"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt is returned when a log is damaged somewhere other than at its
// tail.
var ErrCorrupt = errors.New("wal: corrupt log")

// Options configure a WAL.
type Options struct {
	// SegmentSize is the size at which a new segment is started.
	SegmentSize int64
	// NoSync skips fsync. Only for tests and benchmarks that measure
	// everything but the disk.
	NoSync bool
}

// WAL is a durable replica.Storage. It is not safe for concurrent use.
type WAL struct {
	dir  string
	opts Options

	f       *os.File // current segment
	seq     uint64   // its sequence number
	size    int64
	buf     []byte
	hs      raft.HardState
	lastIdx uint64
	// segLast maps segment sequence numbers to the largest entry index they
	// hold, for deleting compacted segments.
	segLast map[uint64]uint64

	state raft.PersistentState
}

// Open opens the WAL in dir, creating it if needed, and recovers its state.
// If the directory holds no state, boot (if non-nil) is written as the
// initial state, which is how founding members bootstrap.
func Open(dir string, opts Options, boot *raft.PersistentState) (*WAL, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = 64 << 20
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	w := &WAL{dir: dir, opts: opts, segLast: make(map[uint64]uint64)}
	seqs, err := w.segments()
	if err != nil {
		return nil, err
	}
	if len(seqs) == 0 {
		if err := w.create(1); err != nil {
			return nil, err
		}
		w.state = raft.PersistentState{Snapshot: &raft.Snapshot{}}
		if boot != nil {
			rd := raft.Ready{HardState: boot.HardState, Entries: boot.Entries, MustSync: true}
			if err := w.Save(&rd); err != nil {
				return nil, err
			}
			w.state = raft.PersistentState{HardState: boot.HardState, Snapshot: &raft.Snapshot{}, Entries: slices.Clone(boot.Entries)}
		}
		return w, nil
	}
	if err := w.recover(seqs); err != nil {
		return nil, err
	}
	return w, nil
}

// State returns the state recovered by Open.
func (w *WAL) State() raft.PersistentState { return w.state }

// Close closes the current segment.
func (w *WAL) Close() error {
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

func segName(seq uint64) string { return fmt.Sprintf("wal-%016x.log", seq) }

func (w *WAL) segments() ([]uint64, error) {
	names, err := filepath.Glob(filepath.Join(w.dir, "wal-*.log"))
	if err != nil {
		return nil, err
	}
	var seqs []uint64
	for _, n := range names {
		var seq uint64
		if _, err := fmt.Sscanf(filepath.Base(n), "wal-%016x.log", &seq); err == nil {
			seqs = append(seqs, seq)
		}
	}
	slices.Sort(seqs)
	return seqs, nil
}

func (w *WAL) create(seq uint64) error {
	f, err := os.OpenFile(filepath.Join(w.dir, segName(seq)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if err := w.syncDir(); err != nil {
		f.Close()
		return err
	}
	w.f, w.seq, w.size = f, seq, 0
	return nil
}

func (w *WAL) syncDir() error {
	if w.opts.NoSync {
		return nil
	}
	d, err := os.Open(w.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// recover rebuilds the state from the snapshot file and the segments.
func (w *WAL) recover(seqs []uint64) error {
	snap, err := w.loadSnapshot()
	if err != nil {
		return err
	}
	st := raft.PersistentState{Snapshot: snap}
	var ents []raft.Entry
	for i, seq := range seqs {
		last := i == len(seqs)-1
		good, err := w.replay(seq, func(typ byte, payload []byte) error {
			r := wire.NewReader(payload)
			switch typ {
			case recEntry:
				e := r.Entry()
				if err := r.Done(); err != nil {
					return err
				}
				// Bytes alias the read buffer, which is discarded.
				e.Data = slices.Clone(e.Data)
				w.segLast[seq] = max(w.segLast[seq], e.Index)
				if e.Index <= st.Snapshot.Index {
					return nil
				}
				for len(ents) > 0 && ents[len(ents)-1].Index >= e.Index {
					ents = ents[:len(ents)-1]
				}
				if len(ents) > 0 && ents[len(ents)-1].Index+1 != e.Index {
					return fmt.Errorf("entry %d follows %d", e.Index, ents[len(ents)-1].Index)
				}
				if len(ents) == 0 && e.Index != st.Snapshot.Index+1 {
					// The entries before e were compacted into a snapshot whose
					// file is newer than this segment; they are skipped above.
					return fmt.Errorf("entry %d does not follow snapshot %d", e.Index, st.Snapshot.Index)
				}
				ents = append(ents, e)
			case recHardState:
				st.HardState = r.HardState()
				if err := r.Done(); err != nil {
					return err
				}
			case recSnapshot:
				s := r.Snapshot()
				if err := r.Done(); err != nil {
					return err
				}
				if s.Index > st.Snapshot.Index {
					s.Data = slices.Clone(s.Data)
					st.Snapshot = s
					ents = nil
				}
				w.segLast[seq] = max(w.segLast[seq], s.Index)
			default:
				return fmt.Errorf("unknown record type %d", typ)
			}
			return nil
		})
		if err != nil {
			if !last || !errors.Is(err, errTorn) {
				return fmt.Errorf("%w: segment %d: %v", ErrCorrupt, seq, err)
			}
			if err := os.Truncate(filepath.Join(w.dir, segName(seq)), good); err != nil {
				return err
			}
		}
		if last {
			f, err := os.OpenFile(filepath.Join(w.dir, segName(seq)), os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				return err
			}
			w.f, w.seq, w.size = f, seq, good
		}
	}
	st.Entries = ents
	w.hs = st.HardState
	w.lastIdx = st.Snapshot.Index
	if n := len(ents); n > 0 {
		w.lastIdx = ents[n-1].Index
	}
	w.state = st
	return nil
}

var errTorn = errors.New("torn record")

// replay calls fn for every intact record of a segment and returns the
// offset just past the last one. A damaged record ends the replay with an
// error wrapping errTorn.
func (w *WAL) replay(seq uint64, fn func(typ byte, payload []byte) error) (int64, error) {
	data, err := os.ReadFile(filepath.Join(w.dir, segName(seq)))
	if err != nil {
		return 0, err
	}
	off := int64(0)
	for off < int64(len(data)) {
		rest := data[off:]
		if len(rest) < headerSize {
			return off, fmt.Errorf("%w: short header at %d", errTorn, off)
		}
		n := binary.LittleEndian.Uint32(rest)
		sum := binary.LittleEndian.Uint32(rest[4:])
		if n == 0 || n > maxRecord || int64(n) > int64(len(rest)-headerSize) {
			return off, fmt.Errorf("%w: bad length %d at %d", errTorn, n, off)
		}
		body := rest[headerSize : headerSize+int(n)]
		if crc32.Checksum(body, crcTable) != sum {
			return off, fmt.Errorf("%w: checksum mismatch at %d", errTorn, off)
		}
		if err := fn(body[0], body[1:]); err != nil {
			return off, err
		}
		off += headerSize + int64(n)
	}
	return off, nil
}

func (w *WAL) append(typ byte, payload []byte) {
	start := len(w.buf)
	w.buf = append(w.buf, make([]byte, headerSize)...)
	w.buf = append(w.buf, typ)
	w.buf = append(w.buf, payload...)
	body := w.buf[start+headerSize:]
	binary.LittleEndian.PutUint32(w.buf[start:], uint32(len(body)))
	binary.LittleEndian.PutUint32(w.buf[start+4:], crc32.Checksum(body, crcTable))
}

// Save implements replica.Storage: it appends rd's snapshot, entries and
// hard state, and fsyncs if rd.MustSync is set.
func (w *WAL) Save(rd *raft.Ready) error {
	w.buf = w.buf[:0]
	if rd.Snapshot != nil {
		wr := wire.NewWriter(nil)
		wr.PutSnapshot(rd.Snapshot)
		w.append(recSnapshot, wr.Bytes())
		w.segLast[w.seq] = max(w.segLast[w.seq], rd.Snapshot.Index)
		w.lastIdx = rd.Snapshot.Index
	}
	for i := range rd.Entries {
		wr := wire.NewWriter(make([]byte, 0, 32+len(rd.Entries[i].Data)))
		wr.PutEntry(rd.Entries[i])
		w.append(recEntry, wr.Bytes())
		w.segLast[w.seq] = max(w.segLast[w.seq], rd.Entries[i].Index)
		w.lastIdx = rd.Entries[i].Index
	}
	if !rd.HardState.IsEmpty() {
		w.hs = rd.HardState
		w.putHardState()
	}
	if len(w.buf) == 0 {
		return nil
	}
	if _, err := w.f.Write(w.buf); err != nil {
		return err
	}
	w.size += int64(len(w.buf))
	if rd.MustSync && !w.opts.NoSync {
		if err := w.f.Sync(); err != nil {
			return err
		}
	}
	if w.size >= w.opts.SegmentSize {
		return w.rotate()
	}
	return nil
}

func (w *WAL) putHardState() {
	wr := wire.NewWriter(make([]byte, 0, 32))
	wr.PutHardState(w.hs)
	w.append(recHardState, wr.Bytes())
}

// rotate starts a new segment whose first record is the current hard
// state, so that older segments can be deleted without losing it.
func (w *WAL) rotate() error {
	if !w.opts.NoSync {
		if err := w.f.Sync(); err != nil {
			return err
		}
	}
	if err := w.f.Close(); err != nil {
		return err
	}
	if err := w.create(w.seq + 1); err != nil {
		return err
	}
	w.buf = w.buf[:0]
	w.putHardState()
	if _, err := w.f.Write(w.buf); err != nil {
		return err
	}
	w.size = int64(len(w.buf))
	if w.opts.NoSync {
		return nil
	}
	return w.f.Sync()
}

// SaveSnapshot implements replica.Storage: it atomically replaces the
// snapshot file and deletes segments that only hold entries the snapshot
// covers.
func (w *WAL) SaveSnapshot(s *raft.Snapshot) error {
	wr := wire.NewWriter(make([]byte, 0, 64+len(s.Data)))
	wr.PutSnapshot(s)
	body := append([]byte{recSnapshot}, wr.Bytes()...)
	out := make([]byte, headerSize, headerSize+len(body))
	binary.LittleEndian.PutUint32(out, uint32(len(body)))
	binary.LittleEndian.PutUint32(out[4:], crc32.Checksum(body, crcTable))
	out = append(out, body...)

	tmp := filepath.Join(w.dir, snapFile+".tmp")
	if err := w.writeFileSync(tmp, out); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(w.dir, snapFile)); err != nil {
		return err
	}
	if err := w.syncDir(); err != nil {
		return err
	}
	// A segment can go once every entry in it is covered and a later
	// segment exists to carry the hard state.
	seqs, err := w.segments()
	if err != nil {
		return err
	}
	for _, seq := range seqs {
		if seq == w.seq || w.segLast[seq] > s.Index {
			break
		}
		if err := os.Remove(filepath.Join(w.dir, segName(seq))); err != nil {
			return err
		}
		delete(w.segLast, seq)
	}
	return nil
}

func (w *WAL) writeFileSync(path string, data []byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if !w.opts.NoSync {
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	return f.Close()
}

func (w *WAL) loadSnapshot() (*raft.Snapshot, error) {
	data, err := os.ReadFile(filepath.Join(w.dir, snapFile))
	if errors.Is(err, os.ErrNotExist) {
		return &raft.Snapshot{}, nil
	}
	if err != nil {
		return nil, err
	}
	if len(data) < headerSize+1 {
		return nil, fmt.Errorf("%w: snapshot file too short", ErrCorrupt)
	}
	n := binary.LittleEndian.Uint32(data)
	sum := binary.LittleEndian.Uint32(data[4:])
	body := data[headerSize:]
	if int(n) != len(body) || crc32.Checksum(body, crcTable) != sum || body[0] != recSnapshot {
		return nil, fmt.Errorf("%w: snapshot file damaged", ErrCorrupt)
	}
	r := wire.NewReader(body[1:])
	s := r.Snapshot()
	if err := r.Done(); err != nil {
		return nil, fmt.Errorf("%w: snapshot: %v", ErrCorrupt, err)
	}
	s.Data = slices.Clone(s.Data)
	return s, nil
}

// Segments returns the names of the segment files, for tests and tools.
func (w *WAL) Segments() []string {
	seqs, _ := w.segments()
	out := make([]string, len(seqs))
	for i, s := range seqs {
		out[i] = segName(s)
	}
	sort.Strings(out)
	return out
}
