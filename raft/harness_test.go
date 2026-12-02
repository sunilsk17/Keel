package raft

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// memStorage mimics a durable store: it keeps exactly what the driver was told
// to persist.
type memStorage struct {
	hs   HardState
	snap *Snapshot
	ents []Entry
}

func (s *memStorage) persist(rd Ready) {
	if rd.Snapshot != nil {
		s.snap = rd.Snapshot
		s.ents = nil
	}
	if len(rd.Entries) > 0 {
		first := rd.Entries[0].Index
		kept := s.ents[:0:0]
		for _, e := range s.ents {
			if e.Index < first {
				kept = append(kept, e)
			}
		}
		s.ents = append(kept, rd.Entries...)
	}
	if !rd.HardState.IsEmpty() {
		s.hs = rd.HardState
	}
}

func (s *memStorage) compact(snap *Snapshot) {
	s.snap = snap
	kept := s.ents[:0:0]
	for _, e := range s.ents {
		if e.Index > snap.Index {
			kept = append(kept, e)
		}
	}
	s.ents = kept
}

func (s *memStorage) state() PersistentState {
	return PersistentState{HardState: s.hs, Snapshot: s.snap, Entries: slices.Clone(s.ents)}
}

type testNode struct {
	id      NodeID
	rn      *RawNode
	store   *memStorage
	cfg     Config
	applied []Entry
	reads   []ReadState
	soft    SoftState
	// snapApplied is the index of the last snapshot the "state machine"
	// restored.
	snapApplied uint64
}

// network is a synchronous, in-memory message bus for unit tests. Messages
// are delivered in FIFO order unless dropped by a cut link or a filter.
type network struct {
	t      *testing.T
	nodes  map[NodeID]*testNode
	ids    []NodeID
	cut    map[[2]NodeID]bool
	filter func(Message) bool
	queue  []Message
	seed   uint64
	// trace records every delivered message, for determinism checks.
	trace []string
}

func testConfig(id NodeID, seed uint64) Config {
	return Config{
		ID:              id,
		ElectionTick:    10,
		HeartbeatTick:   1,
		MaxInflightMsgs: 16,
		Rand:            rand.New(rand.NewPCG(seed, uint64(id))),
	}
}

func newNetwork(t *testing.T, n int, opts ...func(*Config)) *network {
	t.Helper()
	nw := &network{t: t, nodes: make(map[NodeID]*testNode), cut: make(map[[2]NodeID]bool), seed: 1}
	voters := make([]NodeID, n)
	for i := range voters {
		voters[i] = NodeID(i + 1)
	}
	for _, id := range voters {
		st := Bootstrap(voters)
		store := &memStorage{hs: st.HardState, snap: st.Snapshot, ents: st.Entries}
		nw.addNode(id, store, opts...)
	}
	return nw
}

func (nw *network) addNode(id NodeID, store *memStorage, opts ...func(*Config)) *testNode {
	nw.t.Helper()
	cfg := testConfig(id, nw.seed)
	for _, o := range opts {
		o(&cfg)
	}
	rn, err := NewRawNode(cfg, store.state())
	if err != nil {
		nw.t.Fatalf("NewRawNode(%d): %v", id, err)
	}
	tn := &testNode{id: id, rn: rn, store: store, cfg: cfg}
	if store.snap != nil {
		tn.snapApplied = store.snap.Index
	}
	nw.nodes[id] = tn
	if !slices.Contains(nw.ids, id) {
		nw.ids = append(nw.ids, id)
		slices.Sort(nw.ids)
	}
	return tn
}

// restart rebuilds a node from its durable state, discarding everything
// volatile.
func (nw *network) restart(id NodeID) *testNode {
	nw.t.Helper()
	old := nw.nodes[id]
	cfg := old.cfg
	rn, err := NewRawNode(cfg, old.store.state())
	if err != nil {
		nw.t.Fatalf("restart %d: %v", id, err)
	}
	tn := &testNode{id: id, rn: rn, store: old.store, cfg: cfg}
	if old.store.snap != nil {
		tn.snapApplied = old.store.snap.Index
	}
	nw.nodes[id] = tn
	nw.drain(id)
	return tn
}

// drain processes Ready values of one node until none remain.
func (nw *network) drain(id NodeID) {
	tn := nw.nodes[id]
	for i := 0; tn.rn.HasReady(); i++ {
		if i > 1000 {
			nw.t.Fatalf("node %d: Ready loop does not converge", id)
		}
		rd := tn.rn.Ready()
		tn.store.persist(rd)
		nw.queue = append(nw.queue, rd.Messages...)
		if rd.Snapshot != nil {
			tn.snapApplied = rd.Snapshot.Index
			tn.applied = nil
		}
		tn.applied = append(tn.applied, rd.CommittedEntries...)
		tn.reads = append(tn.reads, rd.ReadStates...)
		if rd.SoftState != nil {
			tn.soft = *rd.SoftState
		}
		tn.rn.Advance(rd)
	}
}

func (nw *network) linkCut(from, to NodeID) bool {
	return nw.cut[[2]NodeID{from, to}]
}

// deliver runs the network until no messages are in flight.
func (nw *network) deliver() {
	nw.t.Helper()
	for _, id := range nw.ids {
		nw.drain(id)
	}
	for steps := 0; len(nw.queue) > 0; steps++ {
		if steps > 100000 {
			nw.t.Fatal("network does not quiesce")
		}
		m := nw.queue[0]
		nw.queue = nw.queue[1:]
		to, ok := nw.nodes[m.To]
		if !ok || nw.linkCut(m.From, m.To) || (nw.filter != nil && !nw.filter(m)) {
			continue
		}
		nw.trace = append(nw.trace, m.String())
		if err := to.rn.Step(m); err != nil {
			nw.t.Fatalf("step %v: %v", m, err)
		}
		nw.drain(m.To)
	}
}

// tick advances every node by n ticks, delivering messages after each.
func (nw *network) tick(n int) {
	for range n {
		for _, id := range nw.ids {
			nw.nodes[id].rn.Tick()
		}
		nw.deliver()
	}
}

func (nw *network) isolate(id NodeID) {
	for _, other := range nw.ids {
		if other != id {
			nw.cut[[2]NodeID{id, other}] = true
			nw.cut[[2]NodeID{other, id}] = true
		}
	}
}

func (nw *network) heal() { nw.cut = make(map[[2]NodeID]bool) }

// leader returns the leader with the highest term, failing if two nodes lead
// in the same term.
func (nw *network) leader() NodeID {
	nw.t.Helper()
	var lead NodeID
	var term uint64
	byTerm := map[uint64]NodeID{}
	for _, id := range nw.ids {
		st := nw.nodes[id].rn.Status()
		if st.State != StateLeader {
			continue
		}
		if other, ok := byTerm[st.Term]; ok {
			nw.t.Fatalf("two leaders in term %d: %d and %d", st.Term, other, id)
		}
		byTerm[st.Term] = id
		if st.Term > term {
			lead, term = id, st.Term
		}
	}
	return lead
}

// waitLeader ticks until some node leads and the cluster is quiet.
func (nw *network) waitLeader() NodeID {
	nw.t.Helper()
	for range 200 {
		nw.tick(1)
		if l := nw.leader(); l != None {
			nw.tick(3)
			if l2 := nw.leader(); l2 != None {
				return l2
			}
		}
	}
	nw.t.Fatal("no leader elected")
	return None
}

func (nw *network) propose(id NodeID, data string) uint64 {
	nw.t.Helper()
	idx, _, err := nw.nodes[id].rn.Propose([]byte(data))
	if err != nil {
		nw.t.Fatalf("propose on %d: %v", id, err)
	}
	nw.deliver()
	return idx
}

// appliedData returns the non-empty payloads a node applied, in order.
func (tn *testNode) appliedData() []string {
	var out []string
	for _, e := range tn.applied {
		if e.Type == EntryNormal && len(e.Data) > 0 {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func (nw *network) status(id NodeID) Status { return nw.nodes[id].rn.Status() }

func entriesWithTerms(terms ...uint64) []Entry {
	ents := make([]Entry, len(terms))
	for i, t := range terms {
		ents[i] = Entry{Index: uint64(i + 1), Term: t, Data: []byte(fmt.Sprintf("e%d", i+1))}
	}
	return ents
}
