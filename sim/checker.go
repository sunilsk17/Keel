package sim

import (
	"bytes"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/sunilsk17/Keel/raft"
)

// checker verifies Raft's safety properties while a simulation runs
// (Ongaro, "Consensus: Bridging Theory and Practice", Figure 3.2):
//
//   - Election safety: at most one leader per term.
//   - State machine safety: no two nodes apply different entries at the same
//     index. Snapshots must agree with the entries applied at their index.
//   - Leader completeness: a new leader's log contains every entry that any
//     node has applied.
//   - Log matching: if two logs hold an entry with the same index and term,
//     they are identical up to that index. Checked periodically by
//     comparing the logs of every pair of running nodes.
//
// Every applied entry is committed, so "applied anywhere" is a sound
// under-approximation of "committed".
type checker struct {
	c          *Cluster
	leaders    map[uint64]raft.NodeID
	applied    map[uint64]digest
	maxApplied uint64
	violations []string
}

type digest struct {
	term uint64
	typ  raft.EntryType
	sum  uint64
}

func entryDigest(e raft.Entry) digest {
	h := fnv.New64a()
	h.Write(e.Data)
	return digest{term: e.Term, typ: e.Type, sum: h.Sum64()}
}

const maxViolations = 20

func newChecker(c *Cluster) *checker {
	k := &checker{c: c, leaders: make(map[uint64]raft.NodeID), applied: make(map[uint64]digest)}
	c.OnApply(k.apply)
	c.OnRole(k.role)
	return k
}

func (k *checker) violate(format string, args ...any) {
	if len(k.violations) < maxViolations {
		msg := fmt.Sprintf("t=%v: ", k.c.Now()) + fmt.Sprintf(format, args...)
		k.violations = append(k.violations, msg)
	}
}

func (k *checker) apply(n *Node, e raft.Entry) {
	d := entryDigest(e)
	if prev, ok := k.applied[e.Index]; ok {
		if prev != d {
			k.violate("state machine safety: node %d applied index %d with term %d, another node applied term %d",
				n.id, e.Index, e.Term, prev.term)
		}
		return
	}
	k.applied[e.Index] = d
	k.maxApplied = max(k.maxApplied, e.Index)
}

func (k *checker) restored(n *Node, s *raft.Snapshot) {
	if prev, ok := k.applied[s.Index]; ok && prev.term != s.Term {
		k.violate("state machine safety: node %d installed snapshot at %d with term %d, entry applied there has term %d",
			n.id, s.Index, s.Term, prev.term)
	}
}

func (k *checker) role(n *Node, ss raft.SoftState, term uint64) {
	if ss.State != raft.StateLeader {
		return
	}
	if other, ok := k.leaders[term]; ok && other != n.id {
		k.violate("election safety: nodes %d and %d both leaders in term %d", other, n.id, term)
		return
	}
	k.leaders[term] = n.id
	// Leader completeness. Entries below the leader's first index were
	// compacted into its snapshot, which restored() has already checked.
	rn := n.rep.RawNode()
	first := rn.Status().FirstIdx
	for i := max(first, 1); i <= k.maxApplied; i++ {
		d, ok := k.applied[i]
		if !ok {
			continue
		}
		t, err := rn.Term(i)
		switch {
		case err != nil:
			k.violate("leader completeness: leader %d of term %d lacks committed entry %d (term %d): %v",
				n.id, term, i, d.term, err)
			return
		case t != d.term:
			k.violate("leader completeness: leader %d of term %d lacks committed entry %d (term %d), has term %d",
				n.id, term, i, d.term, t)
			return
		}
	}
}

// checkLogs compares the logs of every pair of running nodes.
func (k *checker) checkLogs() {
	var up []*Node
	for _, id := range k.c.ids {
		if n := k.c.nodes[id]; n.up {
			up = append(up, n)
		}
	}
	for i := range up {
		for j := i + 1; j < len(up); j++ {
			if err := logsMatch(up[i].rep.RawNode(), up[j].rep.RawNode()); err != nil {
				k.violate("log matching between nodes %d and %d: %v", up[i].id, up[j].id, err)
			}
		}
	}
}

// logsMatch checks the log matching property on the overlap of two logs:
// below the highest index where the terms agree, the entries must be
// identical.
func logsMatch(a, b *raft.RawNode) error {
	sa, sb := a.Status(), b.Status()
	lo := max(sa.FirstIdx, sb.FirstIdx)
	hi := min(sa.LastIndex, sb.LastIndex)
	if lo > hi {
		return nil
	}
	ea, err1 := a.Entries(lo, hi)
	eb, err2 := b.Entries(lo, hi)
	if err := errors.Join(err1, err2); err != nil {
		return err
	}
	top := -1
	for i := len(ea) - 1; i >= 0; i-- {
		if ea[i].Term == eb[i].Term {
			top = i
			break
		}
	}
	for i := 0; i <= top; i++ {
		x, y := ea[i], eb[i]
		if x.Term != y.Term || x.Type != y.Type || !bytes.Equal(x.Data, y.Data) {
			return fmt.Errorf("entries at %d differ (terms %d and %d) below matching index %d",
				x.Index, x.Term, y.Term, ea[top].Index)
		}
	}
	return nil
}
