package client

import (
	"math/rand/v2"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/raft"
)

// Targets chooses the server a client sends its next attempt to, following
// the client behavior in Ongaro's Raft dissertation (§6.2): go to the
// leader a server names, and when there is no such hint, as after a
// timeout, try a randomly chosen server.
//
// The random choice matters for liveness. A server that has been removed
// from the cluster can still be running and still name a stale leader; a
// client that tried servers in a fixed order starting after the one that
// failed could be passed between two such servers forever. Redirect chains
// themselves end, because a hint names the leader of a term at least as
// high as the responder's, and a random choice reaches a current member
// with positive probability at every step.
type Targets struct {
	ids []raft.NodeID
	cur raft.NodeID
	rng *rand.Rand
}

// NewTargets returns a target chooser over ids that starts at ids[start]
// and draws its random choices from rng.
func NewTargets(ids []raft.NodeID, start int, rng *rand.Rand) *Targets {
	return &Targets{ids: ids, cur: ids[start%len(ids)], rng: rng}
}

// Current returns the server to send to.
func (t *Targets) Current() raft.NodeID { return t.cur }

// Switch picks the server for the next attempt after a failed one: the
// leader named in resp if it names a different server, otherwise a random
// server other than the current one. Servers for which skip returns true
// are never chosen; skip may be nil.
func (t *Targets) Switch(resp *api.Response, skip func(raft.NodeID) bool) {
	if resp != nil && resp.Leader != raft.None && resp.Leader != t.cur {
		t.cur = resp.Leader
		return
	}
	t.Random(skip)
}

// Random moves to a server chosen uniformly among the others for which
// skip returns false. It stays put if there is none.
func (t *Targets) Random(skip func(raft.NodeID) bool) {
	n := 0
	for _, id := range t.ids {
		if id != t.cur && (skip == nil || !skip(id)) {
			n++
		}
	}
	if n == 0 {
		return
	}
	k := t.rng.IntN(n)
	for _, id := range t.ids {
		if id != t.cur && (skip == nil || !skip(id)) {
			if k == 0 {
				t.cur = id
				return
			}
			k--
		}
	}
}
