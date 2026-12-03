package client

import (
	"math/rand/v2"
	"testing"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/raft"
)

// TestStaleRedirectsDoNotTrapClients reproduces a schedule found by the
// simulator's correctness campaign. Nodes 4 to 7 were added and removed
// and are still running: node 6 names node 5 as leader, and the others know
// no leader. Trying servers in order after the one that failed sends a
// client from 5 to 6 and back again forever.
func TestStaleRedirectsDoNotTrapClients(t *testing.T) {
	ids := []raft.NodeID{1, 2, 3, 4, 5, 6, 7}
	answer := map[raft.NodeID]*api.Response{
		1: {Code: api.CodeNotLeader, Leader: 2},
		3: {Code: api.CodeNotLeader, Leader: 2},
		4: {Code: api.CodeNotLeader},
		5: {Code: api.CodeNotLeader},
		6: {Code: api.CodeNotLeader, Leader: 5},
		7: {Code: api.CodeNotLeader},
	}
	for seed := range uint64(100) {
		tg := NewTargets(ids, 5, rand.New(rand.NewPCG(seed, 0)))
		steps := 0
		for tg.Current() != 2 {
			if steps++; steps > 1000 {
				t.Fatalf("seed %d: client never reached the leader", seed)
			}
			tg.Switch(answer[tg.Current()], nil)
		}
	}
}

func TestSwitch(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	tg := NewTargets([]raft.NodeID{1, 2, 3, 4}, 0, rng)
	tg.Switch(&api.Response{Code: api.CodeNotLeader, Leader: 3}, nil)
	if tg.Current() != 3 {
		t.Fatalf("hint not followed: current = %d", tg.Current())
	}
	seen := map[raft.NodeID]int{}
	for range 1000 {
		tg.cur = 1
		tg.Switch(nil, func(id raft.NodeID) bool { return id == 4 })
		seen[tg.Current()]++
	}
	if seen[1] != 0 || seen[4] != 0 || seen[2] < 400 || seen[3] < 400 {
		t.Fatalf("random choices: %v", seen)
	}
	only := NewTargets([]raft.NodeID{1}, 0, rng)
	only.Switch(nil, nil)
	if only.Current() != 1 {
		t.Fatal("a single server must stay the target")
	}
}
