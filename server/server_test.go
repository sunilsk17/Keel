package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/sunilsk17/Keel/client"
	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/lincheck"
	"github.com/sunilsk17/Keel/raft"
)

// testCluster runs servers in-process on loopback addresses, each with its
// own data directory, so that nodes can be stopped and restarted from disk.
type testCluster struct {
	t       *testing.T
	peers   map[raft.NodeID]string
	clients map[raft.NodeID]string
	https   map[raft.NodeID]string
	dirs    map[raft.NodeID]string
	voters  []raft.NodeID
	servers map[raft.NodeID]*Server
}

// freeAddrs reserves n loopback ports. The listeners are closed before the
// servers bind them, which leaves a small window for another process to take
// a port; in practice the kernel does not hand them out again so soon.
func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	var lns []net.Listener
	var addrs []string
	for range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns = append(lns, ln)
		addrs = append(addrs, ln.Addr().String())
	}
	for _, ln := range lns {
		ln.Close()
	}
	return addrs
}

func newTestCluster(t *testing.T, nodes, voters int) *testCluster {
	t.Helper()
	addrs := freeAddrs(t, 3*nodes)
	tc := &testCluster{
		t: t, peers: map[raft.NodeID]string{}, clients: map[raft.NodeID]string{},
		https: map[raft.NodeID]string{}, dirs: map[raft.NodeID]string{}, servers: map[raft.NodeID]*Server{},
	}
	for i := range nodes {
		id := raft.NodeID(i + 1)
		tc.peers[id], tc.clients[id], tc.https[id] = addrs[3*i], addrs[3*i+1], addrs[3*i+2]
		tc.dirs[id] = t.TempDir()
		if i < voters {
			tc.voters = append(tc.voters, id)
		}
	}
	t.Cleanup(func() {
		for _, s := range tc.servers {
			s.Stop()
		}
	})
	return tc
}

func (tc *testCluster) config(id raft.NodeID) Config {
	cfg := DefaultConfig(id)
	cfg.Dir = tc.dirs[id]
	cfg.Peers = tc.peers
	cfg.Voters = tc.voters
	cfg.ClientAddr = tc.clients[id]
	cfg.HTTPAddr = tc.https[id]
	cfg.Tick = 2 * time.Millisecond
	cfg.Replica.ElectionTicks = 50
	cfg.Replica.HeartbeatTicks = 5
	cfg.NoSync = true
	return cfg
}

func (tc *testCluster) start(id raft.NodeID) *Server {
	tc.t.Helper()
	s, err := Start(tc.config(id))
	if err != nil {
		tc.t.Fatalf("start node %d: %v", id, err)
	}
	tc.servers[id] = s
	return s
}

func (tc *testCluster) startAll(ids ...raft.NodeID) {
	for _, id := range ids {
		tc.start(id)
	}
}

func (tc *testCluster) stop(id raft.NodeID) {
	tc.t.Helper()
	if err := tc.servers[id].Stop(); err != nil {
		tc.t.Fatalf("stop node %d: %v", id, err)
	}
	delete(tc.servers, id)
}

// leader waits until exactly one running server believes it leads.
func (tc *testCluster) leader() raft.NodeID {
	tc.t.Helper()
	var lead raft.NodeID
	waitFor(tc.t, 10*time.Second, "a leader", func() bool {
		lead = raft.None
		for id, s := range tc.servers {
			if s.Status().State == raft.StateLeader.String() {
				if lead != raft.None {
					return false
				}
				lead = id
			}
		}
		return lead != raft.None
	})
	return lead
}

func (tc *testCluster) client(policy client.RetryPolicy) *client.Client {
	tc.t.Helper()
	c, err := client.New(client.Config{Servers: tc.clients, Policy: policy})
	if err != nil {
		tc.t.Fatal(err)
	}
	tc.t.Cleanup(func() { c.Close() })
	return c
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// patient is a retry policy for tests: it outlasts an election.
func patient() client.RetryPolicy {
	p := client.Backoff()
	p.AttemptTimeout = 200 * time.Millisecond
	p.Deadline = 10 * time.Second
	return p
}

func TestClusterServesClients(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	tc.startAll(1, 2, 3)
	tc.leader()
	c := tc.client(patient())
	ctx := context.Background()

	if _, found, err := c.Get(ctx, "a"); err != nil || found {
		t.Fatalf("get missing key: found=%v err=%v", found, err)
	}
	if err := c.Put(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Append(ctx, "a", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if v, found, err := c.Get(ctx, "a"); err != nil || !found || string(v) != "12" {
		t.Fatalf("get a = %q found=%v err=%v", v, found, err)
	}
	swapped, cur, found, err := c.CAS(ctx, "a", []byte("nope"), []byte("3"))
	if err != nil || swapped || !found || string(cur) != "12" {
		t.Fatalf("mismatched cas: swapped=%v cur=%q found=%v err=%v", swapped, cur, found, err)
	}
	if swapped, _, _, err := c.CAS(ctx, "a", []byte("12"), []byte("3")); err != nil || !swapped {
		t.Fatalf("cas: swapped=%v err=%v", swapped, err)
	}
	if existed, err := c.Delete(ctx, "a"); err != nil || !existed {
		t.Fatalf("delete: existed=%v err=%v", existed, err)
	}
	if existed, err := c.Delete(ctx, "a"); err != nil || existed {
		t.Fatalf("second delete: existed=%v err=%v", existed, err)
	}

	// Every replica converges on the same applied index.
	waitFor(t, 5*time.Second, "replicas to converge", func() bool {
		a := tc.servers[1].Status().Applied
		return a > 0 && tc.servers[2].Status().Applied == a && tc.servers[3].Status().Applied == a
	})
}

func TestStatusEndpoint(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	tc.startAll(1, 2, 3)
	lead := tc.leader()
	waitFor(t, 5*time.Second, "status to name the leader", func() bool {
		var st Status
		resp, err := http.Get("http://" + tc.https[lead] + "/status")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		if json.NewDecoder(resp.Body).Decode(&st) != nil {
			return false
		}
		return st.ID == lead && st.State == "leader" && st.Leader == lead && len(st.Voters) == 3
	})
	follower := raft.NodeID(1)
	if follower == lead {
		follower = 2
	}
	resp, err := http.Post("http://"+tc.https[follower]+"/members?add=9", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("membership change on a follower: status %d", resp.StatusCode)
	}
}

func TestLeaderRestartRecoversFromLog(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	tc.startAll(1, 2, 3)
	old := tc.leader()
	c := tc.client(patient())
	ctx := context.Background()
	for i := range 200 {
		if err := c.Put(ctx, fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	before := tc.servers[old].Status().Applied

	tc.stop(old)
	if lead := tc.leader(); lead == old {
		t.Fatal("stopped node still leads")
	}
	for i := 200; i < 300; i++ {
		if err := c.Put(ctx, fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}

	s := tc.start(old)
	waitFor(t, 10*time.Second, "restarted node to catch up", func() bool {
		var max uint64
		for _, s := range tc.servers {
			max = maxU(max, s.Status().Applied)
		}
		return s.Status().Applied == max && s.Status().Applied > before
	})
	for _, i := range []int{0, 150, 299} {
		v, found, err := c.Get(ctx, fmt.Sprintf("k%d", i))
		if err != nil || !found || string(v) != fmt.Sprint(i) {
			t.Fatalf("k%d = %q found=%v err=%v", i, v, found, err)
		}
	}
}

func maxU(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

func TestSnapshotCatchesUpLaggingNode(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	start := func(id raft.NodeID) {
		cfg := tc.config(id)
		cfg.Replica.SnapshotEvery = 50
		s, err := Start(cfg)
		if err != nil {
			t.Fatal(err)
		}
		tc.servers[id] = s
	}
	start(1)
	start(2)
	start(3)
	lead := tc.leader()
	lag := lead%3 + 1
	tc.stop(lag)

	c := tc.client(patient())
	ctx := context.Background()
	for i := range 300 {
		if err := c.Put(ctx, fmt.Sprintf("k%d", i%40), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	start(lag)
	waitFor(t, 10*time.Second, "lagging node to catch up", func() bool {
		st := tc.servers[lag].Status()
		return st.Applied >= 300 && st.Applied == tc.servers[lead].Status().Applied
	})
	if n := tc.servers[lag].Status().Work.SnapshotsIn; n == 0 {
		t.Fatal("lagging node caught up without a snapshot")
	}
	v, _, err := c.Get(ctx, "k19")
	if err != nil || string(v) != "299" {
		t.Fatalf("k19 = %q err=%v", v, err)
	}
	// The snapshot survives a restart of the node that installed it.
	tc.stop(lag)
	start(lag)
	waitFor(t, 10*time.Second, "node to restart from its snapshot", func() bool {
		return tc.servers[lag].Status().Applied >= 300
	})
}

func TestMembershipChange(t *testing.T) {
	tc := newTestCluster(t, 4, 3)
	tc.startAll(1, 2, 3, 4)
	lead := tc.leader()
	c := tc.client(patient())
	ctx := context.Background()
	if err := c.Put(ctx, "x", []byte("before")); err != nil {
		t.Fatal(err)
	}

	if err := tc.servers[lead].ChangeMembership(raft.ConfChange{Type: raft.ConfChangeAddNode, Node: 4}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, "node 4 to join", func() bool {
		st := tc.servers[4].Status()
		return len(st.Voters) == 4 && st.Applied >= tc.servers[lead].Status().Commit
	})

	// Remove a follower and keep serving.
	victim := raft.NodeID(1)
	if victim == lead {
		victim = 2
	}
	waitFor(t, 10*time.Second, "removal to be accepted", func() bool {
		return tc.servers[tc.leader()].ChangeMembership(raft.ConfChange{Type: raft.ConfChangeRemoveNode, Node: victim}) == nil
	})
	waitFor(t, 10*time.Second, "removal to apply", func() bool {
		return len(tc.servers[4].Status().Voters) == 3
	})
	tc.stop(victim)
	if err := c.Put(ctx, "x", []byte("after")); err != nil {
		t.Fatal(err)
	}
	if v, _, err := c.Get(ctx, "x"); err != nil || string(v) != "after" {
		t.Fatalf("x = %q err=%v", v, err)
	}
	if err := tc.servers[tc.leader()].ChangeMembership(raft.ConfChange{Type: raft.ConfChangeAddNode, Node: 7}); err == nil {
		t.Fatal("added a node with no address")
	}
}

// TestLinearizableAcrossLeaderFailures runs concurrent clients against a
// cluster whose leader is repeatedly stopped and restarted, and checks the
// recorded history for linearizability.
func TestLinearizableAcrossLeaderFailures(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	tc := newTestCluster(t, 3, 3)
	tc.startAll(1, 2, 3)
	tc.leader()

	epoch := time.Now()
	stamp := func() int64 { return int64(time.Since(epoch)) }
	var mu sync.Mutex
	var history []lincheck.KVOp
	stop := make(chan struct{})
	var wg sync.WaitGroup
	const clients, keys = 6, 3
	for i := range clients {
		policy := client.Backoff()
		policy.AttemptTimeout = 100 * time.Millisecond
		policy.Deadline = 2 * time.Second
		c := tc.client(policy)
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(i), 7))
			last := map[string]string{}
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("k%d", rng.IntN(keys))
				val := fmt.Sprintf("c%d.%d", i, n)
				in := lincheck.KVInput{Key: key}
				switch p := rng.IntN(100); {
				case p < 30:
					in.Op = kv.OpGet
				case p < 55:
					in.Op, in.Value = kv.OpPut, val
				case p < 75:
					in.Op, in.Value = kv.OpAppend, "+"+val
				case p < 90:
					in.Op, in.Value, in.Expect = kv.OpCAS, val, last[key]
				default:
					in.Op = kv.OpDelete
				}
				call := stamp()
				res, err := c.Do(context.Background(), kv.Command{Op: in.Op, Key: key, Value: []byte(in.Value), Expect: []byte(in.Expect)})
				op := lincheck.KVOp{Client: i, Input: in, Call: call, Return: stamp()}
				switch {
				case errors.Is(err, client.ErrGaveUp), errors.Is(err, client.ErrClosed):
					op.Return = lincheck.Pending
				case err != nil:
					t.Error(err)
					return
				default:
					op.Output = lincheck.KVOutput{Status: res.Status, Value: string(res.Value)}
					if res.Status == kv.StatusOK && in.Op == kv.OpGet || res.Status == kv.StatusCASMismatch {
						last[key] = string(res.Value)
					} else if res.Status == kv.StatusOK && (in.Op == kv.OpPut || in.Op == kv.OpCAS) {
						last[key] = in.Value
					}
				}
				mu.Lock()
				history = append(history, op)
				mu.Unlock()
			}
		}()
	}

	for round := range 3 {
		time.Sleep(400 * time.Millisecond)
		lead := tc.leader()
		tc.stop(lead)
		time.Sleep(time.Duration(200+100*round) * time.Millisecond)
		tc.start(lead)
	}
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()

	pending := 0
	for _, op := range history {
		if op.Return == lincheck.Pending {
			pending++
		}
	}
	t.Logf("%d operations, %d pending", len(history), pending)
	if len(history)-pending < 100 {
		t.Fatalf("only %d operations completed", len(history)-pending)
	}
	rep := lincheck.CheckKV(history, 5_000_000)
	switch rep.Verdict {
	case lincheck.Violation:
		t.Fatalf("history of key %s is not linearizable:\n%s", rep.Key, lincheck.Describe(rep.Ops))
	case lincheck.Inconclusive:
		t.Logf("check of key %s was inconclusive", rep.Key)
	}
}
