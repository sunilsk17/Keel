package replica

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/keel"
	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/raft"
)

// cluster is a minimal synchronous runtime: every iteration processes all
// inboxes, delivers messages instantly and ticks everyone once.
type cluster struct {
	t        *testing.T
	ids      []raft.NodeID
	reps     map[raft.NodeID]*Replica
	stores   map[raft.NodeID]*MemStorage
	inboxes  map[raft.NodeID]*Inbox
	cfgs     map[raft.NodeID]Config
	now      time.Duration
	isolated map[raft.NodeID]bool
}

func newCluster(t *testing.T, n int, mod func(*Config)) *cluster {
	c := &cluster{t: t, reps: map[raft.NodeID]*Replica{}, stores: map[raft.NodeID]*MemStorage{},
		inboxes: map[raft.NodeID]*Inbox{}, cfgs: map[raft.NodeID]Config{}, isolated: map[raft.NodeID]bool{}}
	for i := 1; i <= n; i++ {
		c.ids = append(c.ids, raft.NodeID(i))
	}
	for _, id := range c.ids {
		cfg := DefaultConfig(id)
		cfg.ElectionTicks, cfg.HeartbeatTicks = 10, 1
		cfg.SnapshotEvery = 0
		if mod != nil {
			mod(&cfg)
		}
		st := NewMemStorage(raft.Bootstrap(c.ids))
		rep, err := New(cfg, st, st.State())
		if err != nil {
			t.Fatal(err)
		}
		c.reps[id], c.stores[id], c.cfgs[id] = rep, st, cfg
		disc := FIFO
		if cfg.Keel.Priority {
			disc = Priority
		}
		c.inboxes[id] = NewInbox(disc, 0)
	}
	return c
}

func (c *cluster) restart(id raft.NodeID) {
	rep, err := New(c.cfgs[id], c.stores[id], c.stores[id].State())
	if err != nil {
		c.t.Fatal(err)
	}
	c.reps[id] = rep
}

// step runs one iteration on every node.
func (c *cluster) step() {
	c.now += time.Millisecond
	for _, id := range c.ids {
		rep := c.reps[id]
		in := c.inboxes[id]
		for {
			ev, ok := in.Pop()
			if !ok {
				break
			}
			if ev.Peer != nil {
				if err := rep.Step(*ev.Peer); err != nil {
					c.t.Fatal(err)
				}
			} else {
				rep.HandleRequest(*ev.Client, c.now)
			}
		}
		rep.Tick(c.now)
		msgs, err := rep.Process(c.now)
		if err != nil {
			c.t.Fatal(err)
		}
		for _, m := range msgs {
			if c.isolated[m.From] || c.isolated[m.To] {
				continue
			}
			c.inboxes[m.To].Push(Event{Peer: &m})
		}
	}
}

func (c *cluster) run(n int) {
	for range n {
		c.step()
	}
}

func (c *cluster) leader() *Replica {
	for range 200 {
		for _, id := range c.ids {
			if c.reps[id].IsLeader() && !c.isolated[id] {
				return c.reps[id]
			}
		}
		c.step()
	}
	c.t.Fatal("no leader")
	return nil
}

type collector struct{ resps []api.Response }

func (col *collector) reply(r api.Response) { col.resps = append(col.resps, r) }

func (c *cluster) send(to raft.NodeID, req api.Request, col *collector) {
	c.inboxes[to].Push(Event{Client: &ClientRequest{Req: req, Arrival: c.now, Reply: col.reply}})
}

func write(id, client, seq uint64, key, val string) api.Request {
	return api.Request{ID: id, Command: kv.Command{ClientID: client, Seq: seq, Ack: seq, Op: kv.OpPut, Key: key, Value: []byte(val)}}
}

func TestWriteThenRead(t *testing.T) {
	c := newCluster(t, 3, nil)
	lead := c.leader()
	col := &collector{}
	c.send(lead.ID(), write(1, 7, 1, "k", "v"), col)
	c.run(3)
	c.send(lead.ID(), api.Request{ID: 2, Command: kv.Command{ClientID: 7, Seq: 2, Ack: 2, Op: kv.OpGet, Key: "k"}}, col)
	c.run(3)
	if len(col.resps) != 2 {
		t.Fatalf("responses %+v", col.resps)
	}
	if r := col.resps[1]; r.Code != api.CodeOK || string(r.Result.Value) != "v" {
		t.Fatalf("read returned %+v", r)
	}
	for _, id := range c.ids {
		if got := string(c.reps[id].Store().Get("k").Value); got != "v" {
			t.Fatalf("replica %d has %q", id, got)
		}
	}
}

func TestFollowerRedirects(t *testing.T) {
	c := newCluster(t, 3, nil)
	lead := c.leader()
	c.run(3)
	for _, id := range c.ids {
		if id == lead.ID() {
			continue
		}
		col := &collector{}
		c.send(id, write(1, 1, 1, "k", "v"), col)
		c.run(1)
		if len(col.resps) != 1 || col.resps[0].Code != api.CodeNotLeader || col.resps[0].Leader != lead.ID() {
			t.Fatalf("follower %d answered %+v", id, col.resps)
		}
	}
}

func TestRetryIsDeduplicated(t *testing.T) {
	for _, coalesce := range []bool{false, true} {
		t.Run(fmt.Sprint("coalesce=", coalesce), func(t *testing.T) {
			c := newCluster(t, 3, func(cfg *Config) { cfg.Keel.Coalesce = coalesce })
			lead := c.leader()
			col := &collector{}
			req := api.Request{ID: 1, Command: kv.Command{ClientID: 5, Seq: 1, Ack: 1, Op: kv.OpAppend, Key: "k", Value: []byte("x")}}
			c.send(lead.ID(), req, col)
			req.ID = 2
			c.send(lead.ID(), req, col) // retry before the first copy commits
			c.run(3)
			req.ID = 3
			c.send(lead.ID(), req, col) // retry after it committed
			c.run(3)
			if len(col.resps) != 3 {
				t.Fatalf("got %d responses", len(col.resps))
			}
			if v := string(lead.Store().Get("k").Value); v != "x" {
				t.Fatalf("value %q: retry executed twice", v)
			}
			w := lead.Work()
			if coalesce && (w.Proposed != 1 || w.Coalesced != 1 || w.CacheHits != 1) {
				t.Fatalf("coalescing should propose once: %+v", w)
			}
			if !coalesce && (w.Proposed != 3 || w.DupApplied != 2) {
				t.Fatalf("baseline should log every copy: %+v", w)
			}
		})
	}
}

func TestDeadlineDrop(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.Keel.Deadline = true })
	lead := c.leader()
	col := &collector{}
	req := write(1, 1, 1, "k", "v")
	req.Budget = 5 * time.Millisecond
	c.inboxes[lead.ID()].Push(Event{Client: &ClientRequest{Req: req, Arrival: c.now - 10*time.Millisecond, Reply: col.reply}})
	c.run(3)
	if len(col.resps) != 0 || lead.Work().Dropped != 1 || lead.Work().Proposed != 0 {
		t.Fatalf("expired request not dropped: resps=%v work=%+v", col.resps, lead.Work())
	}
}

func TestAdmissionRejectsStaleQueueEntries(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.Keel = keel.Full() })
	lead := c.leader()
	col := &collector{}
	c.inboxes[lead.ID()].Push(Event{Client: &ClientRequest{Req: write(1, 1, 1, "k", "v"), Arrival: c.now - time.Second, Reply: col.reply}})
	c.run(1)
	if len(col.resps) != 1 || col.resps[0].Code != api.CodeOverloaded || col.resps[0].RetryAfter <= 0 {
		t.Fatalf("got %+v", col.resps)
	}
}

func TestAdmissionInflightLimit(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) {
		cfg.Keel = keel.Full()
		cfg.Keel.InitialLimit = 4
		cfg.Keel.MinLimit = 4
	})
	lead := c.leader()
	c.run(2)
	col := &collector{}
	for i := range 10 {
		c.send(lead.ID(), write(uint64(i+1), 1, uint64(i+1), fmt.Sprint(i), "v"), col)
	}
	c.run(3)
	rejected, ok := 0, 0
	for _, r := range col.resps {
		switch r.Code {
		case api.CodeOverloaded:
			rejected++
		case api.CodeOK:
			ok++
		}
	}
	if ok != 4 || rejected != 6 {
		t.Fatalf("ok=%d rejected=%d, want 4 and 6", ok, rejected)
	}
}

func TestLeadershipLossAbandonsPending(t *testing.T) {
	c := newCluster(t, 3, nil)
	lead := c.leader()
	c.run(2)
	col := &collector{}
	c.isolated[lead.ID()] = true
	c.send(lead.ID(), write(1, 1, 1, "k", "v"), col)
	c.run(40) // check-quorum makes the isolated leader step down
	if len(col.resps) != 1 || col.resps[0].Code != api.CodeUnavailable {
		t.Fatalf("got %+v", col.resps)
	}
}

func TestSnapshotAndRestart(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.SnapshotEvery = 5 })
	lead := c.leader()
	col := &collector{}
	for i := range 12 {
		c.send(lead.ID(), write(uint64(i+1), 1, uint64(i+1), fmt.Sprint(i%3), fmt.Sprint(i)), col)
		c.run(2)
	}
	c.run(3)
	if lead.Work().SnapshotsTaken == 0 {
		t.Fatal("no snapshot taken")
	}
	var follower raft.NodeID
	for _, id := range c.ids {
		if id != lead.ID() {
			follower = id
		}
	}
	before := c.reps[follower].Store().Snapshot()
	c.restart(follower)
	c.run(5)
	if after := c.reps[follower].Store().Snapshot(); !slices.Equal(before, after) {
		t.Fatal("restarted replica's state differs")
	}
}

func TestInboxCapacity(t *testing.T) {
	peer := Event{Peer: &raft.Message{}}
	client := Event{Client: &ClientRequest{}}
	shared := NewInbox(FIFO, 2)
	if !shared.Push(client) || !shared.Push(client) || shared.Push(peer) {
		t.Fatal("FIFO inbox: clients should fill the shared queue and crowd out peers")
	}
	split := NewInbox(Priority, 2)
	if !split.Push(client) || !split.Push(client) || split.Push(client) || !split.Push(peer) {
		t.Fatal("priority inbox: queues should be bounded separately")
	}
	if split.Len() != 3 || split.ClientLen() != 2 {
		t.Fatalf("len=%d clients=%d", split.Len(), split.ClientLen())
	}
}

func TestInboxDisciplines(t *testing.T) {
	peer := func(i uint64) Event { return Event{Peer: &raft.Message{Index: i}} }
	client := func(i uint64) Event { return Event{Client: &ClientRequest{Req: api.Request{ID: i}}} }
	order := func(d Discipline) []string {
		in := NewInbox(d, 0)
		in.Push(client(1))
		in.Push(client(2))
		in.Push(peer(3))
		in.Push(client(4))
		in.Push(peer(5))
		var out []string
		for {
			ev, ok := in.Pop()
			if !ok {
				break
			}
			if ev.Peer != nil {
				out = append(out, fmt.Sprint("p", ev.Peer.Index))
			} else {
				out = append(out, fmt.Sprint("c", ev.Client.Req.ID))
			}
		}
		if in.Len() != 0 || in.ClientLen() != 0 {
			t.Fatalf("%v: inbox not empty", d)
		}
		return out
	}
	for d, want := range map[Discipline][]string{
		FIFO:       {"c1", "c2", "p3", "c4", "p5"},
		Priority:   {"p3", "p5", "c1", "c2", "c4"},
		RoundRobin: {"p3", "c1", "p5", "c2", "c4"},
	} {
		if got := order(d); !slices.Equal(got, want) {
			t.Errorf("%v: got %v want %v", d, got, want)
		}
	}
}
