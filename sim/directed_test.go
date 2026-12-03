package sim

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/lincheck"
	"github.com/sunilsk17/Keel/raft"
)

// Directed scenarios script a known-dangerous schedule step by step, for
// the cases where random fault injection would need a long chain of lucky
// coincidences to reach it.

// directed is a scripted run on a three-node cluster. Operations issued
// with do are recorded for the linearizability checker.
type directed struct {
	c       *Cluster
	seqs    map[int]uint64
	history []lincheck.KVOp
}

func newDirected(seed uint64, configure func(*Options)) *directed {
	opts := DefaultOptions()
	opts.Seed = seed
	opts.Check = true
	if configure != nil {
		configure(&opts)
	}
	return &directed{c: New(opts), seqs: make(map[int]uint64)}
}

// await runs the cluster until cond holds, for at most ten seconds of
// simulated time.
func (d *directed) await(what string, cond func() bool) error {
	deadline := d.c.Now() + 10*time.Second
	for !cond() {
		if d.c.Now() >= deadline {
			return fmt.Errorf("timed out waiting for %s", what)
		}
		if err := d.c.RunFor(time.Millisecond); err != nil {
			return err
		}
	}
	return nil
}

// send issues one operation from a client to a node and records it; the
// returned function reports whether it has completed. An operation without
// an answer stays pending in the history.
func (d *directed) send(client int, to raft.NodeID, in lincheck.KVInput) (done func() bool) {
	cmd := kv.Command{ClientID: uint64(100 + client), Op: in.Op, Key: in.Key, Value: []byte(in.Value)}
	if in.Op.IsWrite() {
		d.seqs[client]++
		cmd.Seq, cmd.Ack = d.seqs[client], d.seqs[client]
	}
	i := len(d.history)
	d.history = append(d.history, lincheck.KVOp{Client: client, Input: in, Call: int64(d.c.Now()), Return: lincheck.Pending})
	answered := false
	d.c.Send(to, api.Request{ID: d.c.NextRequestID(), Command: cmd, Budget: time.Second, Attempt: 1}, func(resp api.Response) {
		if answered || resp.Code != api.CodeOK {
			return
		}
		answered = true
		op := &d.history[i]
		op.Return = int64(d.c.Now())
		op.Output = lincheck.KVOutput{Status: resp.Result.Status, Value: string(resp.Result.Value)}
	})
	return func() bool { return answered }
}

// do issues one operation and waits for its answer.
func (d *directed) do(client int, to raft.NodeID, in lincheck.KVInput) error {
	done := d.send(client, to, in)
	return d.await(fmt.Sprintf("client %d: %v %s", client, in.Op, in.Key), done)
}

// violations returns the checker's findings plus the verdict on the
// recorded history.
func (d *directed) violations() []string {
	v := slices.Clone(d.c.Violations())
	// The histories are small, so the search is not bounded and the verdict
	// is never inconclusive.
	if rep := lincheck.CheckKV(d.history, 0); rep.Verdict == lincheck.Violation {
		v = append(v, fmt.Sprintf("linearizability: history of key %s is not linearizable:\n%s", rep.Key, lincheck.Describe(rep.Ops)))
	}
	return v
}

// leaderInTerm waits for a leader that has committed an entry of its own
// term and returns it.
func (d *directed) leaderInTerm(not raft.NodeID) (raft.NodeID, error) {
	var lead raft.NodeID
	err := d.await("a leader to commit in its term", func() bool {
		lead = d.c.Leader()
		if lead == raft.None || lead == not {
			return false
		}
		st := d.c.nodes[lead].rep.Status()
		return st.Commit == st.LastIndex && st.Commit > 1
	})
	return lead, err
}

// figure8 drives the schedule of Figure 8 in the Raft paper, in which a
// leader that committed an entry from an earlier term merely by counting
// replicas would lose a committed entry:
//
//  1. Leader A appends X at index i; X never leaves A, and A crashes.
//  2. B wins the next term with C's vote and appends its no-op, Y, at
//     index i. B is cut off the instant it wins, so Y never leaves it
//     either, and B crashes.
//  3. A returns and wins with C's vote: its log ends in a later term than
//     C's. Sending one entry per message, it replicates X to C first, and
//     is crashed within the iteration that first applies a commit.
//  4. B returns. If C holds X but not A's no-op, B's log looks more up to
//     date than C's, B wins and overwrites X at index i.
//
// A correct leader commits X only together with an entry of its own term,
// which C then holds, so B cannot win in step 4. A leader with the
// commit-prev-term bug applies X when C acknowledges it, and the state
// machine safety oracle sees B and C apply Y at the same index.
func figure8() (*directed, error) {
	d := newDirected(8, func(o *Options) { o.Replica.MaxEntriesPerMsg = 1 })
	c := d.c

	a, err := d.leaderInTerm(raft.None)
	if err != nil {
		return d, err
	}
	// Step 1.
	c.Isolate(a, false)
	last := c.nodes[a].rep.Status().LastIndex
	d.send(0, a, lincheck.KVInput{Op: kv.OpPut, Key: "x", Value: "x"})
	if err := d.await("A to append X", func() bool { return c.nodes[a].rep.Status().LastIndex > last }); err != nil {
		return d, err
	}
	c.Crash(a)

	// Step 2.
	var b raft.NodeID
	phase := 2
	c.OnRole(func(n *Node, ss raft.SoftState, term uint64) {
		if phase == 2 && b == raft.None && ss.State == raft.StateLeader && n.id != a {
			b = n.id
			c.After(0, func() { c.Isolate(b, true) })
		}
	})
	if err := d.await("a second leader", func() bool { return b != raft.None }); err != nil {
		return d, err
	}
	if err := c.RunFor(time.Millisecond); err != nil {
		return d, err
	}
	c.Crash(b)

	// Step 3.
	phase = 3
	armed, fired := false, false
	c.OnRole(func(n *Node, ss raft.SoftState, term uint64) {
		if phase == 3 && n.id == a && ss.State == raft.StateLeader {
			armed = true
		}
	})
	c.OnApply(func(n *Node, e raft.Entry) {
		if armed && n.id == a {
			armed, fired = false, true
			c.After(0, func() { c.Crash(a) })
		}
	})
	c.Heal()
	c.Isolate(b, true)
	c.Restart(a)
	if err := d.await("A to lead again and commit", func() bool { return fired }); err != nil {
		return d, err
	}
	if err := c.RunFor(time.Millisecond); err != nil {
		return d, err
	}

	// Step 4.
	phase = 4
	c.Heal()
	c.Restart(b)
	if err := c.RunFor(3 * time.Second); err != nil {
		return d, err
	}
	c.Restart(a)
	return d, c.RunFor(3 * time.Second)
}

// deposedLeaderRead is the stale read Jepsen looks for: a leader cut off
// from its peers, but not from clients, keeps believing it leads while
// the others elect a successor and commit a write. A read sent to the old
// leader must not return the overwritten value. Check-quorum is off, so
// the old leader never steps down on its own; only a quorum round for each
// read keeps it from answering.
func deposedLeaderRead() (*directed, error) {
	d := newDirected(9, func(o *Options) { o.Replica.CheckQuorum, o.Replica.PreVote = false, true })
	c := d.c
	a, err := d.leaderInTerm(raft.None)
	if err != nil {
		return d, err
	}
	if err := d.do(0, a, lincheck.KVInput{Op: kv.OpPut, Key: "x", Value: "old"}); err != nil {
		return d, err
	}
	c.Isolate(a, false)
	b, err := d.leaderInTerm(a)
	if err != nil {
		return d, err
	}
	if err := d.do(1, b, lincheck.KVInput{Op: kv.OpPut, Key: "x", Value: "new"}); err != nil {
		return d, err
	}
	if !c.nodes[a].rep.IsLeader() {
		return d, fmt.Errorf("node %d no longer believes it leads", a)
	}
	d.send(2, a, lincheck.KVInput{Op: kv.OpGet, Key: "x"})
	if err := c.RunFor(500 * time.Millisecond); err != nil {
		return d, err
	}
	c.Heal()
	return d, c.RunFor(2 * time.Second)
}

// readDuringApplyBacklog makes a new leader take office with a long run of
// committed but unapplied entries, and reads keys those entries write. The
// old leader commits a batch of writes and answers its clients, but is cut
// off from its peers in that same instant, so they never learn of the
// commit; the next leader commits the batch with its first entry and then
// applies it one entry per iteration. A read confirmed by a quorum in the
// meantime must still wait for the batch to be applied.
func readDuringApplyBacklog() (*directed, error) {
	const batch = 40
	d := newDirected(10, func(o *Options) { o.Replica.MaxApplyPerProcess = 1 })
	c := d.c
	a, err := d.leaderInTerm(raft.None)
	if err != nil {
		return d, err
	}
	first := c.nodes[a].rep.Status().LastIndex + 1
	cut := false
	c.OnApply(func(n *Node, e raft.Entry) {
		if n.id == a && !cut && e.Index >= first {
			cut = true
			c.After(0, func() { c.Isolate(a, false) })
		}
	})
	// Pausing the leader while the writes arrive makes it propose them in
	// one iteration, so they commit together.
	c.Pause(a)
	var acked []func() bool
	for i := range batch {
		acked = append(acked, d.send(i, a, lincheck.KVInput{Op: kv.OpPut, Key: fmt.Sprintf("k%d", i), Value: "v"}))
	}
	if err := c.RunFor(time.Millisecond); err != nil {
		return d, err
	}
	c.Resume(a)
	if err := d.await("the batch to be acknowledged", func() bool {
		for _, done := range acked {
			if !done() {
				return false
			}
		}
		return true
	}); err != nil {
		return d, err
	}
	c.Crash(a)

	var b raft.NodeID
	c.OnRole(func(n *Node, ss raft.SoftState, term uint64) {
		if b == raft.None && n.id != a && ss.State == raft.StateLeader {
			b = n.id
			c.After(0, func() {
				for i := range batch {
					d.send(batch+i, b, lincheck.KVInput{Op: kv.OpGet, Key: fmt.Sprintf("k%d", i)})
				}
			})
		}
	})
	if err := d.await("a new leader", func() bool { return b != raft.None }); err != nil {
		return d, err
	}
	if applied := c.nodes[b].rep.Store().Applied(); applied >= first {
		return d, fmt.Errorf("new leader %d had already applied the batch", b)
	}
	if err := c.RunFor(time.Second); err != nil {
		return d, err
	}
	c.Heal()
	c.Restart(a)
	return d, c.RunFor(2 * time.Second)
}

// directedScenarios are run by TestDirected and by the oracle test.
var directedScenarios = []struct {
	name string
	run  func() (*directed, error)
}{
	{"figure-8", figure8},
	{"deposed-leader-read", deposedLeaderRead},
	{"read-during-apply-backlog", readDuringApplyBacklog},
}

func TestDirected(t *testing.T) {
	for _, sc := range directedScenarios {
		t.Run(sc.name, func(t *testing.T) {
			d, err := sc.run()
			if err != nil {
				t.Fatal(err)
			}
			if v := d.violations(); len(v) > 0 {
				t.Fatalf("violations: %v", v)
			}
			c := d.c
			lead := c.Leader()
			if lead == raft.None {
				t.Fatal("no leader at the end")
			}
			commit := c.nodes[lead].rep.Status().Commit
			for _, id := range c.ids {
				if a := c.nodes[id].rep.Store().Applied(); a != commit {
					t.Errorf("node %d applied %d of %d", id, a, commit)
				}
			}
			for _, op := range d.history {
				if op.Return == lincheck.Pending && op.Input.Op == kv.OpGet && sc.name != "deposed-leader-read" {
					t.Errorf("read of %s never answered", op.Input.Key)
				}
			}
		})
	}
}
