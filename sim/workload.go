package sim

import (
	"math/rand/v2"
	"slices"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/client"
	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/raft"
)

// Workload is an open-loop client population: operations arrive as a
// Poisson process regardless of how the service is doing, as they do for a
// service with many independent users. Each operation is retried according
// to Policy until it succeeds or the policy gives up.
type Workload struct {
	// Rate is the offered load in operations per second.
	Rate float64
	// Sessions is the number of client sessions operations are spread over.
	Sessions      int
	Keys          int
	ValueSize     int
	WriteFraction float64
	Policy        client.RetryPolicy
}

// DefaultWorkload offers rate operations per second of 128-byte writes over
// 1,000 keys from 64 sessions, with clients that back off exponentially.
func DefaultWorkload(rate float64) Workload {
	return Workload{Rate: rate, Sessions: 64, Keys: 1000, ValueSize: 128, WriteFraction: 1, Policy: client.Backoff()}
}

type session struct {
	id       uint64
	nextSeq  uint64
	ackFloor uint64
	open     map[uint64]bool
	target   raft.NodeID
}

// ack returns the lowest sequence number whose result the session still
// needs.
func (s *session) ack() uint64 {
	for s.ackFloor < s.nextSeq && !s.open[s.ackFloor] {
		s.ackFloor++
	}
	return s.ackFloor
}

type opState uint8

const (
	opPending opState = iota
	opDone
	opGaveUp
)

type op struct {
	s       *session
	cmd     kv.Command
	start   time.Duration
	attempt int
	reqID   uint64
	state   opState
}

// loadGen drives a Workload against a cluster and records its outcome in a
// Recorder.
type loadGen struct {
	c        *Cluster
	w        Workload
	rng      *rand.Rand
	rec      *Recorder
	sessions []*session
	byReq    map[uint64]*op
	byCmd    map[sessKey]*op
	members  []raft.NodeID
	value    []byte
	factor   float64
	stopped  bool
}

type sessKey struct{ client, seq uint64 }

func newLoadGen(c *Cluster, w Workload, rec *Recorder, members []raft.NodeID) *loadGen {
	g := &loadGen{
		c: c, w: w, rec: rec, members: members, factor: 1,
		rng:   rand.New(rand.NewPCG(c.opts.Seed, 0x6c6f6164)),
		byReq: make(map[uint64]*op),
		byCmd: make(map[sessKey]*op),
		value: make([]byte, w.ValueSize),
	}
	for i := range max(w.Sessions, 1) {
		g.sessions = append(g.sessions, &session{
			id: uint64(i + 1), nextSeq: 1, ackFloor: 1, open: make(map[uint64]bool),
			target: members[i%len(members)],
		})
	}
	return g
}

func (g *loadGen) start() { g.scheduleArrival() }

func (g *loadGen) scheduleArrival() {
	rate := g.w.Rate * g.factor
	if g.stopped || rate <= 0 {
		return
	}
	gap := time.Duration(g.rng.ExpFloat64() / rate * float64(time.Second))
	g.c.After(gap, g.arrive)
}

func (g *loadGen) arrive() {
	if g.stopped {
		return
	}
	s := g.sessions[g.rng.IntN(len(g.sessions))]
	o := &op{s: s, start: g.c.Now()}
	key := keyName(g.rng.IntN(max(g.w.Keys, 1)))
	if g.rng.Float64() < g.w.WriteFraction {
		o.cmd = kv.Command{ClientID: s.id, Seq: s.nextSeq, Op: kv.OpPut, Key: key, Value: g.value}
		s.open[s.nextSeq] = true
		s.nextSeq++
		g.byCmd[sessKey{s.id, o.cmd.Seq}] = o
	} else {
		o.cmd = kv.Command{ClientID: s.id, Op: kv.OpGet, Key: key}
	}
	g.rec.offered(g.c.Now())
	g.send(o)
	g.scheduleArrival()
}

func (g *loadGen) send(o *op) {
	c := g.c
	o.attempt++
	o.reqID = c.NextRequestID()
	if o.cmd.Op.IsWrite() {
		o.cmd.Ack = o.s.ack()
	}
	req := api.Request{ID: o.reqID, Command: o.cmd, Budget: g.w.Policy.Budget(c.Now() - o.start), Attempt: uint32(o.attempt)}
	g.byReq[o.reqID] = o
	g.rec.attempt(c.Now(), o.attempt > 1)
	c.Send(o.s.target, req, g.response)
	id := o.reqID
	c.After(g.w.Policy.AttemptTimeout, func() {
		if o.reqID == id && o.state == opPending {
			delete(g.byReq, id)
			o.reqID = 0
			g.failed(o, nil)
		}
	})
}

func (g *loadGen) response(resp api.Response) {
	o := g.byReq[resp.ID]
	if o == nil || o.reqID != resp.ID || o.state != opPending {
		return
	}
	delete(g.byReq, resp.ID)
	o.reqID = 0
	now := g.c.Now()
	g.rec.response(now, resp.Code)
	if resp.Code == api.CodeOK {
		o.state = opDone
		g.finish(o)
		g.rec.success(now, now-o.start)
		return
	}
	g.failed(o, &resp)
}

func (g *loadGen) failed(o *op, resp *api.Response) {
	next := g.w.Policy.After(o.attempt, g.c.Now()-o.start, resp, g.rng)
	if next.GiveUp {
		o.state = opGaveUp
		g.finish(o)
		g.rec.gaveUp(g.c.Now())
		return
	}
	if next.SwitchTarget {
		o.s.target = g.nextTarget(o.s.target, resp)
	}
	if next.Delay <= 0 {
		g.send(o)
		return
	}
	g.c.After(next.Delay, func() {
		if o.state == opPending && !g.stopped {
			g.send(o)
		}
	})
}

func (g *loadGen) nextTarget(cur raft.NodeID, resp *api.Response) raft.NodeID {
	if resp != nil && resp.Leader != 0 && resp.Leader != cur {
		return resp.Leader
	}
	i := slices.Index(g.members, cur)
	return g.members[(i+1)%len(g.members)]
}

func (g *loadGen) finish(o *op) {
	if o.cmd.Op.IsWrite() {
		delete(o.s.open, o.cmd.Seq)
	}
}

// committed classifies the first commit of a log entry carrying a command.
func (g *loadGen) committed(now time.Duration, cmd kv.Command, executedBefore bool) {
	k := sessKey{cmd.ClientID, cmd.Seq}
	o := g.byCmd[k]
	switch {
	case executedBefore:
		g.rec.commit(now, commitDuplicate)
	case o != nil && o.state == opGaveUp:
		g.rec.commit(now, commitLate)
	default:
		g.rec.commit(now, commitUseful)
	}
	if !executedBefore {
		// Later copies are classified as duplicates without the op.
		delete(g.byCmd, k)
	}
}

func keyName(i int) string {
	const digits = "0123456789"
	b := []byte("k00000")
	for p := len(b) - 1; p > 0 && i > 0; p-- {
		b[p] = digits[i%10]
		i /= 10
	}
	return string(b)
}
