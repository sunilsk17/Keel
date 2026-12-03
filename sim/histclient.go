package sim

import (
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/client"
	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/lincheck"
	"github.com/sunilsk17/Keel/raft"
)

// histClient is a closed-loop client for correctness runs. It issues one
// operation at a time over a small key space, retries according to its
// policy and records every operation for the linearizability checker. An
// operation the client gives up on is recorded as pending: it may or may
// not have taken effect.
type histClient struct {
	c       *Cluster
	index   int
	rng     *rand.Rand
	policy  client.RetryPolicy
	keys    int
	members []raft.NodeID
	history *[]lincheck.KVOp

	sess    session
	cur     *histOp
	lastVal map[string]string
	counter int
	stopped bool
	// completed counts operations that finished with a response.
	completed int
}

type histOp struct {
	in      lincheck.KVInput
	cmd     kv.Command
	call    time.Duration
	attempt int
	reqID   uint64
}

func newHistClient(c *Cluster, index int, policy client.RetryPolicy, keys int, members []raft.NodeID, history *[]lincheck.KVOp) *histClient {
	rng := rand.New(rand.NewPCG(c.opts.Seed, uint64(index)<<8|0x68))
	return &histClient{
		c: c, index: index, policy: policy, keys: keys, members: members, history: history, rng: rng,
		sess: session{id: uint64(1_000_000 + index), nextSeq: 1, ackFloor: 1, open: map[uint64]bool{},
			targets: client.NewTargets(members, index, rng)},
		lastVal: make(map[string]string),
	}
}

func (h *histClient) next() {
	if h.stopped {
		return
	}
	key := fmt.Sprintf("k%d", h.rng.IntN(h.keys))
	h.counter++
	val := fmt.Sprintf("c%d.%d", h.index, h.counter)
	in := lincheck.KVInput{Key: key}
	switch p := h.rng.IntN(100); {
	case p < 30:
		in.Op = kv.OpGet
	case p < 55:
		in.Op, in.Value = kv.OpPut, val
	case p < 75:
		in.Op, in.Value = kv.OpAppend, "+"+val
	case p < 90:
		in.Op, in.Value, in.Expect = kv.OpCAS, val, h.lastVal[key]
	default:
		in.Op = kv.OpDelete
	}
	cmd := kv.Command{ClientID: h.sess.id, Op: in.Op, Key: key, Value: []byte(in.Value), Expect: []byte(in.Expect)}
	if in.Op.IsWrite() {
		cmd.Seq = h.sess.nextSeq
		h.sess.open[cmd.Seq] = true
		h.sess.nextSeq++
	}
	h.cur = &histOp{in: in, cmd: cmd, call: h.c.Now()}
	if t := h.sess.targets; h.unstarted(t.Current()) {
		t.Random(h.unstarted)
	}
	h.send()
}

func (h *histClient) send() {
	o := h.cur
	o.attempt++
	o.reqID = h.c.NextRequestID()
	if o.cmd.Op.IsWrite() {
		o.cmd.Ack = h.sess.ack()
	}
	req := api.Request{ID: o.reqID, Command: o.cmd, Budget: h.policy.Budget(h.c.Now() - o.call), Attempt: uint32(o.attempt)}
	h.c.Send(h.sess.targets.Current(), req, h.response)
	id := o.reqID
	h.c.After(h.policy.AttemptTimeout, func() {
		if h.cur == o && o.reqID == id {
			o.reqID = 0
			h.failed(nil)
		}
	})
}

func (h *histClient) response(resp api.Response) {
	o := h.cur
	if o == nil || o.reqID != resp.ID {
		return
	}
	o.reqID = 0
	if resp.Code != api.CodeOK {
		h.failed(&resp)
		return
	}
	out := lincheck.KVOutput{Status: resp.Result.Status, Value: string(resp.Result.Value)}
	h.record(o, out, int64(h.c.Now()))
	switch {
	case o.in.Op == kv.OpGet && out.Status == kv.StatusOK, out.Status == kv.StatusCASMismatch:
		h.lastVal[o.in.Key] = out.Value
	case o.in.Op == kv.OpPut, o.in.Op == kv.OpCAS && out.Status == kv.StatusOK:
		h.lastVal[o.in.Key] = o.in.Value
	}
	h.completed++
	h.finish()
}

func (h *histClient) failed(resp *api.Response) {
	o := h.cur
	next := h.policy.After(o.attempt, h.c.Now()-o.call, resp, h.rng)
	if next.GiveUp {
		h.record(o, lincheck.KVOutput{}, lincheck.Pending)
		h.finish()
		return
	}
	if next.SwitchTarget {
		h.sess.targets.Switch(resp, h.unstarted)
	}
	h.c.After(next.Delay, func() {
		if h.cur == o && o.reqID == 0 {
			h.send()
		}
	})
}

// unstarted reports whether a spare node has never been started. A client
// is configured with the servers that exist, not with machines that have
// yet to be provisioned.
func (h *histClient) unstarted(id raft.NodeID) bool { return !h.c.nodes[id].started }

func (h *histClient) record(o *histOp, out lincheck.KVOutput, ret int64) {
	*h.history = append(*h.history, lincheck.KVOp{
		Client: h.index, Input: o.in, Output: out, Call: int64(o.call), Return: ret,
	})
}

func (h *histClient) finish() {
	if h.cur.cmd.Op.IsWrite() {
		delete(h.sess.open, h.cur.cmd.Seq)
	}
	h.cur = nil
	think := time.Duration(h.rng.IntN(3000)) * time.Microsecond
	h.c.After(think, h.next)
}
