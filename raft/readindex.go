package raft

// readRequest is a pending ReadIndex request on the leader.
type readRequest struct {
	ctx   uint64
	index uint64
	acks  map[NodeID]struct{}
}

// readQueue tracks ReadIndex requests waiting for a quorum of heartbeat
// acknowledgements (Raft dissertation §6.4). Requests are confirmed in arrival
// order: a quorum of acks for a later request also proves leadership at a
// moment after every earlier request arrived.
type readQueue struct {
	queue []*readRequest
	byCtx map[uint64]*readRequest
}

func newReadQueue() *readQueue {
	return &readQueue{byCtx: make(map[uint64]*readRequest)}
}

func (q *readQueue) add(ctx, index uint64) *readRequest {
	if _, dup := q.byCtx[ctx]; dup {
		return nil
	}
	rr := &readRequest{ctx: ctx, index: index, acks: make(map[NodeID]struct{})}
	q.queue = append(q.queue, rr)
	q.byCtx[ctx] = rr
	return rr
}

// lastCtx returns the context of the newest pending request, or zero.
func (q *readQueue) lastCtx() uint64 {
	if len(q.queue) == 0 {
		return 0
	}
	return q.queue[len(q.queue)-1].ctx
}

// ack records that id acknowledged a heartbeat carrying ctx and returns the
// number of distinct voters that have acknowledged it, or zero if ctx is
// unknown.
func (q *readQueue) ack(id NodeID, ctx uint64, conf ConfState) int {
	rr, ok := q.byCtx[ctx]
	if !ok {
		return 0
	}
	if conf.Contains(id) {
		rr.acks[id] = struct{}{}
	}
	return len(rr.acks)
}

// release removes and returns every request up to and including ctx.
func (q *readQueue) release(ctx uint64) []*readRequest {
	for i, rr := range q.queue {
		if rr.ctx == ctx {
			done := q.queue[:i+1]
			q.queue = append([]*readRequest(nil), q.queue[i+1:]...)
			for _, d := range done {
				delete(q.byCtx, d.ctx)
			}
			return done
		}
	}
	return nil
}

func (q *readQueue) reset() {
	q.queue = nil
	q.byCtx = make(map[uint64]*readRequest)
}
