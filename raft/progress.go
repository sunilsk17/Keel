package raft

import "fmt"

// progressState describes how the leader currently replicates to a follower.
type progressState uint8

const (
	// stateProbe: the leader does not know where the follower's log matches
	// its own and sends at most one MsgApp per heartbeat interval until a
	// response arrives.
	stateProbe progressState = iota
	// stateReplicate: the logs are known to match up to Match and the leader
	// streams entries optimistically, bounded by the in-flight window.
	stateReplicate
	// stateSnapshot: the follower needs a snapshot; replication pauses until
	// it acknowledges one.
	stateSnapshot
)

func (s progressState) String() string {
	switch s {
	case stateProbe:
		return "probe"
	case stateReplicate:
		return "replicate"
	case stateSnapshot:
		return "snapshot"
	}
	return fmt.Sprintf("progressState(%d)", uint8(s))
}

// progress is the leader's view of one follower.
type progress struct {
	match, next uint64
	state       progressState

	// probeSent is set after a MsgApp is sent in stateProbe and cleared when
	// the follower responds or a heartbeat response arrives.
	probeSent bool
	// pendingSnapshot is the index of the snapshot being sent in stateSnapshot.
	pendingSnapshot uint64
	// snapshotTicks counts heartbeat intervals spent in stateSnapshot, so a
	// lost snapshot message is eventually retried.
	snapshotTicks int
	// recentActive is set whenever the follower responds and cleared by each
	// check-quorum round.
	recentActive bool

	inflights *inflights
}

func newProgress(next uint64, maxInflight int) *progress {
	return &progress{next: next, inflights: newInflights(maxInflight)}
}

func (p *progress) resetState(s progressState) {
	p.probeSent = false
	p.pendingSnapshot = 0
	p.snapshotTicks = 0
	p.state = s
	p.inflights.reset()
}

func (p *progress) becomeProbe() {
	if p.state == stateSnapshot {
		pending := p.pendingSnapshot
		p.resetState(stateProbe)
		p.next = max(p.match+1, pending+1)
		return
	}
	p.resetState(stateProbe)
	p.next = p.match + 1
}

func (p *progress) becomeReplicate() {
	p.resetState(stateReplicate)
	p.next = p.match + 1
}

func (p *progress) becomeSnapshot(index uint64) {
	p.resetState(stateSnapshot)
	p.pendingSnapshot = index
}

// maybeUpdate records that the follower's log matches up to n. It returns
// false if n is stale.
func (p *progress) maybeUpdate(n uint64) bool {
	updated := false
	if p.match < n {
		p.match = n
		updated = true
		p.probeSent = false
	}
	p.next = max(p.next, n+1)
	return updated
}

// maybeDecrTo handles a rejected MsgApp whose Index was rejected. matchHint is
// the leader's best guess of the highest index at which the logs match. It
// returns false if the rejection is stale.
func (p *progress) maybeDecrTo(rejected, matchHint uint64) bool {
	if p.state == stateReplicate {
		if rejected <= p.match {
			return false
		}
		p.next = p.match + 1
		return true
	}
	// Outside stateReplicate only one probe is outstanding, so a rejection
	// that does not refer to next-1 is a duplicate or reordered response.
	if p.next-1 != rejected {
		return false
	}
	p.next = max(min(rejected, matchHint+1), p.match+1)
	p.probeSent = false
	return true
}

// sentEntries updates flow control after a MsgApp ending at last was sent.
func (p *progress) sentEntries(last uint64, nEntries int) {
	switch p.state {
	case stateReplicate:
		if nEntries > 0 {
			p.next = last + 1
			p.inflights.add(last)
		}
	case stateProbe:
		p.probeSent = true
	}
}

func (p *progress) isPaused() bool {
	switch p.state {
	case stateProbe:
		return p.probeSent
	case stateReplicate:
		return p.inflights.full()
	case stateSnapshot:
		return true
	}
	return false
}

func (p *progress) String() string {
	return fmt.Sprintf("%s match=%d next=%d inflight=%d", p.state, p.match, p.next, p.inflights.count)
}

// inflights is a bounded FIFO of the last indexes of in-flight MsgApps.
type inflights struct {
	start, count int
	buf          []uint64
}

func newInflights(size int) *inflights {
	if size <= 0 {
		size = 1
	}
	return &inflights{buf: make([]uint64, size)}
}

func (in *inflights) full() bool { return in.count == len(in.buf) }

func (in *inflights) add(last uint64) {
	if in.full() {
		panic("raft: inflights overflow")
	}
	in.buf[(in.start+in.count)%len(in.buf)] = last
	in.count++
}

// freeLE releases every in-flight message whose last index is <= to.
func (in *inflights) freeLE(to uint64) {
	for in.count > 0 && in.buf[in.start] <= to {
		in.start = (in.start + 1) % len(in.buf)
		in.count--
	}
	if in.count == 0 {
		in.start = 0
	}
}

// freeFirst releases the oldest in-flight message. It is used when a heartbeat
// response shows the follower is alive although the window is full, which
// happens when MsgApps were dropped.
func (in *inflights) freeFirst() {
	if in.count == 0 {
		return
	}
	in.start = (in.start + 1) % len(in.buf)
	in.count--
}

func (in *inflights) reset() { in.start, in.count = 0, 0 }
