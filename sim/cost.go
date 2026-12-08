package sim

import (
	"time"

	"github.com/sunilsk17/Keel/replica"
)

// CostModel assigns service time to the work a replica does. Each node is a
// single-threaded event loop: it takes up to Batch events from its inbox,
// handles them, runs the Raft Ready loop and then blocks on one fsync if
// anything had to be made durable. CPU time is charged per unit of work, read
// from the replica's Work counters, so the model covers exactly the work the
// real code performs and nothing else.
//
// The default costs put the simulated cluster's capacity at about 5,000
// writes per second. The TCP implementation, given the same synthetic
// 100 µs execution cost per command, reaches about 6,000 on a 4-core VM
// (see docs/experiments.md), so experiments compare the two at the same
// fraction of capacity.
type CostModel struct {
	Iteration time.Duration // fixed overhead of one loop iteration
	Tick      time.Duration // processing a clock tick
	PeerMsg   time.Duration // receiving and decoding one peer message
	EntryIn   time.Duration // per entry carried by a received message
	Request   time.Duration // receiving and decoding one client request
	Propose   time.Duration // appending one command to the leader's log
	MsgOut    time.Duration // encoding and sending one peer message
	EntryOut  time.Duration // per entry carried by a sent message
	Reply     time.Duration // encoding and sending one client response
	Apply     time.Duration // executing one command on the state machine
	Read      time.Duration // serving one linearizable read
	Snapshot  time.Duration // taking or installing a snapshot

	// Sync is the latency of one fsync. The loop is blocked while it runs.
	Sync time.Duration
	// SyncPerKB is the additional fsync latency per KiB written.
	SyncPerKB time.Duration

	// Batch bounds the number of inbox events handled per iteration.
	Batch int
}

// DefaultCost returns the cost model used by the experiments. With it a
// three-node cluster saturates at roughly 5,000 writes per second, limited
// by the leader's CPU.
func DefaultCost() CostModel {
	return CostModel{
		Iteration: 5 * time.Microsecond,
		Tick:      2 * time.Microsecond,
		PeerMsg:   12 * time.Microsecond,
		EntryIn:   3 * time.Microsecond,
		Request:   35 * time.Microsecond,
		Propose:   4 * time.Microsecond,
		MsgOut:    12 * time.Microsecond,
		EntryOut:  2 * time.Microsecond,
		Reply:     12 * time.Microsecond,
		Apply:     100 * time.Microsecond,
		Read:      15 * time.Microsecond,
		Snapshot:  2 * time.Millisecond,
		Sync:      500 * time.Microsecond,
		SyncPerKB: 2 * time.Microsecond,
		Batch:     64,
	}
}

// cpu returns the CPU time for the work between two counter readings.
func (c *CostModel) cpu(before, after *replica.Work) time.Duration {
	d := func(a, b uint64) time.Duration { return time.Duration(b - a) }
	t := d(before.Ticks, after.Ticks) * c.Tick
	t += d(before.PeerMsgsIn, after.PeerMsgsIn) * c.PeerMsg
	t += d(before.EntriesIn, after.EntriesIn) * c.EntryIn
	t += d(before.ClientRequests, after.ClientRequests) * c.Request
	t += d(before.Proposed, after.Proposed) * c.Propose
	t += d(before.MsgsOut, after.MsgsOut) * c.MsgOut
	t += d(before.EntriesOut, after.EntriesOut) * c.EntryOut
	replies := d(before.Answered, after.Answered) + d(before.Abandoned, after.Abandoned) +
		d(before.Rejected, after.Rejected) + d(before.NotLeader, after.NotLeader)
	t += replies * c.Reply
	t += d(before.AppliedCmds, after.AppliedCmds) * c.Apply
	t += d(before.ReadsServed, after.ReadsServed) * c.Read
	t += (d(before.SnapshotsTaken, after.SnapshotsTaken) + d(before.SnapshotsIn, after.SnapshotsIn)) * c.Snapshot
	return t
}

// disk returns the time the loop blocks on durable writes between two
// counter readings.
func (c *CostModel) disk(before, after *replica.Work) time.Duration {
	syncs := after.Syncs - before.Syncs
	if syncs == 0 {
		return 0
	}
	kb := time.Duration((after.BytesPersisted - before.BytesPersisted) / 1024)
	return time.Duration(syncs)*c.Sync + kb*c.SyncPerKB
}
