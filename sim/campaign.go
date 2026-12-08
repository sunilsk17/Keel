package sim

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/sunilsk17/Keel/lincheck"
	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/system"
)

// CheckConfig describes one randomized correctness run: a cluster under a
// random fault schedule, clients recording a history, and every oracle the
// simulator has.
type CheckConfig struct {
	Seed   uint64
	System system.System
	// Faults is how long faults are injected. Afterwards every fault is
	// repaired and the cluster must make progress again within Settle.
	Faults time.Duration
	Settle time.Duration
	// FaultEvery is the mean time between fault actions.
	FaultEvery time.Duration
	// Clients is the typical number of clients; each seed draws between
	// half and twice as many. Keys is the minimum key space, which grows
	// with the clients drawn.
	Clients int
	Keys    int
	// Membership enables adding and removing voters.
	Membership bool
	// CheckBudget bounds the linearizability search per key.
	CheckBudget int
}

// DefaultCheckConfig returns the configuration used by the test suite and
// the keel-sim check command.
func DefaultCheckConfig(seed uint64, sys system.System) CheckConfig {
	return CheckConfig{
		Seed: seed, System: sys,
		Faults: 6 * time.Second, Settle: 8 * time.Second, FaultEvery: 150 * time.Millisecond,
		Clients: 6, Keys: 3, Membership: true, CheckBudget: 2_000_000,
	}
}

// CheckResult is the outcome of a correctness run.
type CheckResult struct {
	Seed uint64
	// Violations lists safety and liveness failures in the order they were
	// found. Empty means the run passed.
	Violations []string
	// Linearizability is the verdict on the client history.
	Linearizability lincheck.Verdict
	Ops, Pending    int
	Faults          int
	Elections       int
	// Params describes the protocol parameters drawn for this seed.
	Params string
	// Trace is the fault schedule, for reproducing a failure by eye.
	Trace  []string
	Events uint64
}

// Failed reports whether any oracle fired.
func (r *CheckResult) Failed() bool {
	return len(r.Violations) > 0 || r.Linearizability == lincheck.Violation
}

// String summarizes the result.
func (r *CheckResult) String() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "seed %d: %d ops (%d pending), %d faults, %d elections, history %v\n  params: %s",
		r.Seed, r.Ops, r.Pending, r.Faults, r.Elections, r.Linearizability, r.Params)
	for _, v := range r.Violations {
		sb.WriteString("\n  violation: " + v)
	}
	return sb.String()
}

// Check runs one randomized correctness run.
func Check(cfg CheckConfig) *CheckResult {
	opts := DefaultOptions()
	opts.Seed = cfg.Seed
	opts.Check = true
	opts.Voters = 3
	res := &CheckResult{Seed: cfg.Seed}
	if cfg.Membership {
		opts.Spares = 4
	}
	// Protocol parameters are drawn per seed from ranges that include
	// extreme values: tiny messages and windows force probing and partial
	// replication, frequent snapshots force snapshot transfer, and a small
	// apply bound leaves committed entries unapplied across iterations.
	prng := rand.New(rand.NewPCG(cfg.Seed, 0x706172))
	opts.Replica.SnapshotEvery = uint64(16 + prng.IntN(240))
	opts.Replica.MaxEntriesPerMsg = 1 + prng.IntN(16)
	opts.Replica.MaxInflightMsgs = 1 + prng.IntN(8)
	opts.Replica.MaxApplyPerProcess = 1 + prng.IntN(32)
	opts.Replica.HeartbeatTicks = 1 + prng.IntN(3)
	opts.Replica.ElectionTicks = opts.Replica.HeartbeatTicks*3 + prng.IntN(15)
	// At least one of pre-vote and check-quorum is on. With neither, a
	// removed or partitioned server can disrupt the group indefinitely
	// (Ongaro's dissertation, §4.2.3), so the liveness oracle would flag
	// behavior Raft does not promise.
	switch prng.IntN(4) {
	case 0:
		opts.Replica.PreVote, opts.Replica.CheckQuorum = true, false
	case 1:
		opts.Replica.PreVote, opts.Replica.CheckQuorum = false, true
	default:
		opts.Replica.PreVote, opts.Replica.CheckQuorum = true, true
	}
	opts.InboxCap = 64 + prng.IntN(1024)
	opts.Cost.Batch = 1 + prng.IntN(64)
	// The number of clients varies around the configured one: more clients
	// mean more writes in flight, so larger uncommitted suffixes and
	// larger apply backlogs at a new leader.
	nclients := max(cfg.Clients/2, 1) + prng.IntN(cfg.Clients*3/2+1)
	// Keys grow with clients so that each key's history stays small enough
	// for the linearizability checker to decide.
	nkeys := max(cfg.Keys, (nclients+1)/2)
	res.Params = fmt.Sprintf("snapshot=%d entries/msg=%d inflight=%d apply=%d heartbeat=%d election=%d prevote=%v checkquorum=%v inbox=%d batch=%d clients=%d keys=%d",
		opts.Replica.SnapshotEvery, opts.Replica.MaxEntriesPerMsg, opts.Replica.MaxInflightMsgs,
		opts.Replica.MaxApplyPerProcess, opts.Replica.HeartbeatTicks, opts.Replica.ElectionTicks,
		opts.Replica.PreVote, opts.Replica.CheckQuorum, opts.InboxCap, opts.Cost.Batch, nclients, nkeys)
	sys := cfg.System
	opts.Replica.Keel = sys.Keel
	opts.Discipline = sys.Discipline
	c := New(opts)
	rng := c.Rand()

	// Event-triggered crashes. Faults injected at random times rarely land
	// in the narrow windows where Raft's subtler rules matter, so some
	// crashes are tied to protocol events instead.
	crashLater := func(n *Node, delay time.Duration, why string) {
		id, inc := n.id, n.inc
		c.After(delay, func() {
			if n.inc == inc && n.up && c.Now() < cfg.Faults {
				c.Crash(id)
				res.Faults++
				res.Trace = append(res.Trace, fmt.Sprintf("%8.3fs crash %s %d", c.Now().Seconds(), why, id))
			}
		})
	}
	type armed struct {
		inc   uint64
		delay time.Duration
		why   string
	}
	onApply := make(map[raft.NodeID]armed)
	// armApply crashes node n delay after the next entry it applies. A
	// zero delay crashes it within the iteration that applied the entry,
	// so the messages and replies of that iteration are never sent.
	armApply := func(n *Node, delay time.Duration, why string) {
		onApply[n.id] = armed{n.inc, delay, why}
	}
	c.OnApply(func(n *Node, e raft.Entry) {
		if a, ok := onApply[n.id]; ok {
			delete(onApply, n.id)
			if a.inc == n.inc {
				crashLater(n, a.delay, a.why)
			}
		}
	})
	c.OnRole(func(n *Node, ss raft.SoftState, term uint64) {
		if ss.State != raft.StateLeader {
			return
		}
		res.Elections++
		if c.Now() >= cfg.Faults {
			return
		}
		switch rng.IntN(6) {
		case 0, 1:
			// Crashing a leader shortly after its election, before its first
			// entry has replicated, leaves divergent uncommitted suffixes
			// behind: the situation in which commit rules and vote
			// restrictions matter.
			crashLater(n, time.Duration(rng.IntN(20_000))*time.Microsecond, "new leader")
		case 2:
			// Crashing it at its first commit, before the commit index has
			// propagated, is the schedule of Figure 8 in the Raft paper.
			armApply(n, applyDelay(rng), "new leader at first commit")
		}
	})

	var history []lincheck.KVOp
	members := c.IDs()
	clients := make([]*histClient, nclients)
	for i := range clients {
		// Most clients time out quickly and retry elsewhere. A patient
		// client keeps waiting on a deposed leader, which is how it can
		// receive an answer that leader should never have given.
		policy := sys.Policy
		policy.AttemptTimeout = 60 * time.Millisecond
		policy.Deadline = 1500 * time.Millisecond
		if prng.IntN(3) == 0 {
			policy.AttemptTimeout = time.Duration(200+prng.IntN(1300)) * time.Millisecond
			policy.Deadline = 3 * policy.AttemptTimeout
		}
		policy.MaxAttempts = 0
		clients[i] = newHistClient(c, i, policy, nkeys, members, &history)
		c.After(time.Duration(i)*time.Millisecond, clients[i].next)
	}

	// Periodic log-matching checks.
	var checkLogs func()
	checkLogs = func() {
		c.checker.checkLogs()
		c.After(100*time.Millisecond, checkLogs)
	}
	c.After(100*time.Millisecond, checkLogs)

	// Random faults.
	trace := func(format string, args ...any) {
		res.Faults++
		res.Trace = append(res.Trace, fmt.Sprintf("%8.3fs ", c.Now().Seconds())+fmt.Sprintf(format, args...))
	}
	removed := make(map[raft.NodeID]bool)
	var inject func()
	inject = func() {
		if c.Now() >= cfg.Faults {
			return
		}
		injectFault(c, cfg, rng, removed, trace, func(id raft.NodeID, delay time.Duration) {
			armApply(c.nodes[id], delay, "leader after commit")
		})
		gap := time.Duration(rng.ExpFloat64() * float64(cfg.FaultEvery))
		c.After(gap, inject)
	}
	c.After(500*time.Millisecond, inject)

	if err := c.RunUntil(cfg.Faults); err != nil {
		res.Violations = append(res.Violations, err.Error())
		return finishCheck(c, res, history, cfg)
	}

	// Repair everything. Nodes whose removal was proposed are restarted as
	// well: the proposal may have been lost in a leader change, and a node
	// that really was removed must not disturb the others.
	c.Heal()
	c.SetNetwork(DefaultNet())
	for _, id := range c.ids {
		n := c.nodes[id]
		c.SetSlowdown(id, 1, 1)
		switch {
		case n.started && !n.up:
			c.Restart(id)
		case n.paused:
			c.Resume(id)
		}
	}
	trace("repair: heal network, restart and resume all members")
	before := make([]int, len(clients))
	for i, h := range clients {
		before[i] = h.completed
	}
	if err := c.RunFor(cfg.Settle); err != nil {
		res.Violations = append(res.Violations, err.Error())
		return finishCheck(c, res, history, cfg)
	}

	// Liveness: every client made progress after the repair.
	for i, h := range clients {
		if h.completed == before[i] {
			res.Violations = append(res.Violations,
				fmt.Sprintf("liveness: client %d completed no operation within %v of the repair", i, cfg.Settle))
		}
		h.stopped = true
	}
	// Let in-flight operations finish, then check that the members
	// converged.
	if err := c.RunFor(3 * time.Second); err != nil {
		res.Violations = append(res.Violations, err.Error())
	}
	checkConvergence(c, res)
	return finishCheck(c, res, history, cfg)
}

// applyDelay draws the delay of a commit-triggered crash: half the time
// within the committing iteration, otherwise up to two milliseconds later,
// after replies have left but possibly before followers learn the commit.
func applyDelay(rng interface{ IntN(int) int }) time.Duration {
	if rng.IntN(2) == 0 {
		return 0
	}
	return time.Duration(rng.IntN(2000)) * time.Microsecond
}

func injectFault(c *Cluster, cfg CheckConfig, rng interface{ IntN(int) int }, removed map[raft.NodeID]bool,
	trace func(string, ...any), armApply func(raft.NodeID, time.Duration)) {
	var running, down, members []raft.NodeID
	for _, id := range c.ids {
		n := c.nodes[id]
		if !n.started || removed[id] {
			continue
		}
		members = append(members, id)
		if n.up {
			running = append(running, id)
		} else {
			down = append(down, id)
		}
	}
	pick := func(ids []raft.NodeID) raft.NodeID { return ids[rng.IntN(len(ids))] }
	// Faults aimed at the leader exercise failover, so half of the crashes
	// and pauses target it.
	victim := func() raft.NodeID {
		if lead := c.Leader(); lead != 0 && rng.IntN(2) == 0 {
			return lead
		}
		return pick(running)
	}
	switch rng.IntN(14) {
	case 0, 1:
		if len(running) > 0 {
			id := victim()
			c.Crash(id)
			trace("crash %d", id)
		}
	case 2, 3:
		if len(down) > 0 {
			id := pick(down)
			c.Restart(id)
			trace("restart %d", id)
		}
	case 4:
		if len(running) > 0 {
			id := victim()
			if c.nodes[id].paused {
				c.Resume(id)
				trace("resume %d", id)
			} else {
				c.Pause(id)
				trace("pause %d", id)
			}
		}
	case 5:
		if lead := c.Leader(); lead != 0 {
			clients := rng.IntN(2) == 0
			c.Isolate(lead, clients)
			trace("isolate leader %d (clients cut: %v)", lead, clients)
		}
	case 6:
		if len(members) > 1 {
			ids := slices.Clone(members)
			for i := len(ids) - 1; i > 0; i-- {
				j := rng.IntN(i + 1)
				ids[i], ids[j] = ids[j], ids[i]
			}
			k := 1 + rng.IntN(len(ids)-1)
			c.Split(ids[:k], ids[k:])
			trace("partition %v | %v", ids[:k], ids[k:])
		}
	case 7, 8:
		c.Heal()
		trace("heal")
	case 9:
		net := NetConfig{
			Latency:   100 * time.Microsecond,
			Jitter:    time.Duration(rng.IntN(5000)) * time.Microsecond,
			Drop:      float64(rng.IntN(15)) / 100,
			Duplicate: float64(rng.IntN(10)) / 100,
			Reorder:   rng.IntN(2) == 0,
		}
		c.SetNetwork(net)
		trace("network jitter=%v drop=%.2f dup=%.2f reorder=%v", net.Jitter, net.Drop, net.Duplicate, net.Reorder)
	case 10:
		if len(running) > 0 {
			id := pick(running)
			f := float64(1 + rng.IntN(20))
			if rng.IntN(2) == 0 {
				c.SetSlowdown(id, 1, f)
				trace("slow disk %d x%.0f", id, f)
			} else {
				// A slow processor makes a node fall behind in applying what
				// it knows is committed.
				c.SetSlowdown(id, f, 1)
				trace("slow cpu %d x%.0f", id, f)
			}
		}
	case 11, 12:
		if !cfg.Membership {
			return
		}
		lead := c.Leader()
		if lead == 0 {
			return
		}
		voters := c.Members(lead)
		var spare raft.NodeID
		for _, id := range c.ids {
			if !c.nodes[id].started {
				spare = id
				break
			}
		}
		if len(voters) < 5 && spare != 0 && rng.IntN(2) == 0 {
			if err := c.AddVoter(spare); err == nil {
				trace("add voter %d", spare)
			}
		} else if len(voters) > 3 {
			id := pick(voters)
			if err := c.RemoveVoter(id); err == nil {
				removed[id] = true
				trace("remove voter %d", id)
			}
		}
	case 13:
		if lead := c.Leader(); lead != 0 {
			d := applyDelay(rng)
			armApply(lead, d)
			trace("arm: crash leader %d %v after its next commit", lead, d)
		}
	}
}

// checkConvergence verifies that the members of the final configuration
// applied the same commands and hold identical state machines.
func checkConvergence(c *Cluster, res *CheckResult) {
	lead := c.Leader()
	if lead == 0 {
		res.Violations = append(res.Violations, "liveness: no leader at the end of the run")
		return
	}
	ln := c.nodes[lead].rep
	commit := ln.Status().Commit
	for _, id := range c.Members(lead) {
		n := c.nodes[id]
		if !n.up {
			res.Violations = append(res.Violations, fmt.Sprintf("liveness: member %d is down at the end", id))
			continue
		}
		if a := n.rep.Store().Applied(); a < commit {
			res.Violations = append(res.Violations, fmt.Sprintf("liveness: member %d applied %d of %d", id, a, commit))
			continue
		}
		if id != lead && !n.rep.Store().Equal(ln.Store()) {
			res.Violations = append(res.Violations, fmt.Sprintf("state machines of %d and leader %d differ", id, lead))
		}
	}
}

func finishCheck(c *Cluster, res *CheckResult, history []lincheck.KVOp, cfg CheckConfig) *CheckResult {
	// The oracles that watch the run fired before anything found once it
	// stopped, so they go first: the list is in the order the oracles fired.
	res.Violations = slices.Concat(c.Violations(), res.Violations)
	res.Events = c.Events()
	res.Ops = len(history)
	for _, op := range history {
		if op.Return == lincheck.Pending {
			res.Pending++
		}
	}
	rep := lincheck.CheckKV(history, cfg.CheckBudget)
	res.Linearizability = rep.Verdict
	if rep.Verdict == lincheck.Violation {
		res.Violations = append(res.Violations, "linearizability: history of key "+rep.Key+" is not linearizable:\n"+lincheck.Describe(rep.Ops))
	}
	return res
}
