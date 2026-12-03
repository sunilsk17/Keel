package sim

import (
	"fmt"
	"strings"
	"time"

	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/replica"
	"github.com/sunilsk17/Keel/system"
)

// TriggerKind is a kind of transient event that pushes a system towards
// overload.
type TriggerKind uint8

const (
	// Spike multiplies the offered load by Factor.
	Spike TriggerKind = iota
	// Pause freezes the leader, like SIGSTOP or a long GC pause.
	Pause
	// Crash crashes the leader and restarts it when the trigger ends.
	Crash
	// SlowDisk multiplies the leader's fsync latency by Factor.
	SlowDisk
	// SlowCPU multiplies the leader's CPU costs by Factor.
	SlowCPU
	// Isolate cuts the leader off from its peers (clients can still reach
	// it).
	Isolate
)

var triggerNames = []string{"spike", "pause", "crash", "slowdisk", "slowcpu", "isolate"}

func (k TriggerKind) String() string {
	if int(k) < len(triggerNames) {
		return triggerNames[k]
	}
	return fmt.Sprintf("TriggerKind(%d)", uint8(k))
}

// ParseTrigger converts a name produced by String back to a TriggerKind.
func ParseTrigger(s string) (TriggerKind, error) {
	for i, n := range triggerNames {
		if n == s {
			return TriggerKind(i), nil
		}
	}
	return 0, fmt.Errorf("unknown trigger %q (want one of %s)", s, strings.Join(triggerNames, ", "))
}

// Trigger is a transient event: it starts At into the run, targets the
// node leading at that moment, and is reverted after For.
type Trigger struct {
	Kind   TriggerKind
	At     time.Duration
	For    time.Duration
	Factor float64
}

// Scenario is one performance run.
type Scenario struct {
	Options  Options
	Workload Workload
	// Duration is measured from the moment the first leader is elected,
	// which is when the workload starts.
	Duration time.Duration
	Triggers []Trigger
	// Bucket is the width of the timeline's intervals.
	Bucket time.Duration
}

// Use configures the scenario for a system.
func (sc *Scenario) Use(sys system.System) {
	sc.Options.Replica.Keel = sys.Keel
	sc.Options.Discipline = sys.Discipline
	sc.Workload.Policy = sys.Policy
}

// Result is the outcome of a performance run.
type Result struct {
	Width   time.Duration
	Buckets []Bucket
	// Work is each node's cumulative work, indexed by node ID - 1.
	Work   []replica.Work
	Stats  []NodeStats
	Events uint64
}

// Run executes a performance scenario.
func Run(sc Scenario) (*Result, error) {
	if sc.Bucket <= 0 {
		sc.Bucket = 100 * time.Millisecond
	}
	c := New(sc.Options)
	// Let the cluster elect its first leader before offering load.
	for c.Leader() == 0 && c.Now() < 10*time.Second {
		if err := c.RunFor(10 * time.Millisecond); err != nil {
			return nil, err
		}
	}
	if c.Leader() == 0 {
		return nil, fmt.Errorf("sim: no leader elected")
	}
	base := c.Now()
	rec := newRecorder(sc.Bucket, base)
	var members []raft.NodeID
	for i := 1; i <= sc.Options.Voters; i++ {
		members = append(members, raft.NodeID(i))
	}
	g := newLoadGen(c, sc.Workload, rec, members)

	// Classify each command-carrying entry when it is first applied.
	var firstApplied uint64
	executed := make(map[sessKey]bool)
	c.OnApply(func(n *Node, e raft.Entry) {
		if e.Index <= firstApplied {
			return
		}
		firstApplied = e.Index
		if e.Type != raft.EntryNormal || len(e.Data) == 0 {
			return
		}
		cmd, err := kv.DecodeCommand(e.Data)
		if err != nil {
			return
		}
		k := sessKey{cmd.ClientID, cmd.Seq}
		g.committed(c.Now(), cmd, executed[k])
		executed[k] = true
	})
	c.OnRole(func(n *Node, ss raft.SoftState, term uint64) {
		if ss.State == raft.StateLeader {
			rec.election(c.Now())
		}
	})

	for _, tr := range sc.Triggers {
		scheduleTrigger(c, g, base, tr)
	}
	startSampler(c, rec, base, sc.Bucket)
	g.start()
	if err := c.RunUntil(base + sc.Duration); err != nil {
		return nil, err
	}
	g.stopped = true
	rec.close()
	res := &Result{Width: sc.Bucket, Buckets: rec.buckets, Events: c.Events()}
	if n := int(sc.Duration / sc.Bucket); len(res.Buckets) > n {
		res.Buckets = res.Buckets[:n]
	}
	for _, id := range c.ids {
		res.Work = append(res.Work, c.nodes[id].Work())
		res.Stats = append(res.Stats, c.nodes[id].stats)
	}
	return res, nil
}

func scheduleTrigger(c *Cluster, g *loadGen, base time.Duration, tr Trigger) {
	var target raft.NodeID
	c.At(base+tr.At, func() {
		target = c.Leader()
		switch tr.Kind {
		case Spike:
			g.factor = tr.Factor
			return
		case Pause:
			c.Pause(target)
		case Crash:
			c.Crash(target)
		case SlowDisk:
			c.SetSlowdown(target, 1, tr.Factor)
		case SlowCPU:
			c.SetSlowdown(target, tr.Factor, 1)
		case Isolate:
			c.Isolate(target, false)
		}
	})
	c.At(base+tr.At+tr.For, func() {
		switch tr.Kind {
		case Spike:
			g.factor = 1
		case Pause:
			c.Resume(target)
		case Crash:
			c.Restart(target)
		case SlowDisk, SlowCPU:
			c.SetSlowdown(target, 1, 1)
		case Isolate:
			c.Heal()
		}
	})
}

// startSampler records per-node state at the end of every bucket.
func startSampler(c *Cluster, rec *Recorder, base, width time.Duration) {
	prevCPU := make([]time.Duration, len(c.ids))
	prevWork := make([]replica.Work, len(c.ids))
	prevStats := make([]NodeStats, len(c.ids))
	// The sample taken at the end of bucket k, at base+(k+1)*width,
	// describes bucket k.
	k := 0
	var sample func()
	sample = func() {
		b := rec.at(base + time.Duration(k)*width)
		b.Utilization = make([]float64, len(c.ids))
		b.Leader = c.Leader()
		for i, id := range c.ids {
			n := c.nodes[id]
			b.Utilization[i] = min(1, float64(n.stats.CPU-prevCPU[i])/float64(width))
			prevCPU[i] = n.stats.CPU
			w := n.Work()
			pw := prevWork[i]
			b.Proposed += w.Proposed - pw.Proposed
			b.Dropped += w.Dropped - pw.Dropped
			b.Rejected += w.Rejected - pw.Rejected
			b.Coalesced += w.Coalesced - pw.Coalesced
			b.CacheHits += w.CacheHits - pw.CacheHits
			prevWork[i] = w
			b.PeerDrops += n.stats.PeerDrops - prevStats[i].PeerDrops
			b.ClientDrops += n.stats.ClientDrops - prevStats[i].ClientDrops
			prevStats[i] = n.stats
			if id == b.Leader {
				b.LeaderUtil = b.Utilization[i]
				b.PeerQueue, b.ClientQueue = n.InboxLen()
			}
		}
		k++
		c.At(base+time.Duration(k+1)*width, sample)
	}
	c.At(base+width, sample)
}
