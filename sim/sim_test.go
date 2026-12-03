package sim

import (
	"flag"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/replica"
)

var campaignSeeds = flag.Int("seeds", 0, "number of seeds per system in TestCampaign (default 10, or 2 with -short)")

func TestEngineOrdersEvents(t *testing.T) {
	var e engine
	var got []int
	e.at(20, func() { got = append(got, 3) })
	e.at(10, func() { got = append(got, 1) })
	e.at(10, func() { got = append(got, 2) })
	e.at(30, func() {
		got = append(got, 4)
		e.at(5, func() { got = append(got, 5) }) // in the past: runs now
	})
	e.runUntil(100)
	if !reflect.DeepEqual(got, []int{1, 2, 3, 4, 5}) || e.now != 100 {
		t.Fatalf("order %v, now %v", got, e.now)
	}
}

func TestNetworkFIFOAndPartitions(t *testing.T) {
	n := newNetwork(NetConfig{Latency: time.Millisecond, Jitter: 5 * time.Millisecond}, rand.New(rand.NewPCG(1, 2)))
	last := time.Duration(0)
	for i := range 1000 {
		at := n.arrivals(1, 2, time.Duration(i)*time.Microsecond)
		if len(at) != 1 || at[0] < last {
			t.Fatalf("message %d overtook its predecessor", i)
		}
		last = at[0]
	}
	n.split([]raft.NodeID{1}, []raft.NodeID{2, 3})
	if len(n.arrivals(1, 3, 0)) != 0 || len(n.arrivals(3, 1, 0)) != 0 || len(n.arrivals(2, 3, 0)) != 1 {
		t.Fatal("partition not applied")
	}
	if len(n.arrivals(clientHost, 1, 0)) != 1 {
		t.Fatal("split cut clients off")
	}
	n.heal()
	if len(n.arrivals(1, 3, 0)) != 1 {
		t.Fatal("heal did not restore the link")
	}
}

func shortScenario(sys System, rate float64, d time.Duration) Scenario {
	sc := Scenario{Options: DefaultOptions(), Workload: DefaultWorkload(rate), Duration: d}
	sys.Apply(&sc)
	return sc
}

func TestDeterminism(t *testing.T) {
	sc := shortScenario(Baseline(), 3000, 3*time.Second)
	sc.Triggers = []Trigger{{Kind: Pause, At: time.Second, For: time.Second}}
	a, err := Run(sc)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Run(sc)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("two runs with the same seed differ")
	}
	sc.Options.Seed = 2
	c, _ := Run(sc)
	if reflect.DeepEqual(a.Buckets, c.Buckets) {
		t.Fatal("different seeds produced identical runs")
	}
}

func TestLowLoadServesEverything(t *testing.T) {
	for _, sys := range []System{Baseline(), Keel()} {
		res, err := Run(shortScenario(sys, 1000, 4*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		s := res.Window(time.Second, 4*time.Second)
		if s.GoodputRatio < 0.97 || s.GaveUp > 0 || s.Amplification > 1.01 || s.P99 > 20*time.Millisecond {
			t.Errorf("%s at low load: %+v", sys.Name, s)
		}
	}
}

func TestPauseStopsWorkAndResumeRestartsIt(t *testing.T) {
	c := New(DefaultOptions())
	if err := c.RunFor(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	lead := c.Leader()
	n := c.Node(lead)
	c.Pause(lead)
	before := n.Stats().Iterations
	c.RunFor(2 * time.Second)
	if n.Stats().Iterations != before {
		t.Fatal("paused node kept running")
	}
	if l := c.Leader(); l == 0 || l == lead {
		t.Fatalf("no failover while leader %d paused (leader %d)", lead, l)
	}
	c.Resume(lead)
	c.RunFor(time.Second)
	if n.Stats().Iterations == before {
		t.Fatal("resumed node did not run")
	}
	if n.Replica().IsLeader() {
		t.Fatal("old leader did not step down after resuming")
	}
}

func TestCrashLosesOnlyVolatileState(t *testing.T) {
	c := New(DefaultOptions())
	c.RunFor(2 * time.Second)
	lead := c.Leader()
	var got []api.Response
	for i := range 20 {
		cmd := kv.Command{ClientID: 1, Seq: uint64(i + 1), Ack: uint64(i + 1), Op: kv.OpAppend, Key: "k", Value: []byte("x")}
		c.Send(lead, api.Request{ID: c.NextRequestID(), Command: cmd}, func(r api.Response) { got = append(got, r) })
		c.RunFor(5 * time.Millisecond)
	}
	c.RunFor(100 * time.Millisecond)
	if len(got) != 20 {
		t.Fatalf("%d responses", len(got))
	}
	for _, id := range c.IDs() {
		c.Crash(id)
	}
	for _, id := range c.IDs() {
		c.Restart(id)
	}
	c.RunFor(3 * time.Second)
	for _, id := range c.IDs() {
		if v := string(c.Node(id).Replica().Store().Get("k").Value); len(v) != 20 {
			t.Fatalf("node %d recovered %q", id, v)
		}
	}
}

func TestFullInboxDropsAreCounted(t *testing.T) {
	opts := DefaultOptions()
	opts.InboxCap = 8
	c := New(opts)
	c.RunFor(2 * time.Second)
	lead := c.Leader()
	c.Pause(lead)
	for i := range 100 {
		c.Send(lead, api.Request{ID: uint64(i + 1), Command: kv.Command{Op: kv.OpGet, Key: "k"}}, func(api.Response) {})
	}
	c.RunFor(10 * time.Millisecond)
	if d := c.Node(lead).Stats().ClientDrops; d < 90 {
		t.Fatalf("expected most requests dropped, got %d drops", d)
	}
}

// TestCampaign runs randomized fault campaigns with every oracle enabled.
// Use -seeds to run more.
func TestCampaign(t *testing.T) {
	seeds := *campaignSeeds
	if seeds == 0 {
		seeds = 10
		if testing.Short() {
			seeds = 2
		}
	}
	for _, sys := range []System{Baseline(), Keel()} {
		for seed := 1; seed <= seeds; seed++ {
			res := Check(DefaultCheckConfig(uint64(seed), sys))
			if res.Failed() {
				t.Errorf("%s %v", sys.Name, res)
				for _, line := range res.Trace {
					t.Log(line)
				}
			}
			if res.Linearizability == 2 {
				t.Logf("%s seed %d: linearizability check inconclusive", sys.Name, seed)
			}
		}
	}
}

// TestLeaderPauseMetastability checks the main result as a
// regression test: at 60% load a two-second leader pause leaves the
// baseline with no goodput long after the pause ends, while Keel recovers.
func TestLeaderPauseMetastability(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	ratio := func(sys System) float64 {
		sc := shortScenario(sys, 3000, 20*time.Second)
		sc.Triggers = []Trigger{{Kind: Pause, At: 5 * time.Second, For: 2 * time.Second}}
		res, err := Run(sc)
		if err != nil {
			t.Fatal(err)
		}
		return res.Window(15*time.Second, 20*time.Second).GoodputRatio
	}
	if r := ratio(Baseline()); r > 0.2 {
		t.Errorf("baseline recovered (goodput ratio %.2f); expected a metastable failure", r)
	}
	if r := ratio(Keel()); r < 0.95 {
		t.Errorf("keel did not recover (goodput ratio %.2f)", r)
	}
}

// TestSustainedOverload checks graceful degradation: at 120% of capacity
// Keel keeps serving close to capacity while the baseline collapses.
func TestSustainedOverload(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	goodput := func(sys System) float64 {
		res, err := Run(shortScenario(sys, 6000, 10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		return res.Window(5*time.Second, 10*time.Second).Goodput
	}
	if g := goodput(Baseline()); g > 1000 {
		t.Errorf("baseline goodput %.0f under sustained overload; expected collapse", g)
	}
	if g := goodput(Keel()); g < 4500 {
		t.Errorf("keel goodput %.0f under sustained overload; expected close to capacity", g)
	}
}

func TestParseSystem(t *testing.T) {
	keelSys := Keel()
	if !keelSys.Keel.Priority || !keelSys.Keel.Admission || !keelSys.Policy.HonorRetryAfter || keelSys.Discipline != replica.Priority {
		t.Fatalf("keel: %+v", keelSys)
	}
	base := Baseline()
	if base.Keel.Name() != "baseline" || base.Discipline != replica.FIFO || base.Policy.HonorRetryAfter {
		t.Fatalf("baseline: %+v", base)
	}
	s, err := ParseSystem("keel-K3")
	if err != nil || s.Keel.Coalesce || !s.Keel.Deadline || !s.Policy.HonorRetryAfter {
		t.Fatalf("keel-K3: %+v %v", s, err)
	}
	s, err = ParseSystem("K2+K4/rr/aggressive")
	if err != nil || !s.Keel.Deadline || !s.Keel.Admission || s.Keel.Priority || s.Discipline != replica.RoundRobin || s.Policy.Name != "aggressive" {
		t.Fatalf("K2+K4/rr/aggressive: %+v %v", s, err)
	}
	s, err = ParseSystem("K5")
	if err != nil || s.Keel.Admission || s.Keel.RetryAfter == 0 || !s.Policy.HonorRetryAfter {
		t.Fatalf("K5: %+v %v", s, err)
	}
	for _, bad := range []string{"K9", "keel-K7", "K1/rr", "baseline/slow"} {
		if _, err := ParseSystem(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
