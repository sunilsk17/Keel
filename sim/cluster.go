package sim

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/replica"
)

// Options configure a simulated cluster.
type Options struct {
	// Voters is the size of the founding membership, with IDs 1..Voters.
	Voters int
	// Spares is the number of additional IDs that membership changes may
	// add. A spare starts with empty storage when it is added and its ID is
	// never reused.
	Spares int
	Seed   uint64
	// Tick is the interval of the replicas' logical clocks.
	Tick time.Duration
	// Replica is the template for every replica's configuration. ID, Seed
	// and Hooks are filled in per node.
	Replica replica.Config
	// Discipline and InboxCap configure every node's inbox.
	Discipline replica.Discipline
	InboxCap   int
	Cost       CostModel
	Net        NetConfig
	// Check enables the safety checker.
	Check bool
}

// DefaultOptions returns a three-node cluster with a 10ms tick (so a 500ms
// election timeout and 50ms heartbeats), the default cost model, a quiet
// LAN and an inbox bounded at 4096 events, the size of etcd's receive
// buffer.
func DefaultOptions() Options {
	return Options{
		Voters:     3,
		Seed:       1,
		Tick:       10 * time.Millisecond,
		Replica:    replica.DefaultConfig(0),
		Discipline: replica.FIFO,
		InboxCap:   4096,
		Cost:       DefaultCost(),
		Net:        DefaultNet(),
	}
}

// Cluster is a simulated replica group together with its network and
// virtual clock. It is not safe for concurrent use; independent clusters
// may run in parallel.
type Cluster struct {
	opts  Options
	eng   engine
	rng   *rand.Rand
	net   *network
	nodes map[raft.NodeID]*Node
	ids   []raft.NodeID

	checker *checker
	onApply []func(n *Node, e raft.Entry)
	onRole  []func(n *Node, ss raft.SoftState, term uint64)

	nextReqID uint64
	// failure is the first internal error (a replica returning an error),
	// which ends the run.
	failure error
}

// Node is one simulated server.
type Node struct {
	c       *Cluster
	id      raft.NodeID
	storage *replica.MemStorage
	rep     *replica.Replica
	inbox   *replica.Inbox

	started bool // a spare is not started until it is added
	up      bool
	paused  bool
	inc     uint64 // incarnation, incremented by every crash

	phase      time.Duration // offset of this node's ticks
	nextTick   time.Duration
	busyUntil  time.Duration
	runPending bool
	runAt      time.Duration
	runGen     uint64

	last    replica.Work // counters at the last charge
	base    replica.Work // counters of earlier incarnations
	replies []reply

	cpuFactor  float64
	diskFactor float64
	stats      NodeStats
}

// NodeStats are runtime statistics kept by the simulator for one node.
type NodeStats struct {
	CPU         time.Duration // time the event loop spent computing
	Disk        time.Duration // time it spent blocked on fsync
	Iterations  uint64
	PeerDrops   uint64 // peer messages lost to a full inbox
	ClientDrops uint64 // client requests lost to a full inbox
	Crashes     uint64
}

type reply struct {
	resp api.Response
	to   func(api.Response)
}

// New builds a cluster and starts its founding members.
func New(opts Options) *Cluster {
	if opts.Voters < 1 {
		panic("sim: need at least one voter")
	}
	if opts.Tick <= 0 {
		opts.Tick = 10 * time.Millisecond
	}
	if opts.Cost.Batch <= 0 {
		opts.Cost.Batch = 64
	}
	c := &Cluster{
		opts:  opts,
		rng:   rand.New(rand.NewPCG(opts.Seed, 0x73696d)),
		nodes: make(map[raft.NodeID]*Node),
	}
	c.net = newNetwork(opts.Net, rand.New(rand.NewPCG(opts.Seed, 0x6e6574)))
	if opts.Check {
		c.checker = newChecker(c)
	}
	var voters []raft.NodeID
	for i := 1; i <= opts.Voters+opts.Spares; i++ {
		id := raft.NodeID(i)
		c.ids = append(c.ids, id)
		c.nodes[id] = &Node{c: c, id: id, phase: time.Duration(c.rng.Int64N(int64(opts.Tick))), cpuFactor: 1, diskFactor: 1}
		if i <= opts.Voters {
			voters = append(voters, id)
		}
	}
	boot := raft.Bootstrap(voters)
	for _, id := range voters {
		n := c.nodes[id]
		n.storage = replica.NewMemStorage(boot)
		n.start()
	}
	return c
}

// Now returns the virtual time.
func (c *Cluster) Now() time.Duration { return c.eng.now }

// At schedules fn at virtual time t.
func (c *Cluster) At(t time.Duration, fn func()) { c.eng.at(t, fn) }

// After schedules fn d from now.
func (c *Cluster) After(d time.Duration, fn func()) { c.eng.after(d, fn) }

// RunUntil advances virtual time to t. It stops early if a replica fails.
func (c *Cluster) RunUntil(t time.Duration) error {
	for c.failure == nil && c.eng.now < t {
		next := min(t, c.eng.now+100*time.Millisecond)
		c.eng.runUntil(next)
	}
	return c.failure
}

// RunFor advances virtual time by d.
func (c *Cluster) RunFor(d time.Duration) error { return c.RunUntil(c.eng.now + d) }

// Events returns the number of events executed so far.
func (c *Cluster) Events() uint64 { return c.eng.processed }

// IDs returns every node ID, including spares.
func (c *Cluster) IDs() []raft.NodeID { return slices.Clone(c.ids) }

// Node returns the node with the given ID.
func (c *Cluster) Node(id raft.NodeID) *Node { return c.nodes[id] }

// Rand returns the cluster's random source, for workloads and fault
// schedules that must be reproducible with the run.
func (c *Cluster) Rand() *rand.Rand { return c.rng }

// Violations returns the safety violations found so far.
func (c *Cluster) Violations() []string {
	if c.checker == nil {
		return nil
	}
	return c.checker.violations
}

// Leader returns the running node that considers itself leader in the
// highest term, or zero.
func (c *Cluster) Leader() raft.NodeID {
	var best raft.NodeID
	var term uint64
	for _, id := range c.ids {
		n := c.nodes[id]
		if n.up && !n.paused && n.rep.IsLeader() && n.rep.Term() >= term {
			best, term = id, n.rep.Term()
		}
	}
	return best
}

// Members returns the voters according to the given node's latest
// configuration.
func (c *Cluster) Members(id raft.NodeID) []raft.NodeID {
	n := c.nodes[id]
	if n == nil || !n.up {
		return nil
	}
	return slices.Clone(n.rep.Status().Conf.Voters)
}

// OnApply registers a function called for every entry applied on any node.
func (c *Cluster) OnApply(fn func(n *Node, e raft.Entry)) { c.onApply = append(c.onApply, fn) }

// OnRole registers a function called whenever a node's role or known
// leader changes.
func (c *Cluster) OnRole(fn func(n *Node, ss raft.SoftState, term uint64)) {
	c.onRole = append(c.onRole, fn)
}

func (c *Cluster) fail(err error) {
	if c.failure == nil {
		c.failure = err
	}
}

// ---- nodes ----

// ID returns the node's ID.
func (n *Node) ID() raft.NodeID { return n.id }

// Up reports whether the node is running (it may still be paused).
func (n *Node) Up() bool { return n.up }

// Paused reports whether the node is paused.
func (n *Node) Paused() bool { return n.paused }

// Replica returns the node's current replica, or nil while it is down.
func (n *Node) Replica() *replica.Replica {
	if !n.up {
		return nil
	}
	return n.rep
}

// Stats returns the simulator's statistics for the node.
func (n *Node) Stats() NodeStats { return n.stats }

// InboxLen returns the number of queued peer messages and client requests.
func (n *Node) InboxLen() (peer, client int) {
	if !n.up {
		return 0, 0
	}
	return n.inbox.Len() - n.inbox.ClientLen(), n.inbox.ClientLen()
}

// Work returns the node's work counters, cumulative across restarts.
func (n *Node) Work() replica.Work {
	if !n.up {
		return n.base
	}
	return addWork(n.base, n.rep.Work())
}

func addWork(a, b replica.Work) replica.Work {
	va, vb := reflect.ValueOf(&a).Elem(), reflect.ValueOf(b)
	for i := range va.NumField() {
		va.Field(i).SetUint(va.Field(i).Uint() + vb.Field(i).Uint())
	}
	return a
}

func (n *Node) start() {
	c := n.c
	cfg := c.opts.Replica
	cfg.ID = n.id
	cfg.Seed = c.opts.Seed*1_000_003 + uint64(n.id)*7919 + n.inc
	cfg.Hooks = replica.Hooks{
		OnApply: func(e raft.Entry) {
			for _, fn := range c.onApply {
				fn(n, e)
			}
		},
		OnRestore: func(s *raft.Snapshot) {
			if c.checker != nil {
				c.checker.restored(n, s)
			}
		},
		OnRole: func(ss raft.SoftState, term uint64) {
			for _, fn := range c.onRole {
				fn(n, ss, term)
			}
		},
	}
	rep, err := replica.New(cfg, n.storage, n.storage.State())
	if err != nil {
		c.fail(fmt.Errorf("node %d: restart: %w", n.id, err))
		return
	}
	n.rep = rep
	n.last = replica.Work{}
	n.inbox = replica.NewInbox(c.opts.Discipline, c.opts.InboxCap)
	n.started, n.up, n.paused = true, true, false
	n.busyUntil = c.eng.now
	n.alignTick(c.eng.now)
	n.schedule()
}

// alignTick sets the next tick to the first tick boundary after t. Like a
// Go time.Ticker, a loop that falls behind gets one tick, not one per
// missed interval.
func (n *Node) alignTick(t time.Duration) {
	tick := n.c.opts.Tick
	k := (t-n.phase)/tick + 1
	if t < n.phase {
		k = 0
	}
	n.nextTick = n.phase + k*tick
}

// schedule makes sure an iteration is scheduled for when the node has work:
// immediately if its inbox is non-empty or the replica has more to apply,
// otherwise at its next tick, and never before its current iteration
// completes.
func (n *Node) schedule() {
	if !n.up || n.paused {
		return
	}
	now := n.c.eng.now
	at := n.nextTick
	if n.inbox.Len() > 0 || n.rep.HasReady() {
		at = now
	}
	at = max(at, n.busyUntil, now)
	if n.runPending && n.runAt <= at {
		return
	}
	n.runPending, n.runAt = true, at
	n.runGen++
	gen := n.runGen
	n.c.eng.at(at, func() {
		if gen != n.runGen {
			return
		}
		n.runPending = false
		n.run()
	})
}

// charge returns the CPU and disk time for the work done since the last
// charge.
func (n *Node) charge() (cpu, disk time.Duration) {
	w := n.rep.Work()
	cost := &n.c.opts.Cost
	cpu, disk = cost.cpu(&n.last, &w), cost.disk(&n.last, &w)
	n.last = w
	return cpu, disk
}

// run executes one iteration of the node's event loop.
func (n *Node) run() {
	c := n.c
	t := c.eng.now
	n.stats.Iterations++
	cpu := c.opts.Cost.Iteration
	if t >= n.nextTick {
		n.rep.Tick(t)
		n.alignTick(t)
	}
	for range c.opts.Cost.Batch {
		ev, ok := n.inbox.Pop()
		if !ok {
			break
		}
		if ev.Peer != nil {
			// Step only rejects malformed messages, which the simulator
			// never produces.
			if err := n.rep.Step(*ev.Peer); err != nil {
				c.fail(fmt.Errorf("node %d: step %v: %w", n.id, ev.Peer.Type, err))
				return
			}
		} else {
			n.rep.HandleRequest(*ev.Client, t+cpu)
		}
		d, _ := n.charge()
		cpu += d
	}
	msgs, err := n.rep.Process(t + cpu)
	if err != nil {
		c.fail(err)
		return
	}
	d, disk := n.charge()
	cpu += d
	cpu = time.Duration(float64(cpu) * n.cpuFactor)
	disk = time.Duration(float64(disk) * n.diskFactor)
	n.busyUntil = t + cpu + disk
	n.stats.CPU += cpu
	n.stats.Disk += disk

	// Messages and responses leave when the iteration completes: Ready
	// messages may only be sent after the state they depend on is durable.
	replies := n.replies
	n.replies = nil
	if len(msgs) > 0 || len(replies) > 0 {
		inc := n.inc
		c.eng.at(n.busyUntil, func() {
			if n.inc != inc || !n.up {
				return
			}
			now := c.eng.now
			for _, m := range msgs {
				c.sendPeer(m, now)
			}
			for _, r := range replies {
				c.sendReply(n.id, r, now)
			}
		})
	}
	n.schedule()
}

// ---- network delivery ----

func (c *Cluster) sendPeer(m raft.Message, now time.Duration) {
	for _, at := range c.net.arrivals(m.From, m.To, now) {
		c.eng.at(at, func() { c.deliverPeer(m) })
	}
}

func (c *Cluster) deliverPeer(m raft.Message) {
	n := c.nodes[m.To]
	if n == nil || !n.up {
		return
	}
	if !n.inbox.Push(replica.Event{Peer: &m}) {
		n.stats.PeerDrops++
		return
	}
	n.schedule()
}

func (c *Cluster) sendReply(from raft.NodeID, r reply, now time.Duration) {
	for _, at := range c.net.arrivals(from, clientHost, now) {
		c.eng.at(at, func() { r.to(r.resp) })
	}
}

// NextRequestID returns a fresh request ID.
func (c *Cluster) NextRequestID() uint64 {
	c.nextReqID++
	return c.nextReqID
}

// Send transmits a client request to a replica. reply is called with the
// response if one arrives; it may be called twice if the network
// duplicates the request.
func (c *Cluster) Send(to raft.NodeID, req api.Request, reply func(api.Response)) {
	for _, at := range c.net.arrivals(clientHost, to, c.eng.now) {
		c.eng.at(at, func() { c.deliverRequest(to, req, reply) })
	}
}

func (c *Cluster) deliverRequest(to raft.NodeID, req api.Request, dst func(api.Response)) {
	n := c.nodes[to]
	if n == nil || !n.up {
		return
	}
	inc := n.inc
	cr := replica.ClientRequest{
		Req:     req,
		Arrival: c.eng.now,
		Reply: func(resp api.Response) {
			if n.inc == inc {
				n.replies = append(n.replies, reply{resp: resp, to: dst})
			}
		},
	}
	if !n.inbox.Push(replica.Event{Client: &cr}) {
		n.stats.ClientDrops++
		return
	}
	n.schedule()
}

// ---- faults ----

// Crash stops a node and discards everything it has not persisted: its
// inbox, its state machine and its in-flight messages.
func (c *Cluster) Crash(id raft.NodeID) {
	n := c.nodes[id]
	if n == nil || !n.up {
		return
	}
	n.base = addWork(n.base, n.rep.Work())
	n.up, n.paused = false, false
	n.inc++
	n.runGen++
	n.runPending = false
	n.rep, n.inbox, n.replies = nil, nil, nil
	n.stats.Crashes++
}

// Restart restarts a crashed node from its storage.
func (c *Cluster) Restart(id raft.NodeID) {
	n := c.nodes[id]
	if n == nil || n.up || !n.started {
		return
	}
	n.start()
}

// Pause freezes a node, as SIGSTOP or a long garbage-collection pause
// would: it keeps receiving into its inbox but does no work.
func (c *Cluster) Pause(id raft.NodeID) {
	if n := c.nodes[id]; n != nil && n.up {
		n.paused = true
		n.runGen++
		n.runPending = false
	}
}

// Resume unfreezes a paused node.
func (c *Cluster) Resume(id raft.NodeID) {
	if n := c.nodes[id]; n != nil && n.up && n.paused {
		n.paused = false
		n.busyUntil = max(n.busyUntil, c.eng.now)
		n.schedule()
	}
}

// Isolate cuts a node off from every other node, and from clients if
// clients is set.
func (c *Cluster) Isolate(id raft.NodeID, clients bool) { c.net.isolate(id, c.ids, clients) }

// Split partitions the nodes into two sides that cannot reach each other.
func (c *Cluster) Split(a, b []raft.NodeID) { c.net.split(a, b) }

// Heal removes every partition.
func (c *Cluster) Heal() { c.net.heal() }

// SetSlowdown multiplies a node's CPU and disk service times.
func (c *Cluster) SetSlowdown(id raft.NodeID, cpu, disk float64) {
	if n := c.nodes[id]; n != nil {
		n.cpuFactor, n.diskFactor = cpu, disk
	}
}

// SetNetwork replaces the network's loss, duplication and reordering
// parameters.
func (c *Cluster) SetNetwork(cfg NetConfig) { c.net.cfg = cfg }

// AddVoter starts spare node id with empty storage and asks the leader to
// add it to the membership.
func (c *Cluster) AddVoter(id raft.NodeID) error {
	n := c.nodes[id]
	lead := c.Leader()
	if n == nil || n.started || lead == 0 {
		return fmt.Errorf("sim: cannot add node %d", id)
	}
	if err := c.nodes[lead].rep.ProposeConfChange(raft.ConfChange{Type: raft.ConfChangeAddNode, Node: id}); err != nil {
		return err
	}
	n.storage = replica.NewMemStorage(raft.PersistentState{})
	n.start()
	c.nodes[lead].schedule()
	return nil
}

// RemoveVoter asks the leader to remove node id from the membership. The
// node keeps running until it is crashed.
func (c *Cluster) RemoveVoter(id raft.NodeID) error {
	lead := c.Leader()
	if lead == 0 {
		return fmt.Errorf("sim: no leader")
	}
	if err := c.nodes[lead].rep.ProposeConfChange(raft.ConfChange{Type: raft.ConfChangeRemoveNode, Node: id}); err != nil {
		return err
	}
	c.nodes[lead].schedule()
	return nil
}
