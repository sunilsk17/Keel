package sim

import (
	"math/rand/v2"
	"time"

	"github.com/sunilsk17/Keel/raft"
)

// clientHost is the network endpoint of all clients. Partitions may cut a
// replica off from clients as well as from its peers.
const clientHost raft.NodeID = 0

// NetConfig describes the network between replicas and between clients and
// replicas.
type NetConfig struct {
	// Latency is the minimum one-way delay.
	Latency time.Duration
	// Jitter is the mean of an exponentially distributed delay added to
	// Latency.
	Jitter time.Duration
	// Drop and Duplicate are per-message probabilities.
	Drop      float64
	Duplicate float64
	// Reorder lets messages on the same link overtake each other. When it is
	// false every link delivers in order, as a TCP connection does.
	Reorder bool
}

// DefaultNet is a quiet LAN: 100µs one-way latency with a little jitter,
// in-order delivery and no loss.
func DefaultNet() NetConfig {
	return NetConfig{Latency: 100 * time.Microsecond, Jitter: 20 * time.Microsecond}
}

type link struct{ from, to raft.NodeID }

type network struct {
	cfg  NetConfig
	rng  *rand.Rand
	cut  map[link]bool
	last map[link]time.Duration
}

func newNetwork(cfg NetConfig, rng *rand.Rand) *network {
	return &network{cfg: cfg, rng: rng, cut: make(map[link]bool), last: make(map[link]time.Duration)}
}

// arrivals returns when copies of a message sent from one endpoint to
// another at time sent arrive: none if it is lost, two if it is duplicated.
func (n *network) arrivals(from, to raft.NodeID, sent time.Duration) []time.Duration {
	l := link{from, to}
	if n.cut[l] || (n.cfg.Drop > 0 && n.rng.Float64() < n.cfg.Drop) {
		return nil
	}
	copies := 1
	if n.cfg.Duplicate > 0 && n.rng.Float64() < n.cfg.Duplicate {
		copies = 2
	}
	out := make([]time.Duration, 0, copies)
	for range copies {
		at := sent + n.cfg.Latency
		if n.cfg.Jitter > 0 {
			at += time.Duration(n.rng.ExpFloat64() * float64(n.cfg.Jitter))
		}
		if !n.cfg.Reorder {
			at = max(at, n.last[l])
			n.last[l] = at
		}
		out = append(out, at)
	}
	return out
}

// isolate cuts every link between id and the other endpoints in ids, in
// both directions. If clients is set the replica is cut off from clients
// too.
func (n *network) isolate(id raft.NodeID, ids []raft.NodeID, clients bool) {
	for _, o := range ids {
		if o != id {
			n.cut[link{id, o}], n.cut[link{o, id}] = true, true
		}
	}
	if clients {
		n.cut[link{id, clientHost}], n.cut[link{clientHost, id}] = true, true
	}
}

// split partitions the replicas into two sides that cannot reach each
// other. Clients can reach both.
func (n *network) split(a, b []raft.NodeID) {
	for _, x := range a {
		for _, y := range b {
			n.cut[link{x, y}], n.cut[link{y, x}] = true, true
		}
	}
}

func (n *network) heal() { clear(n.cut) }
