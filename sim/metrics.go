package sim

import (
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/raft"
)

type commitKind uint8

const (
	commitUseful    commitKind = iota // first execution, client still waiting
	commitDuplicate                   // a retry of a command that already executed
	commitLate                        // first execution after the client gave up
)

// Bucket holds what happened during one interval of a run. Counts are
// totals for the interval; rates are derived by dividing by its width.
type Bucket struct {
	Start time.Duration

	// Client side.
	Offered     uint64 // operations started
	Attempts    uint64 // requests sent, including retries
	Retries     uint64
	Goodput     uint64 // operations that succeeded
	GaveUp      uint64 // operations abandoned by their client
	Overloaded  uint64 // CodeOverloaded responses
	Redirects   uint64 // CodeNotLeader responses
	Unavailable uint64 // CodeUnavailable responses
	latencies   []time.Duration
	P50, P99    time.Duration // latency of successful operations

	// Log: entries carrying commands, counted when first committed.
	Commits    uint64
	Duplicates uint64 // re-executions of a retried command (no state change)
	Late       uint64 // executed after the client had given up

	// Cluster.
	Elections uint64 // nodes that became leader
	Leader    raft.NodeID
	// Utilization is the fraction of the interval each node's event loop
	// spent computing (not waiting for fsync), indexed by node ID - 1.
	Utilization []float64
	LeaderUtil  float64
	ClientQueue int // client requests queued at the leader at the end
	PeerQueue   int // peer messages queued at the leader at the end

	// Server-side work, summed over nodes.
	Proposed    uint64
	Dropped     uint64 // K2
	Rejected    uint64 // K4
	Coalesced   uint64 // K3, attached to an in-flight entry
	CacheHits   uint64 // K3, answered from the session table
	PeerDrops   uint64 // inbox overflow
	ClientDrops uint64
}

// Recorder accumulates a run's metrics into fixed-width buckets.
type Recorder struct {
	width   time.Duration
	base    time.Duration
	buckets []Bucket
}

func newRecorder(width, base time.Duration) *Recorder {
	return &Recorder{width: width, base: base}
}

func (r *Recorder) at(now time.Duration) *Bucket {
	i := int((now - r.base) / r.width)
	if i < 0 {
		i = 0
	}
	for len(r.buckets) <= i {
		r.buckets = append(r.buckets, Bucket{Start: time.Duration(len(r.buckets)) * r.width})
	}
	return &r.buckets[i]
}

func (r *Recorder) offered(now time.Duration) { r.at(now).Offered++ }

func (r *Recorder) attempt(now time.Duration, retry bool) {
	b := r.at(now)
	b.Attempts++
	if retry {
		b.Retries++
	}
}

func (r *Recorder) response(now time.Duration, code api.Code) {
	b := r.at(now)
	switch code {
	case api.CodeOverloaded:
		b.Overloaded++
	case api.CodeNotLeader:
		b.Redirects++
	case api.CodeUnavailable:
		b.Unavailable++
	}
}

func (r *Recorder) success(now, latency time.Duration) {
	b := r.at(now)
	b.Goodput++
	b.latencies = append(b.latencies, latency)
}

func (r *Recorder) gaveUp(now time.Duration) { r.at(now).GaveUp++ }

func (r *Recorder) commit(now time.Duration, k commitKind) {
	b := r.at(now)
	b.Commits++
	switch k {
	case commitDuplicate:
		b.Duplicates++
	case commitLate:
		b.Late++
	}
}

func (r *Recorder) election(now time.Duration) { r.at(now).Elections++ }

func (r *Recorder) close() {
	for i := range r.buckets {
		b := &r.buckets[i]
		if len(b.latencies) > 0 {
			slices.Sort(b.latencies)
			b.P50 = percentile(b.latencies, 0.50)
			b.P99 = percentile(b.latencies, 0.99)
		}
	}
}

func percentile(sorted []time.Duration, q float64) time.Duration {
	i := int(q * float64(len(sorted)-1))
	return sorted[i]
}

// Summary aggregates the buckets of a window. Rates are per second.
type Summary struct {
	Offered, Attempts, Goodput, GaveUp float64
	Commits, Duplicates, Late          float64
	Overloaded                         float64
	// GoodputRatio is Goodput / Offered.
	GoodputRatio float64
	// Amplification is Attempts / Offered.
	Amplification float64
	P50, P99      time.Duration
	Elections     uint64
	LeaderUtil    float64
}

// Window summarizes the buckets that start in [from, to).
func (res *Result) Window(from, to time.Duration) Summary {
	var s Summary
	var lat []time.Duration
	n := 0
	for _, b := range res.Buckets {
		if b.Start < from || b.Start >= to {
			continue
		}
		n++
		s.Offered += float64(b.Offered)
		s.Attempts += float64(b.Attempts)
		s.Goodput += float64(b.Goodput)
		s.GaveUp += float64(b.GaveUp)
		s.Commits += float64(b.Commits)
		s.Duplicates += float64(b.Duplicates)
		s.Late += float64(b.Late)
		s.Overloaded += float64(b.Overloaded)
		s.Elections += b.Elections
		s.LeaderUtil += b.LeaderUtil
		lat = append(lat, b.latencies...)
	}
	if n == 0 {
		return s
	}
	secs := (time.Duration(n) * res.Width).Seconds()
	for _, p := range []*float64{&s.Offered, &s.Attempts, &s.Goodput, &s.GaveUp, &s.Commits, &s.Duplicates, &s.Late, &s.Overloaded} {
		*p /= secs
	}
	s.LeaderUtil /= float64(n)
	if s.Offered > 0 {
		s.GoodputRatio = s.Goodput / s.Offered
		s.Amplification = s.Attempts / s.Offered
	}
	if len(lat) > 0 {
		slices.Sort(lat)
		s.P50, s.P99 = percentile(lat, 0.5), percentile(lat, 0.99)
	}
	return s
}

// WriteCSV writes the timeline, one row per bucket, with rates per second.
func (res *Result) WriteCSV(w io.Writer) error {
	sec := res.Width.Seconds()
	if _, err := fmt.Fprintln(w, "t,offered,attempts,retries,goodput,gaveup,overloaded,redirects,unavailable,"+
		"p50_ms,p99_ms,commits,duplicates,late,elections,leader,leader_util,client_queue,peer_queue,"+
		"proposed,dropped,rejected,coalesced,cache_hits,peer_drops,client_drops"); err != nil {
		return err
	}
	rate := func(v uint64) float64 { return float64(v) / sec }
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	for _, b := range res.Buckets {
		_, err := fmt.Fprintf(w, "%.3f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.3f,%.3f,%.0f,%.0f,%.0f,%d,%d,%.3f,%d,%d,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f\n",
			b.Start.Seconds(), rate(b.Offered), rate(b.Attempts), rate(b.Retries), rate(b.Goodput), rate(b.GaveUp),
			rate(b.Overloaded), rate(b.Redirects), rate(b.Unavailable), ms(b.P50), ms(b.P99),
			rate(b.Commits), rate(b.Duplicates), rate(b.Late), b.Elections, b.Leader, b.LeaderUtil,
			b.ClientQueue, b.PeerQueue, rate(b.Proposed), rate(b.Dropped), rate(b.Rejected),
			rate(b.Coalesced), rate(b.CacheHits), rate(b.PeerDrops), rate(b.ClientDrops))
		if err != nil {
			return err
		}
	}
	return nil
}
