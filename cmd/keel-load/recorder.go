package main

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/client"
	"github.com/sunilsk17/Keel/raft"
)

// bucket holds one interval of the timeline. Client-side counts come from
// the load generator; the rest is sampled from the servers' /status.
type bucket struct {
	offered, attempts, retries, goodput, gaveup  uint64
	overloaded, redirects, unavailable, timeouts uint64
	latencies                                    []time.Duration

	leader      raft.NodeID
	elections   uint64
	leaderCPU   float64 // CPU cores used by the leader's process
	clientQueue int
	peerQueue   int
	commits     uint64
	duplicates  uint64
	proposed    uint64
	dropped     uint64
	rejected    uint64
	coalesced   uint64
	cacheHits   uint64
	peerDrops   uint64
	clientDrops uint64
}

type recorder struct {
	width time.Duration
	start time.Time

	mu      sync.Mutex
	buckets []bucket
}

func newRecorder(width, duration time.Duration) *recorder {
	n := int((duration + width - 1) / width)
	return &recorder{width: width, buckets: make([]bucket, n)}
}

// at returns the bucket for time t, or nil past the end of the run.
// r.mu must be held.
func (r *recorder) at(t time.Time) *bucket {
	i := int(t.Sub(r.start) / r.width)
	if i < 0 || i >= len(r.buckets) {
		return nil
	}
	return &r.buckets[i]
}

func (r *recorder) offered(t time.Time) {
	r.mu.Lock()
	if b := r.at(t); b != nil {
		b.offered++
	}
	r.mu.Unlock()
}

// attempt is the client library's observer.
func (r *recorder) attempt(a client.Attempt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.at(time.Now())
	if b == nil {
		return
	}
	b.attempts++
	if a.Number > 1 {
		b.retries++
	}
	switch {
	case a.Response == nil:
		b.timeouts++
	case a.Response.Code == api.CodeOverloaded:
		b.overloaded++
	case a.Response.Code == api.CodeNotLeader:
		b.redirects++
	case a.Response.Code == api.CodeUnavailable:
		b.unavailable++
	}
}

func (r *recorder) done(arrival, now time.Time, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.at(now)
	if b == nil {
		return
	}
	switch {
	case err == nil:
		b.goodput++
		b.latencies = append(b.latencies, now.Sub(arrival))
	case errors.Is(err, client.ErrGaveUp):
		b.gaveup++
	}
}

func (r *recorder) writeCSV(w io.Writer) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, err := fmt.Fprintln(w, "t,offered,attempts,retries,goodput,gaveup,overloaded,redirects,unavailable,timeouts,"+
		"p50_ms,p99_ms,commits,duplicates,elections,leader,leader_cpu,client_queue,peer_queue,"+
		"proposed,dropped,rejected,coalesced,cache_hits,peer_drops,client_drops"); err != nil {
		return err
	}
	sec := r.width.Seconds()
	rate := func(v uint64) float64 { return float64(v) / sec }
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	for i := range r.buckets {
		b := &r.buckets[i]
		slices.Sort(b.latencies)
		_, err := fmt.Fprintf(w, "%.3f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.3f,%.3f,"+
			"%.0f,%.0f,%d,%d,%.3f,%d,%d,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f\n",
			(time.Duration(i) * r.width).Seconds(), rate(b.offered), rate(b.attempts), rate(b.retries),
			rate(b.goodput), rate(b.gaveup), rate(b.overloaded), rate(b.redirects), rate(b.unavailable),
			rate(b.timeouts), ms(percentile(b.latencies, 0.5)), ms(percentile(b.latencies, 0.99)),
			rate(b.commits), rate(b.duplicates), b.elections, b.leader, b.leaderCPU, b.clientQueue, b.peerQueue,
			rate(b.proposed), rate(b.dropped), rate(b.rejected), rate(b.coalesced), rate(b.cacheHits),
			rate(b.peerDrops), rate(b.clientDrops))
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *recorder) summary(w io.Writer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var offered, attempts, goodput, gaveup uint64
	var lat []time.Duration
	for _, b := range r.buckets {
		offered += b.offered
		attempts += b.attempts
		goodput += b.goodput
		gaveup += b.gaveup
		lat = append(lat, b.latencies...)
	}
	slices.Sort(lat)
	sec := r.width.Seconds() * float64(len(r.buckets))
	amp := 0.0
	if offered > 0 {
		amp = float64(attempts) / float64(offered)
	}
	fmt.Fprintf(w, "offered %.0f/s, goodput %.0f/s, gave up %d, %.2f attempts per operation, p50 %v, p99 %v\n",
		float64(offered)/sec, float64(goodput)/sec, gaveup, amp,
		percentile(lat, 0.5).Round(10*time.Microsecond), percentile(lat, 0.99).Round(10*time.Microsecond))
}
