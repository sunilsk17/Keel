// Package keel implements overload control at the boundary where client
// requests enter a replicated log.
//
// A request that has been appended to the log can no longer be shed: every
// replica must store, replicate and apply it, even if the client that sent it
// gave up long ago. Keel therefore makes every load-shedding decision before
// a request is proposed, using only signals the leader already has:
//
//   - K1 (priority): peer messages are processed before client requests, so
//     a backlog of client work cannot delay heartbeats and acknowledgements
//     long enough to trigger check-quorum step-downs or elections.
//   - K2 (deadline): a request whose client-supplied time budget has run out
//     by the time it is dequeued is dropped without a reply.
//   - K3 (coalesce): a retry of a command that is already in the log, or
//     already executed, is attached to the existing entry or answered from
//     the session table instead of being appended again.
//   - K4 (admission): a request is rejected with a retry hint if it waited in
//     the queue longer than a target, or if too many proposals are in flight.
//     The in-flight limit adapts to commit latency (AIMD) and restarts small
//     after every election.
//   - K5 (pushback): clients honor the retry hint. The hint grows while most
//     requests are being rejected, so that under sustained overload a client
//     makes a few spaced attempts instead of many cheap-but-not-free ones.
//     Honoring the hint is up to the client library.
//
// None of these mechanisms change what is committed or in which order, so
// they cannot affect safety. They only decide which requests are proposed.
//
// The controller is deterministic: time is passed in by the caller and the
// jitter source is seeded.
package keel

import (
	"math/rand/v2"
	"time"
)

// Config selects mechanisms and their parameters. The zero Config disables
// everything, which is the baseline.
type Config struct {
	Priority  bool // K1
	Deadline  bool // K2
	Coalesce  bool // K3
	Admission bool // K4

	// QueueTarget is the longest a request may wait in the leader's queue
	// before it is rejected instead of proposed (K4).
	QueueTarget time.Duration
	// LatencyTarget is the commit latency the in-flight limit steers towards
	// (K4).
	LatencyTarget time.Duration
	// InitialLimit is the in-flight limit right after a node becomes leader.
	InitialLimit int
	// MinLimit and MaxLimit bound the in-flight limit.
	MinLimit int
	MaxLimit int
	// AdjustInterval is how often the in-flight limit is revised.
	AdjustInterval time.Duration
	// RetryAfter is the base retry hint returned with a rejection. The hint
	// is doubled after every AdjustInterval in which rejections outnumbered
	// admissions, up to MaxRetryAfter, and halved after every interval in
	// which they were rare. The hint sent is jittered uniformly in
	// [hint, 2*hint).
	RetryAfter    time.Duration
	MaxRetryAfter time.Duration
}

// Baseline returns a configuration with every mechanism disabled.
func Baseline() Config { return Config{} }

// Full returns a configuration with every mechanism enabled and parameters
// suited to a LAN deployment with millisecond-scale commit latency.
func Full() Config {
	return Config{
		Priority:       true,
		Deadline:       true,
		Coalesce:       true,
		Admission:      true,
		QueueTarget:    20 * time.Millisecond,
		LatencyTarget:  20 * time.Millisecond,
		InitialLimit:   64,
		MinLimit:       16,
		MaxLimit:       4096,
		AdjustInterval: 50 * time.Millisecond,
		RetryAfter:     50 * time.Millisecond,
		MaxRetryAfter:  time.Second,
	}
}

// Name returns a short label for the enabled mechanisms, for example "K1+K2"
// or "baseline".
func (c Config) Name() string {
	s := ""
	add := func(on bool, k string) {
		if !on {
			return
		}
		if s != "" {
			s += "+"
		}
		s += k
	}
	add(c.Priority, "K1")
	add(c.Deadline, "K2")
	add(c.Coalesce, "K3")
	add(c.Admission, "K4")
	if s == "" {
		return "baseline"
	}
	if s == "K1+K2+K3+K4" {
		return "keel"
	}
	return s
}

// Decision is the outcome of an admission check.
type Decision uint8

const (
	// Accept: propose the request.
	Accept Decision = iota
	// Reject: refuse with a retry hint.
	Reject
)

// Controller makes admission decisions for one leader.
type Controller struct {
	cfg Config
	rng *rand.Rand

	limit    float64
	inflight int

	windowStart time.Duration
	latencySum  time.Duration
	samples     int
	// limited records whether the limit was reached during the current
	// window; the limit only grows if it was actually binding.
	limited bool

	// hint is the current base retry hint; admitted and rejected count
	// decisions in the current window.
	hint     time.Duration
	admitted int
	rejected int
}

// New returns a controller. seed fixes the retry-hint jitter.
func New(cfg Config, seed uint64) *Controller {
	c := &Controller{cfg: cfg, rng: rand.New(rand.NewPCG(seed, 0x6b65656c))}
	c.limit = float64(cfg.InitialLimit)
	c.hint = cfg.RetryAfter
	return c
}

// Config returns the controller's configuration.
func (c *Controller) Config() Config { return c.cfg }

// Limit returns the current in-flight limit (zero when admission control is
// off).
func (c *Controller) Limit() int {
	if !c.cfg.Admission {
		return 0
	}
	return int(c.limit)
}

// Inflight returns the number of proposals awaiting commit.
func (c *Controller) Inflight() int { return c.inflight }

// Expired reports whether a request that arrived at arrival with the given
// budget (zero for unlimited) has outlived its client at now and should be
// dropped (K2).
func (c *Controller) Expired(now, arrival, budget time.Duration) bool {
	return c.cfg.Deadline && budget > 0 && now >= arrival+budget
}

// Admit decides whether a request dequeued at now may be proposed (K4). An
// admitted write occupies an in-flight slot until Committed or Abandoned is
// called for it. write is false for reads, which use no slot.
func (c *Controller) Admit(now, arrival time.Duration, write bool) (Decision, time.Duration) {
	if c.cfg.Admission {
		if now-arrival > c.cfg.QueueTarget {
			return c.reject()
		}
		if write && c.inflight >= int(c.limit) {
			c.limited = true
			return c.reject()
		}
		c.admitted++
	}
	if write {
		c.inflight++
	}
	return Accept, 0
}

func (c *Controller) reject() (Decision, time.Duration) {
	c.rejected++
	if c.hint <= 0 {
		return Reject, 0
	}
	return Reject, c.hint + time.Duration(c.rng.Int64N(int64(c.hint)))
}

// RetryHint returns the current base retry hint.
func (c *Controller) RetryHint() time.Duration { return c.hint }

// Committed records that a proposal made at proposedAt was applied at now.
func (c *Controller) Committed(now, proposedAt time.Duration) {
	if c.inflight > 0 {
		c.inflight--
	}
	c.latencySum += now - proposedAt
	c.samples++
}

// Abandoned records that n in-flight proposals will never be reported,
// because leadership was lost.
func (c *Controller) Abandoned(n int) { c.inflight = max(0, c.inflight-n) }

// BecameLeader restarts the in-flight limit at its initial value. A new
// leader inherits a backlog of retries from the failover; letting them in
// gradually keeps the first heartbeats of its term on time.
func (c *Controller) BecameLeader(now time.Duration) {
	c.limit = float64(c.cfg.InitialLimit)
	c.inflight = 0
	c.resetWindow(now)
}

func (c *Controller) resetWindow(now time.Duration) {
	c.windowStart = now
	c.latencySum = 0
	c.samples = 0
	c.limited = false
	c.admitted = 0
	c.rejected = 0
}

// Tick revises the in-flight limit and the retry hint once per
// AdjustInterval. The limit decreases multiplicatively when mean commit
// latency exceeds the target and increases additively-plus-proportionally
// when it does not and the limit was binding.
func (c *Controller) Tick(now time.Duration) {
	if !c.cfg.Admission || now-c.windowStart < c.cfg.AdjustInterval {
		return
	}
	switch {
	case c.rejected > c.admitted:
		c.hint = min(2*c.hint, max(c.cfg.MaxRetryAfter, c.cfg.RetryAfter))
	case 8*c.rejected < c.admitted+8:
		c.hint = max(c.hint/2, c.cfg.RetryAfter)
	}
	if c.samples > 0 {
		mean := c.latencySum / time.Duration(c.samples)
		switch {
		case mean > c.cfg.LatencyTarget:
			c.limit *= 0.75
		case c.limited:
			c.limit += 1 + c.limit*0.1
		}
		c.limit = min(max(c.limit, float64(c.cfg.MinLimit)), float64(c.cfg.MaxLimit))
	}
	c.resetWindow(now)
}
