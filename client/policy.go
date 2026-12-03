// Package client implements the client side of the protocol in package api:
// retry policies shared with the simulator, and a TCP client library.
package client

import (
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/sunilsk17/Keel/api"
)

// RetryPolicy describes how a client reacts to timeouts and errors. It is a
// pure value so that the simulator's client models and the real client make
// identical decisions.
type RetryPolicy struct {
	Name string
	// AttemptTimeout bounds how long one attempt waits for a response.
	AttemptTimeout time.Duration
	// Deadline bounds the whole operation across retries. Zero means retry
	// until MaxAttempts is reached.
	Deadline time.Duration
	// MaxAttempts bounds the number of attempts. Zero means unlimited.
	MaxAttempts int
	// BackoffBase is the delay before the first retry; each later retry
	// doubles it up to BackoffMax. Zero means retry immediately.
	BackoffBase time.Duration
	BackoffMax  time.Duration
	// Jitter randomizes each delay uniformly in [d/2, d).
	Jitter bool
	// HonorRetryAfter makes the client wait at least the server's retry hint
	// after an overload rejection (Keel K5).
	HonorRetryAfter bool
}

// Predefined policies used in the experiments. All share the same
// timeouts and differ only in how they space retries.
func Aggressive() RetryPolicy {
	return RetryPolicy{Name: "aggressive", AttemptTimeout: 100 * time.Millisecond, Deadline: time.Second}
}

// Backoff retries with capped exponential backoff and jitter, the usual
// recommendation for well-behaved clients.
func Backoff() RetryPolicy {
	p := Aggressive()
	p.Name = "backoff"
	p.BackoffBase, p.BackoffMax, p.Jitter = 10*time.Millisecond, 200*time.Millisecond, true
	return p
}

// Pushback is Backoff that also honors server retry hints.
func Pushback() RetryPolicy {
	p := Backoff()
	p.Name = "pushback"
	p.HonorRetryAfter = true
	return p
}

// PolicyByName returns one of the predefined policies.
func PolicyByName(name string) (RetryPolicy, error) {
	for _, p := range []RetryPolicy{Aggressive(), Backoff(), Pushback()} {
		if p.Name == name {
			return p, nil
		}
	}
	return RetryPolicy{}, fmt.Errorf("unknown retry policy %q", name)
}

// Next describes what the client should do after an attempt failed.
type Next struct {
	// GiveUp is set when the operation should be abandoned.
	GiveUp bool
	// Delay is how long to wait before the next attempt.
	Delay time.Duration
	// SwitchTarget is set when the next attempt should go to a different
	// replica: the leader named in the response if there is one, otherwise
	// a randomly chosen one (see Targets).
	SwitchTarget bool
}

// After decides what to do after the attempt-th attempt (counting from 1)
// failed. elapsed is the time since the operation started. resp is nil for a
// timeout.
func (p RetryPolicy) After(attempt int, elapsed time.Duration, resp *api.Response, rng *rand.Rand) Next {
	if p.MaxAttempts > 0 && attempt >= p.MaxAttempts {
		return Next{GiveUp: true}
	}
	n := Next{}
	switch {
	case resp == nil:
		// The replica may be down or partitioned: try another one.
		n.SwitchTarget = true
		n.Delay = p.backoff(attempt, rng)
	case resp.Code == api.CodeNotLeader && resp.Leader != 0:
		// A redirect to a known leader is followed at once.
		n.SwitchTarget = true
	case resp.Code == api.CodeNotLeader, resp.Code == api.CodeUnavailable:
		n.SwitchTarget = resp.Code == api.CodeNotLeader
		n.Delay = p.backoff(attempt, rng)
	case resp.Code == api.CodeOverloaded:
		n.Delay = p.backoff(attempt, rng)
		if p.HonorRetryAfter && resp.RetryAfter > n.Delay {
			n.Delay = resp.RetryAfter
		}
	}
	if p.Deadline > 0 && elapsed+n.Delay >= p.Deadline {
		return Next{GiveUp: true}
	}
	return n
}

func (p RetryPolicy) backoff(attempt int, rng *rand.Rand) time.Duration {
	if p.BackoffBase <= 0 {
		return 0
	}
	d := p.BackoffBase
	for i := 1; i < attempt && d < p.BackoffMax; i++ {
		d *= 2
	}
	if p.BackoffMax > 0 {
		d = min(d, p.BackoffMax)
	}
	if p.Jitter && d > 1 {
		d = d/2 + time.Duration(rng.Int64N(int64(d/2)))
	}
	return d
}

// Budget returns the time budget to advertise on an attempt sent at elapsed
// into the operation: the attempt timeout, shortened if the overall deadline
// is closer.
func (p RetryPolicy) Budget(elapsed time.Duration) time.Duration {
	b := p.AttemptTimeout
	if p.Deadline > 0 {
		if rem := p.Deadline - elapsed; rem < b {
			b = rem
		}
	}
	return max(b, 0)
}
