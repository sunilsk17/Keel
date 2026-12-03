package client

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/sunilsk17/Keel/api"
)

const ms = time.Millisecond

func TestAggressiveRetriesImmediately(t *testing.T) {
	p := Aggressive()
	rng := rand.New(rand.NewPCG(1, 1))
	n := p.After(1, 100*ms, nil, rng)
	if n.GiveUp || n.Delay != 0 || !n.SwitchTarget {
		t.Fatalf("after timeout: %+v", n)
	}
	over := &api.Response{Code: api.CodeOverloaded, RetryAfter: 80 * ms}
	if n := p.After(1, 100*ms, over, rng); n.Delay != 0 {
		t.Fatalf("aggressive client honored retry-after: %+v", n)
	}
}

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	p := Backoff()
	p.Deadline = time.Hour
	rng := rand.New(rand.NewPCG(1, 1))
	prevMax := time.Duration(0)
	for attempt := 1; attempt <= 10; attempt++ {
		hi := time.Duration(0)
		for range 200 {
			d := p.After(attempt, 0, nil, rng).Delay
			if d > p.BackoffMax {
				t.Fatalf("attempt %d: delay %v above cap", attempt, d)
			}
			hi = max(hi, d)
		}
		if hi < prevMax/2 {
			t.Fatalf("attempt %d: delays shrank (%v after %v)", attempt, hi, prevMax)
		}
		prevMax = hi
	}
	if prevMax < p.BackoffMax/2 {
		t.Fatalf("delays never approached the cap: %v", prevMax)
	}
}

func TestPushbackHonorsRetryAfter(t *testing.T) {
	p := Pushback()
	rng := rand.New(rand.NewPCG(1, 1))
	resp := &api.Response{Code: api.CodeOverloaded, RetryAfter: 150 * ms}
	n := p.After(1, 0, resp, rng)
	if n.Delay != 150*ms || n.SwitchTarget {
		t.Fatalf("got %+v", n)
	}
}

func TestRedirectAndDeadline(t *testing.T) {
	p := Backoff()
	rng := rand.New(rand.NewPCG(1, 1))
	redirect := &api.Response{Code: api.CodeNotLeader, Leader: 2}
	if n := p.After(3, 0, redirect, rng); n.Delay != 0 || !n.SwitchTarget {
		t.Fatalf("redirect to a known leader should be immediate: %+v", n)
	}
	if n := p.After(1, p.Deadline, nil, rng); !n.GiveUp {
		t.Fatalf("no give-up at the deadline: %+v", n)
	}
	p.MaxAttempts = 2
	if n := p.After(2, 0, nil, rng); !n.GiveUp {
		t.Fatalf("no give-up after MaxAttempts: %+v", n)
	}
}

func TestBudget(t *testing.T) {
	p := Aggressive()
	if b := p.Budget(0); b != p.AttemptTimeout {
		t.Fatalf("budget %v", b)
	}
	if b := p.Budget(p.Deadline - 30*ms); b != 30*ms {
		t.Fatalf("budget near deadline %v", b)
	}
	if b := p.Budget(2 * p.Deadline); b != 0 {
		t.Fatalf("budget past deadline %v", b)
	}
}

func TestPolicyByName(t *testing.T) {
	for _, name := range []string{"aggressive", "backoff", "pushback"} {
		if p, err := PolicyByName(name); err != nil || p.Name != name {
			t.Fatalf("%s: %v %v", name, p, err)
		}
	}
	if _, err := PolicyByName("nope"); err == nil {
		t.Fatal("unknown name accepted")
	}
}
