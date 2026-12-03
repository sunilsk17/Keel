package keel

import (
	"testing"
	"time"
)

const ms = time.Millisecond

func TestBaselineAdmitsEverything(t *testing.T) {
	c := New(Baseline(), 1)
	if c.Expired(time.Hour, 0, ms) {
		t.Fatal("baseline drops expired requests")
	}
	for range 10000 {
		if d, _ := c.Admit(time.Hour, 0, true); d != Accept {
			t.Fatal("baseline rejected a request")
		}
	}
	if c.Limit() != 0 {
		t.Fatal("baseline reports a limit")
	}
}

func TestExpired(t *testing.T) {
	c := New(Config{Deadline: true}, 1)
	if c.Expired(10*ms, 0, 0) {
		t.Fatal("request without budget expired")
	}
	if c.Expired(9*ms, 0, 10*ms) || !c.Expired(10*ms, 0, 10*ms) {
		t.Fatal("deadline boundary wrong")
	}
}

func TestQueueDelayRejection(t *testing.T) {
	c := New(Full(), 1)
	if d, _ := c.Admit(100*ms, 90*ms, false); d != Accept {
		t.Fatal("fresh request rejected")
	}
	d, hint := c.Admit(100*ms, 50*ms, false)
	if d != Reject {
		t.Fatal("request that queued 50ms admitted with a 20ms target")
	}
	cfg := Full()
	if hint < cfg.RetryAfter || hint >= 2*cfg.RetryAfter {
		t.Fatalf("retry hint %v outside [%v, %v)", hint, cfg.RetryAfter, 2*cfg.RetryAfter)
	}
}

func TestInflightLimitAndAIMD(t *testing.T) {
	cfg := Full()
	cfg.InitialLimit, cfg.MinLimit = 10, 4
	c := New(cfg, 1)
	c.BecameLeader(0)
	for range 10 {
		if d, _ := c.Admit(0, 0, true); d != Accept {
			t.Fatal("rejected below the limit")
		}
	}
	if d, _ := c.Admit(0, 0, true); d != Reject {
		t.Fatal("admitted above the limit")
	}
	// Fast commits while the limit was binding: the limit grows.
	for range 10 {
		c.Committed(ms, 0)
	}
	c.Tick(cfg.AdjustInterval)
	if c.Limit() <= 10 {
		t.Fatalf("limit %d did not grow", c.Limit())
	}
	// Slow commits: the limit shrinks, but not below MinLimit.
	now := cfg.AdjustInterval
	for range 20 {
		c.Admit(now, now, true)
		c.Committed(now+time.Second, now)
		now += cfg.AdjustInterval
		c.Tick(now)
	}
	if c.Limit() != cfg.MinLimit {
		t.Fatalf("limit %d, want floor %d", c.Limit(), cfg.MinLimit)
	}
	// A new term restarts from the initial limit.
	c.BecameLeader(now)
	if c.Limit() != cfg.InitialLimit || c.Inflight() != 0 {
		t.Fatalf("after election: limit=%d inflight=%d", c.Limit(), c.Inflight())
	}
}

func TestRetryHintAdapts(t *testing.T) {
	cfg := Full()
	c := New(cfg, 1)
	c.BecameLeader(0)
	now := time.Duration(0)
	// Every request has queued too long: the hint doubles each interval up
	// to the cap.
	for range 10 {
		for range 20 {
			c.Admit(now, now-time.Second, false)
		}
		now += cfg.AdjustInterval
		c.Tick(now)
	}
	if c.RetryHint() != cfg.MaxRetryAfter {
		t.Fatalf("hint %v, want cap %v", c.RetryHint(), cfg.MaxRetryAfter)
	}
	_, hint := c.Admit(now, now-time.Second, false)
	if hint < cfg.MaxRetryAfter || hint >= 2*cfg.MaxRetryAfter {
		t.Fatalf("jittered hint %v outside [%v, %v)", hint, cfg.MaxRetryAfter, 2*cfg.MaxRetryAfter)
	}
	// Load subsides: the hint decays back to the base.
	for range 10 {
		for range 20 {
			c.Admit(now, now, false)
		}
		now += cfg.AdjustInterval
		c.Tick(now)
	}
	if c.RetryHint() != cfg.RetryAfter {
		t.Fatalf("hint %v, want base %v", c.RetryHint(), cfg.RetryAfter)
	}
}

func TestAbandonedReleasesSlots(t *testing.T) {
	c := New(Full(), 1)
	c.BecameLeader(0)
	c.Admit(0, 0, true)
	c.Admit(0, 0, true)
	c.Abandoned(5)
	if c.Inflight() != 0 {
		t.Fatalf("inflight=%d", c.Inflight())
	}
}

func TestDeterministicJitter(t *testing.T) {
	a, b := New(Full(), 42), New(Full(), 42)
	for range 100 {
		_, ha := a.Admit(time.Second, 0, false)
		_, hb := b.Admit(time.Second, 0, false)
		if ha != hb {
			t.Fatal("same seed produced different retry hints")
		}
	}
}

func TestName(t *testing.T) {
	for cfg, want := range map[Config]string{
		Baseline():                         "baseline",
		Full():                             "keel",
		{Priority: true, Coalesce: true}:   "K1+K3",
		{Deadline: true}:                   "K2",
		{Admission: true, Deadline: false}: "K4",
	} {
		if got := cfg.Name(); got != want {
			t.Errorf("Name()=%q want %q", got, want)
		}
	}
}
