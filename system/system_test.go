package system

import (
	"testing"
	"time"

	"github.com/sunilsk17/Keel/replica"
)

func TestParse(t *testing.T) {
	keelSys := Keel()
	if !keelSys.Keel.Priority || !keelSys.Keel.Admission || !keelSys.Policy.HonorRetryAfter || keelSys.Discipline != replica.Priority {
		t.Fatalf("keel: %+v", keelSys)
	}
	base := Baseline()
	if base.Keel.Name() != "baseline" || base.Discipline != replica.FIFO || base.Policy.HonorRetryAfter {
		t.Fatalf("baseline: %+v", base)
	}
	s, err := Parse("keel-K3")
	if err != nil || s.Keel.Coalesce || !s.Keel.Deadline || !s.Policy.HonorRetryAfter {
		t.Fatalf("keel-K3: %+v %v", s, err)
	}
	s, err = Parse("K2+K4/rr/aggressive")
	if err != nil || !s.Keel.Deadline || !s.Keel.Admission || s.Keel.Priority || s.Discipline != replica.RoundRobin || s.Policy.Name != "aggressive" {
		t.Fatalf("K2+K4/rr/aggressive: %+v %v", s, err)
	}
	s, err = Parse("K5")
	if err != nil || s.Keel.Admission || s.Keel.RetryAfter == 0 || !s.Policy.HonorRetryAfter {
		t.Fatalf("K5: %+v %v", s, err)
	}
	s, err = Parse("keel/target=40ms")
	if err != nil || s.Keel.QueueTarget != 40*time.Millisecond || s.Keel.LatencyTarget != 40*time.Millisecond || !s.Keel.Admission {
		t.Fatalf("keel/target=40ms: %+v %v", s, err)
	}
	for _, bad := range []string{"K9", "keel-K7", "K1/rr", "baseline/slow", "baseline/target=40ms", "keel/target=x", "keel/target=-1s"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
