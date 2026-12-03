// Package system names the configurations the experiments compare: which
// Keel mechanisms a replica runs, how its inbox is scheduled, and how its
// clients retry. The simulator and the real server parse the same
// specifications, so an experiment means the same thing in both.
package system

import (
	"fmt"
	"strings"
	"time"

	"github.com/sunilsk17/Keel/client"
	"github.com/sunilsk17/Keel/keel"
	"github.com/sunilsk17/Keel/replica"
)

// System is a named server and client configuration.
type System struct {
	Name       string
	Keel       keel.Config
	Discipline replica.Discipline
	Policy     client.RetryPolicy
}

// Baseline is Raft without overload control: a single FIFO event loop and
// clients that back off exponentially.
func Baseline() System { return mustParse("baseline") }

// Keel is Raft with every Keel mechanism, including clients that honor
// retry hints.
func Keel() System { return mustParse("keel") }

func mustParse(spec string) System {
	s, err := Parse(spec)
	if err != nil {
		panic(err)
	}
	return s
}

// Parse builds a system from a specification:
//
//	baseline        no mechanism; FIFO inbox; backoff clients
//	keel            every mechanism, K1 through K5
//	K2+K4           the baseline plus the listed mechanisms
//	keel-K3         every mechanism except the listed ones
//
// K1 is the priority inbox, K2 deadline dropping, K3 retry coalescing, K4
// admission control and K5 clients that honor retry hints. Suffixes modify
// the system:
//
//	/rr                 round-robin inbox instead of FIFO (K1 off only)
//	/aggressive         client policy override; also /backoff, /pushback
//	/target=40ms        admission control's queueing-delay and commit-latency
//	                    targets (K4 only; the default is 20ms)
//
// for example "baseline/rr/aggressive" or "keel/target=40ms".
func Parse(spec string) (System, error) {
	parts := strings.Split(spec, "/")
	on := map[string]bool{}
	all := []string{"K1", "K2", "K3", "K4", "K5"}
	head := parts[0]
	switch {
	case head == "baseline":
	case head == "keel":
		for _, k := range all {
			on[k] = true
		}
	case strings.HasPrefix(head, "keel-"):
		for _, k := range all {
			on[k] = true
		}
		for _, k := range strings.Split(strings.TrimPrefix(head, "keel-"), "+") {
			if !on[k] {
				return System{}, fmt.Errorf("system %q: unknown mechanism %q", spec, k)
			}
			delete(on, k)
		}
	default:
		for _, k := range strings.Split(head, "+") {
			if !contains(all, k) {
				return System{}, fmt.Errorf("system %q: unknown mechanism %q", spec, k)
			}
			on[k] = true
		}
	}
	full := keel.Full()
	cfg := keel.Baseline()
	if on["K4"] || on["K5"] {
		// The admission parameters also define the retry hint.
		cfg = full
		cfg.Priority, cfg.Deadline, cfg.Coalesce, cfg.Admission = false, false, false, false
	}
	cfg.Priority, cfg.Deadline, cfg.Coalesce, cfg.Admission = on["K1"], on["K2"], on["K3"], on["K4"]
	sys := System{Name: spec, Keel: cfg, Discipline: replica.FIFO, Policy: client.Backoff()}
	if on["K1"] {
		sys.Discipline = replica.Priority
	}
	if on["K5"] {
		sys.Policy = client.Pushback()
	}
	for _, mod := range parts[1:] {
		if v, ok := strings.CutPrefix(mod, "target="); ok {
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				return System{}, fmt.Errorf("system %q: bad target %q", spec, v)
			}
			if !on["K4"] {
				return System{}, fmt.Errorf("system %q: target= needs K4", spec)
			}
			sys.Keel.QueueTarget, sys.Keel.LatencyTarget = d, d
			continue
		}
		if mod == "rr" {
			if on["K1"] {
				return System{}, fmt.Errorf("system %q: /rr conflicts with K1", spec)
			}
			sys.Discipline = replica.RoundRobin
			continue
		}
		p, err := client.PolicyByName(mod)
		if err != nil {
			return System{}, fmt.Errorf("system %q: %w", spec, err)
		}
		sys.Policy = p
	}
	return sys, nil
}

func contains(xs []string, x string) bool {
	for _, y := range xs {
		if x == y {
			return true
		}
	}
	return false
}
