package main

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/sunilsk17/Keel/sim"
	"github.com/sunilsk17/Keel/system"
)

// triggerFlag collects -trigger kind:at:for[:factor] values.
type triggerFlag []sim.Trigger

func (t *triggerFlag) String() string { return fmt.Sprint(*t) }

func (t *triggerFlag) Set(v string) error {
	parts := strings.Split(v, ":")
	if len(parts) < 3 || len(parts) > 4 {
		return fmt.Errorf("trigger %q: want kind:at:for[:factor]", v)
	}
	kind, err := sim.ParseTrigger(parts[0])
	if err != nil {
		return err
	}
	at, err1 := time.ParseDuration(parts[1])
	dur, err2 := time.ParseDuration(parts[2])
	if err1 != nil || err2 != nil {
		return fmt.Errorf("trigger %q: bad duration", v)
	}
	tr := sim.Trigger{Kind: kind, At: at, For: dur, Factor: defaultFactor(kind)}
	if len(parts) == 4 {
		if tr.Factor, err = strconv.ParseFloat(parts[3], 64); err != nil {
			return fmt.Errorf("trigger %q: bad factor", v)
		}
	}
	*t = append(*t, tr)
	return nil
}

// defaultFactor is the severity used when a trigger gives none.
func defaultFactor(k sim.TriggerKind) float64 {
	switch k {
	case sim.Spike:
		return 2
	case sim.SlowDisk:
		return 20
	case sim.SlowCPU:
		return 3
	}
	return 1
}

func runCmd(args []string) error {
	fs := newFlags("run")
	spec := fs.String("system", "baseline", "system specification (see sim.ParseSystem)")
	rate := fs.Float64("rate", 3000, "offered load, operations per second")
	duration := fs.Duration("duration", 30*time.Second, "length of the run after the first election")
	seed := fs.Uint64("seed", 1, "random seed")
	bucket := fs.Duration("bucket", 100*time.Millisecond, "timeline resolution")
	writes := fs.Float64("writes", 1, "fraction of operations that are writes")
	out := fs.String("out", "-", "timeline CSV file, or - for standard output")
	var triggers triggerFlag
	fs.Var(&triggers, "trigger", "transient trigger kind:at:for[:factor], repeatable; kinds: spike, pause, crash, slowdisk, slowcpu, isolate")
	fs.Parse(args)

	sys, err := system.Parse(*spec)
	if err != nil {
		return err
	}
	sc := sim.Scenario{
		Options:  sim.DefaultOptions(),
		Workload: sim.DefaultWorkload(*rate),
		Duration: *duration,
		Triggers: triggers,
		Bucket:   *bucket,
	}
	sc.Options.Seed = *seed
	sc.Workload.WriteFraction = *writes
	sc.Use(sys)
	start := time.Now()
	res, err := sim.Run(sc)
	if err != nil {
		return err
	}
	var w io.Writer = os.Stdout
	if *out != "-" {
		f, err := os.Create(*out)
		if err != nil {
			return err
		}
		defer f.Close()
		w = f
	}
	if err := res.WriteCSV(w); err != nil {
		return err
	}
	s := res.Window(0, *duration)
	fmt.Fprintf(os.Stderr, "%s rate=%.0f: goodput %.0f/s (%.1f%% of offered), %.2f attempts per op, p99 %v, %d elections, %d events in %v\n",
		sys.Name, *rate, s.Goodput, 100*s.GoodputRatio, s.Amplification, s.P99.Round(time.Microsecond), s.Elections,
		res.Events, time.Since(start).Round(time.Millisecond))
	return nil
}
