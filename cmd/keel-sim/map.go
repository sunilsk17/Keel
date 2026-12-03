package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/sunilsk17/Keel/sim"
	"github.com/sunilsk17/Keel/system"
)

type mapJob struct {
	system   system.System
	rate     float64
	duration time.Duration
	seed     uint64
}

func mapCmd(args []string) error {
	fs := newFlags("map")
	systems := fs.String("systems", "baseline,keel", "comma-separated system specifications")
	trigger := fs.String("trigger", "pause", "trigger kind, or none for steady state")
	factor := fs.Float64("factor", 0, "trigger severity (default depends on the kind)")
	rates := fs.String("rates", "1000,1500,2000,2500,3000,3500,4000,4500", "offered loads, operations per second")
	durations := fs.String("durations", "0.25s,0.5s,1s,2s,4s,8s", "trigger durations")
	seeds := fs.Int("seeds", 3, "seeds per cell")
	warmup := fs.Duration("warmup", 5*time.Second, "time before the trigger")
	observe := fs.Duration("observe", 20*time.Second, "time observed after the trigger ends")
	workers := fs.Int("workers", runtime.NumCPU(), "parallel simulations")
	out := fs.String("out", "-", "CSV file, or - for standard output")
	fs.Parse(args)

	// "none" measures steady state: no trigger, one row per rate and seed.
	none := *trigger == "none"
	var kind sim.TriggerKind
	var err error
	if !none {
		if kind, err = sim.ParseTrigger(*trigger); err != nil {
			return err
		}
	}
	f := *factor
	if f == 0 {
		f = defaultFactor(kind)
	}
	rs, err := parseFloats(*rates)
	if err != nil {
		return err
	}
	ds, err := parseDurations(*durations)
	if err != nil {
		return err
	}
	if none {
		ds, f = []time.Duration{0}, 0
	}
	var jobs []mapJob
	for _, spec := range csvList(*systems) {
		sys, err := system.Parse(spec)
		if err != nil {
			return err
		}
		for _, r := range rs {
			for _, d := range ds {
				for s := 1; s <= *seeds; s++ {
					jobs = append(jobs, mapJob{system: sys, rate: r, duration: d, seed: uint64(s)})
				}
			}
		}
	}

	var w io.Writer = os.Stdout
	if *out != "-" {
		file, err := os.Create(*out)
		if err != nil {
			return err
		}
		defer file.Close()
		w = file
	}
	bw := bufio.NewWriter(w)
	defer bw.Flush()
	fmt.Fprintln(bw, "system,trigger,factor,rate,duration_s,seed,goodput_before,goodput_after,ratio_after,"+
		"amplification_after,p50_after_ms,p99_after_ms,gaveup_after,leader_util_after,"+
		"recovered,recovery_s,elections,duplicates_after,late_after")

	rows := make([]string, len(jobs))
	errs := make([]error, len(jobs))
	next := make(chan int)
	var wg sync.WaitGroup
	start := time.Now()
	var mu sync.Mutex
	done := 0
	for range max(*workers, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				rows[i], errs[i] = runMapJob(jobs[i], none, kind, f, *warmup, *observe)
				mu.Lock()
				done++
				if done%20 == 0 || done == len(jobs) {
					fmt.Fprintf(os.Stderr, "\r%d/%d runs, %v", done, len(jobs), time.Since(start).Round(time.Second))
				}
				mu.Unlock()
			}
		}()
	}
	for i := range jobs {
		next <- i
	}
	close(next)
	wg.Wait()
	fmt.Fprintln(os.Stderr)
	for i, row := range rows {
		if errs[i] != nil {
			return errs[i]
		}
		fmt.Fprintln(bw, row)
	}
	return nil
}

func runMapJob(j mapJob, none bool, kind sim.TriggerKind, factor float64, warmup, observe time.Duration) (string, error) {
	sc := sim.Scenario{
		Options:  sim.DefaultOptions(),
		Workload: sim.DefaultWorkload(j.rate),
		Duration: warmup + j.duration + observe,
		Bucket:   100 * time.Millisecond,
	}
	name := "none"
	if !none {
		sc.Triggers = []sim.Trigger{{Kind: kind, At: warmup, For: j.duration, Factor: factor}}
		name = kind.String()
	}
	sc.Options.Seed = j.seed
	sc.Use(j.system)
	res, err := sim.Run(sc)
	if err != nil {
		return "", fmt.Errorf("%s rate=%v dur=%v seed=%d: %w", j.system.Name, j.rate, j.duration, j.seed, err)
	}
	end := warmup + j.duration
	before := res.Window(warmup-3*time.Second, warmup)
	after := res.Window(sc.Duration-5*time.Second, sc.Duration)
	all := res.Window(0, sc.Duration)
	rec, ok := res.Recovery(end, 3*time.Second)
	recS := rec.Seconds()
	if !ok {
		recS = -1
	}
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	return fmt.Sprintf("%s,%s,%g,%g,%g,%d,%.1f,%.1f,%.4f,%.3f,%.2f,%.2f,%.1f,%.3f,%t,%.2f,%d,%.1f,%.1f",
		j.system.Name, name, factor, j.rate, j.duration.Seconds(), j.seed,
		before.Goodput, after.Goodput, after.GoodputRatio, after.Amplification,
		ms(after.P50), ms(after.P99), after.GaveUp, after.LeaderUtil,
		ok && after.GoodputRatio >= sim.RecoveryThreshold,
		recS, all.Elections, after.Duplicates, after.Late), nil
}
