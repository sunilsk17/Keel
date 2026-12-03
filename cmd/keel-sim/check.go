package main

import (
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/sunilsk17/Keel/lincheck"
	"github.com/sunilsk17/Keel/sim"
	"github.com/sunilsk17/Keel/system"
)

func checkCmd(args []string) error {
	fs := newFlags("check")
	systems := fs.String("systems", "baseline,keel", "comma-separated system specifications")
	seeds := fs.Int("seeds", 100, "seeds per system")
	first := fs.Uint64("first", 1, "first seed")
	workers := fs.Int("workers", runtime.NumCPU(), "parallel simulations")
	faults := fs.Duration("faults", 6*time.Second, "length of the fault phase")
	membership := fs.Bool("membership", true, "inject membership changes")
	verbose := fs.Bool("v", false, "print every run")
	fs.Parse(args)

	type job struct {
		sys  system.System
		seed uint64
	}
	var jobs []job
	for _, spec := range csvList(*systems) {
		sys, err := system.Parse(spec)
		if err != nil {
			return err
		}
		for s := range *seeds {
			jobs = append(jobs, job{sys, *first + uint64(s)})
		}
	}
	results := make([]*sim.CheckResult, len(jobs))
	next := make(chan int)
	var wg sync.WaitGroup
	start := time.Now()
	for range max(*workers, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				cfg := sim.DefaultCheckConfig(jobs[i].seed, jobs[i].sys)
				cfg.Faults = *faults
				cfg.Membership = *membership
				results[i] = sim.Check(cfg)
			}
		}()
	}
	for i := range jobs {
		next <- i
	}
	close(next)
	wg.Wait()

	var failed, inconclusive, ops, pending, faultsTotal, elections int
	for i, r := range results {
		ops += r.Ops
		pending += r.Pending
		faultsTotal += r.Faults
		elections += r.Elections
		if r.Linearizability == lincheck.Inconclusive {
			inconclusive++
		}
		if r.Failed() {
			failed++
			fmt.Printf("FAIL %s %v\n", jobs[i].sys.Name, r)
			for _, line := range r.Trace {
				fmt.Println("     ", line)
			}
		} else if *verbose {
			fmt.Printf("ok   %s %v\n", jobs[i].sys.Name, r)
		}
	}
	fmt.Printf("%d runs, %d failed, %d inconclusive; %d operations (%d pending), %d faults, %d elections; %v\n",
		len(results), failed, inconclusive, ops, pending, faultsTotal, elections, time.Since(start).Round(time.Second))
	if failed > 0 {
		return fmt.Errorf("%d runs failed", failed)
	}
	return nil
}
