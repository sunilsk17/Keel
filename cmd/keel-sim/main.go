// Command keel-sim runs the deterministic simulator.
//
//	keel-sim run   -system keel -rate 3000 -trigger pause:5s:2s -out timeline.csv
//	keel-sim map   -systems baseline,keel -trigger pause -rates 1000,2000 -durations 0.5s,1s -out map.csv
//	keel-sim check -systems baseline,keel -seeds 500
//
// Every run is reproducible from its seed.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "run":
		err = runCmd(os.Args[2:])
	case "map":
		err = mapCmd(os.Args[2:])
	case "check":
		err = checkCmd(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "keel-sim:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: keel-sim <command> [flags]

commands:
  run    simulate one scenario and write its timeline as CSV
  map    sweep load and trigger duration, one row per run
  check  run randomized correctness campaigns

Run "keel-sim <command> -h" for the flags of a command.`)
	os.Exit(2)
}

// csvList parses a comma-separated flag value.
func csvList(s string) []string {
	var out []string
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

func parseDurations(s string) ([]time.Duration, error) {
	var out []time.Duration
	for _, f := range csvList(s) {
		d, err := time.ParseDuration(f)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

func parseFloats(s string) ([]float64, error) {
	var out []float64
	for _, f := range csvList(s) {
		var v float64
		if _, err := fmt.Sscan(f, &v); err != nil {
			return nil, fmt.Errorf("bad number %q", f)
		}
		out = append(out, v)
	}
	return out, nil
}

func newFlags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet("keel-sim "+name, flag.ExitOnError)
	return fs
}
