// Command keel-load offers open-loop load to a Keel cluster and records a
// timeline in the same format as "keel-sim run", so that real and
// simulated runs can be plotted together.
//
//	keel-load -servers 1=127.0.0.1:8001,... -http 1=127.0.0.1:9001,... \
//	    -rate 3000 -duration 30s -trigger pause:10s:2s -out timeline.csv
//
// Operations arrive as a Poisson process regardless of how the cluster
// responds, the way requests from a large client population do. The pause
// trigger stops the current leader's process with SIGSTOP and resumes it
// with SIGCONT, so it needs the cluster on this machine; the spike trigger
// multiplies the offered rate.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sunilsk17/Keel/client"
	"github.com/sunilsk17/Keel/internal/addrbook"
	"github.com/sunilsk17/Keel/kv"
)

func main() {
	log.SetFlags(0)
	log.SetPrefix("keel-load: ")
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

type trigger struct {
	kind    string
	at, dur time.Duration
	factor  float64
}

func parseTrigger(s string) (trigger, error) {
	f := strings.Split(s, ":")
	if len(f) < 3 || len(f) > 4 {
		return trigger{}, fmt.Errorf("trigger %q: want kind:at:for[:factor]", s)
	}
	t := trigger{kind: f[0], factor: 2}
	var err error
	if t.at, err = time.ParseDuration(f[1]); err != nil {
		return trigger{}, err
	}
	if t.dur, err = time.ParseDuration(f[2]); err != nil {
		return trigger{}, err
	}
	if len(f) == 4 {
		if t.factor, err = strconv.ParseFloat(f[3], 64); err != nil {
			return trigger{}, err
		}
	}
	if t.kind != "pause" && t.kind != "spike" {
		return trigger{}, fmt.Errorf("trigger %q: kind must be pause or spike", s)
	}
	return t, nil
}

func run() error {
	servers := flag.String("servers", os.Getenv("KEEL_SERVERS"), "client addresses, as id=host:port,...")
	httpAddrs := flag.String("http", os.Getenv("KEEL_HTTP"), "HTTP addresses, as id=host:port,... (for server metrics and triggers)")
	rate := flag.Float64("rate", 1000, "offered load, operations per second")
	duration := flag.Duration("duration", 30*time.Second, "length of the run")
	sessions := flag.Int("sessions", 64, "client sessions operations are spread over")
	keys := flag.Int("keys", 1000, "key space")
	valueSize := flag.Int("value-size", 128, "bytes per written value")
	writes := flag.Float64("writes", 1, "fraction of operations that are writes")
	policyName := flag.String("policy", "backoff", "client retry policy: aggressive, backoff or pushback")
	bucket := flag.Duration("bucket", 100*time.Millisecond, "timeline resolution")
	trig := flag.String("trigger", "", "pause:AT:FOR or spike:AT:FOR[:FACTOR]")
	seed := flag.Uint64("seed", 1, "random seed for the workload")
	out := flag.String("out", "-", "timeline CSV, or - for standard output")
	flag.Parse()

	book, err := addrbook.Parse(*servers)
	if err != nil {
		return fmt.Errorf("-servers: %w", err)
	}
	policy, err := client.PolicyByName(*policyName)
	if err != nil {
		return err
	}
	var trigs []trigger
	if *trig != "" {
		t, err := parseTrigger(*trig)
		if err != nil {
			return err
		}
		trigs = append(trigs, t)
	}
	var sampler *sampler
	if *httpAddrs != "" {
		hb, err := addrbook.Parse(*httpAddrs)
		if err != nil {
			return fmt.Errorf("-http: %w", err)
		}
		sampler = newSampler(hb)
	} else if len(trigs) > 0 && trigs[0].kind == "pause" {
		return errors.New("the pause trigger needs -http to find the leader")
	}

	rec := newRecorder(*bucket, *duration)
	clients := make([]*client.Client, *sessions)
	for i := range clients {
		c, err := client.New(client.Config{
			Servers: book,
			Policy:  policy,
			ID:      *seed<<20 | uint64(i+1),
			Observe: rec.attempt,
		})
		if err != nil {
			return err
		}
		defer c.Close()
		clients[i] = c
	}

	start := time.Now()
	rec.start = start
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if sampler != nil {
		go sampler.run(ctx, rec)
	}
	factor := newFactor()
	for _, t := range trigs {
		go fire(ctx, t, start, sampler, factor)
	}

	rng := rand.New(rand.NewPCG(*seed, 0x6c6f6164))
	value := make([]byte, *valueSize)
	for i := range value {
		value[i] = 'a' + byte(i%26)
	}
	var wg sync.WaitGroup
	end := start.Add(*duration)
	next := start
	for {
		now := time.Now()
		if !now.Before(end) {
			break
		}
		for !next.After(now) {
			cmd := kv.Command{Op: kv.OpGet, Key: "k" + strconv.Itoa(rng.IntN(*keys))}
			if rng.Float64() < *writes {
				cmd.Op, cmd.Value = kv.OpPut, value
			}
			c := clients[rng.IntN(len(clients))]
			rec.offered(next)
			wg.Add(1)
			go func(arrival time.Time) {
				defer wg.Done()
				_, err := c.Do(context.Background(), cmd)
				rec.done(arrival, time.Now(), err)
			}(next)
			r := *rate * factor.get()
			next = next.Add(time.Duration(rng.ExpFloat64() / r * float64(time.Second)))
		}
		if d := time.Until(next); d > 0 {
			time.Sleep(min(d, time.Until(end)))
		}
	}
	wg.Wait()
	cancel()

	var w io.Writer = os.Stdout
	if *out != "-" {
		f, err := os.Create(*out)
		if err != nil {
			return err
		}
		defer f.Close()
		w = f
	}
	bw := bufio.NewWriter(w)
	if err := rec.writeCSV(bw); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	rec.summary(os.Stderr)
	return nil
}

// factor is the current rate multiplier, changed by spike triggers.
type factor struct {
	mu sync.Mutex
	v  float64
}

func newFactor() *factor { return &factor{v: 1} }

func (f *factor) get() float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.v
}

func (f *factor) set(v float64) {
	f.mu.Lock()
	f.v = v
	f.mu.Unlock()
}

func fire(ctx context.Context, t trigger, start time.Time, s *sampler, f *factor) {
	sleepUntil := func(at time.Time) bool {
		select {
		case <-time.After(time.Until(at)):
			return true
		case <-ctx.Done():
			return false
		}
	}
	if !sleepUntil(start.Add(t.at)) {
		return
	}
	switch t.kind {
	case "spike":
		f.set(t.factor)
		log.Printf("t=%v: offered load x%g for %v", t.at, t.factor, t.dur)
		sleepUntil(start.Add(t.at + t.dur))
		f.set(1)
	case "pause":
		id, pid := s.leader()
		if pid == 0 {
			log.Printf("t=%v: no leader known; pause skipped", t.at)
			return
		}
		if err := pause(pid); err != nil {
			log.Printf("t=%v: pausing node %d (pid %d): %v", t.at, id, pid, err)
			return
		}
		log.Printf("t=%v: paused leader %d (pid %d) for %v", t.at, id, pid, t.dur)
		// Resume even if the run ends first, or the node stays stopped.
		time.Sleep(time.Until(start.Add(t.at + t.dur)))
		if err := resume(pid); err != nil {
			log.Printf("resuming pid %d: %v", pid, err)
		}
	}
}

// percentile returns the p-th percentile of sorted latencies.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[max(i, 0)]
}
