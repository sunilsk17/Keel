//go:build simbugs

package sim

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/sunilsk17/Keel/internal/bugs"
	"github.com/sunilsk17/Keel/system"
)

// TestOraclesCatchSeededBugs enables each deliberate bug in turn, runs
// correctness campaigns, seeds 1, 2, 3 and so on, until an oracle fires,
// and then runs every directed scenario. A bug that neither finds means the
// oracles, or the schedules, are too weak to catch it.
//
// Run with: go test -tags simbugs ./sim -run TestOracles -v
// Set KEEL_ORACLE_CSV to also write the table as CSV.
func TestOraclesCatchSeededBugs(t *testing.T) {
	const maxSeeds = 300
	workers := runtime.NumCPU()
	var rows []string
	for _, b := range bugs.All() {
		t.Run(b.String(), func(t *testing.T) {
			bugs.Reset()
			bugs.Set(b, true)
			defer bugs.Reset()
			caught := false
			random := ",missed"
			// Seeds run in parallel batches; the result is the first failing
			// seed in order, exactly as a sequential search would find.
		search:
			for first := uint64(1); first <= maxSeeds; first += uint64(workers) {
				results := make([]*CheckResult, min(workers, maxSeeds-int(first)+1))
				var wg sync.WaitGroup
				for i := range results {
					wg.Add(1)
					go func() {
						defer wg.Done()
						results[i] = Check(DefaultCheckConfig(first+uint64(i), system.Baseline()))
					}()
				}
				wg.Wait()
				for _, res := range results {
					if res.Failed() {
						oracle := classify(res.Violations)
						t.Logf("campaign: caught at seed %d by %s: %s", res.Seed, oracle, firstLine(res.Violations[0]))
						random = fmt.Sprintf("%d,%s", res.Seed, oracle)
						caught = true
						break search
					}
				}
			}
			if !caught {
				t.Logf("campaign: survived %d seeds", maxSeeds)
			}
			var directed []string
			for _, sc := range directedScenarios {
				d, err := sc.run()
				v := d.violations()
				switch {
				case len(v) > 0:
					oracle := classify(v)
					t.Logf("%s: caught by %s: %s", sc.name, oracle, firstLine(v[0]))
					directed = append(directed, sc.name+":"+oracle)
					caught = true
				case err != nil:
					t.Logf("%s: did not complete: %v", sc.name, err)
				}
			}
			rows = append(rows, fmt.Sprintf("%s,%s,%s", b, random, strings.Join(directed, " ")))
			if !caught {
				t.Errorf("bug %s was not caught", b)
			}
		})
	}
	if path := os.Getenv("KEEL_ORACLE_CSV"); path != "" {
		data := "bug,seed,oracle,directed\n" + strings.Join(rows, "\n") + "\n"
		if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// classify names the oracle behind the first of a run's violations.
func classify(violations []string) string {
	v := violations[0]
	for _, k := range []string{"election safety", "state machine safety", "leader completeness", "log matching", "linearizability", "liveness", "state machines of"} {
		if strings.Contains(v, k) {
			if k == "state machines of" {
				return "convergence"
			}
			return k
		}
	}
	return "other"
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}
