//go:build simbugs

package sim

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/sunilsk17/Keel/internal/bugs"
	"github.com/sunilsk17/Keel/system"
)

// TestOraclesCatchSeededBugs enables each deliberate bug in turn and runs
// correctness campaigns until an oracle fires. A bug that survives the
// whole seed budget means the oracles, or the fault schedule, are too weak
// to catch it.
//
// Run with: go test -tags simbugs ./sim -run TestOracles -v
// Set KEEL_ORACLE_CSV to also write the table as CSV.
func TestOraclesCatchSeededBugs(t *testing.T) {
	const maxSeeds = 300
	var rows []string
	for _, b := range bugs.All() {
		t.Run(b.String(), func(t *testing.T) {
			bugs.Reset()
			bugs.Set(b, true)
			defer bugs.Reset()
			runs := 0
			for seed := uint64(1); seed <= maxSeeds; seed++ {
				runs++
				res := Check(DefaultCheckConfig(seed, system.Baseline()))
				if !res.Failed() {
					continue
				}
				oracle := classify(res)
				t.Logf("caught after %d runs (seed %d) by %s: %s", runs, seed, oracle, firstLine(res.Violations[0]))
				rows = append(rows, fmt.Sprintf("%s,%d,%d,%s", b, runs, seed, oracle))
				return
			}
			rows = append(rows, fmt.Sprintf("%s,%d,,missed", b, runs))
			t.Errorf("bug %s survived %d seeds", b, maxSeeds)
		})
	}
	if path := os.Getenv("KEEL_ORACLE_CSV"); path != "" {
		data := "bug,runs,seed,oracle\n" + strings.Join(rows, "\n") + "\n"
		if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// classify names the oracle behind the first violation of a failed run.
func classify(res *CheckResult) string {
	v := res.Violations[0]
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
