package lincheck

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/sunilsk17/Keel/kv"
)

func put(client int, call, ret int64, v string) KVOp {
	return KVOp{Client: client, Call: call, Return: ret, Input: KVInput{Op: kv.OpPut, Key: "x", Value: v}, Output: KVOutput{Status: kv.StatusOK}}
}

func get(client int, call, ret int64, v string, found bool) KVOp {
	out := KVOutput{Status: kv.StatusNotFound}
	if found {
		out = KVOutput{Status: kv.StatusOK, Value: v}
	}
	return KVOp{Client: client, Call: call, Return: ret, Input: KVInput{Op: kv.OpGet, Key: "x"}, Output: out}
}

func app(client int, call, ret int64, v string) KVOp {
	return KVOp{Client: client, Call: call, Return: ret, Input: KVInput{Op: kv.OpAppend, Key: "x", Value: v}, Output: KVOutput{Status: kv.StatusOK}}
}

func TestHandWrittenHistories(t *testing.T) {
	cases := []struct {
		name string
		ops  []KVOp
		want Verdict
	}{
		{"empty", nil, Linearizable},
		{"sequential", []KVOp{put(1, 0, 1, "a"), get(2, 2, 3, "a", true)}, Linearizable},
		{"stale read after write completed", []KVOp{put(1, 0, 1, "a"), put(1, 2, 3, "b"), get(2, 4, 5, "a", true)}, Violation},
		{"concurrent read may see old or new", []KVOp{put(1, 0, 1, "a"), put(1, 2, 6, "b"), get(2, 3, 4, "a", true), get(3, 3, 5, "b", true)}, Linearizable},
		{"new then old is not linearizable", []KVOp{put(1, 0, 1, "a"), put(1, 2, 10, "b"), get(2, 3, 4, "b", true), get(3, 5, 6, "a", true)}, Violation},
		{"read of never-written value", []KVOp{put(1, 0, 1, "a"), get(2, 2, 3, "zzz", true)}, Violation},
		{"pending write observed", []KVOp{put(1, 0, Pending, "a"), get(2, 5, 6, "a", true)}, Linearizable},
		{"pending write unobserved", []KVOp{put(1, 0, Pending, "a"), get(2, 5, 6, "", false)}, Linearizable},
		{"pending write cannot precede its call", []KVOp{get(2, 0, 1, "a", true), put(1, 5, Pending, "a")}, Violation},
		{"duplicate append detected", []KVOp{app(1, 0, 1, "a"), get(2, 2, 3, "aa", true)}, Violation},
		{"appends ordered", []KVOp{app(1, 0, 3, "a"), app(2, 1, 4, "b"), get(3, 5, 6, "ba", true)}, Linearizable},
		{"touching intervals are concurrent", []KVOp{put(1, 0, 5, "a"), get(2, 5, 6, "", false)}, Linearizable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := CheckKV(tc.ops, 0).Verdict; got != tc.want {
				t.Fatalf("got %v, want %v\n%s", got, tc.want, Describe(tc.ops))
			}
		})
	}
}

func TestCASSemantics(t *testing.T) {
	cas := func(client int, call, ret int64, expect, v string, st kv.Status, cur string) KVOp {
		return KVOp{Client: client, Call: call, Return: ret,
			Input:  KVInput{Op: kv.OpCAS, Key: "x", Expect: expect, Value: v},
			Output: KVOutput{Status: st, Value: cur}}
	}
	ok := []KVOp{put(1, 0, 1, "a"), cas(2, 2, 3, "a", "b", kv.StatusOK, ""), get(3, 4, 5, "b", true)}
	if v := CheckKV(ok, 0).Verdict; v != Linearizable {
		t.Fatalf("valid CAS history: %v", v)
	}
	// Two CAS operations from the same expected value cannot both succeed.
	bad := []KVOp{put(1, 0, 1, "a"), cas(2, 2, 5, "a", "b", kv.StatusOK, ""), cas(3, 2, 5, "a", "c", kv.StatusOK, "")}
	if v := CheckKV(bad, 0).Verdict; v != Violation {
		t.Fatalf("double CAS success: %v", v)
	}
}

func TestPartitionsByKey(t *testing.T) {
	ops := []KVOp{
		{Client: 1, Call: 0, Return: 1, Input: KVInput{Op: kv.OpPut, Key: "a", Value: "1"}, Output: KVOutput{Status: kv.StatusOK}},
		{Client: 1, Call: 2, Return: 3, Input: KVInput{Op: kv.OpGet, Key: "b"}, Output: KVOutput{Status: kv.StatusOK, Value: "1"}},
	}
	r := CheckKV(ops, 0)
	if r.Verdict != Violation || r.Key != "b" {
		t.Fatalf("report %+v", r)
	}
}

func TestBudget(t *testing.T) {
	var ops []KVOp
	for i := range 14 {
		ops = append(ops, app(i, 0, 100, fmt.Sprint(i%3)))
	}
	ops = append(ops, get(99, 200, 201, "nope", true))
	if v := CheckKV(ops, 50).Verdict; v != Inconclusive {
		t.Fatalf("got %v with a tiny budget", v)
	}
}

// bruteForce enumerates every total order consistent with real time.
func bruteForce(ops []KVOp) bool {
	n := len(ops)
	used := make([]bool, n)
	var rec func(depth int, s kvState) bool
	rec = func(depth int, s kvState) bool {
		if depth == n {
			return true
		}
		for i := range n {
			if used[i] {
				continue
			}
			// i may go next only if no unused op returned before i's call.
			blocked := false
			for j := range n {
				if !used[j] && j != i && ops[j].Return < ops[i].Call {
					blocked = true
					break
				}
			}
			if blocked {
				continue
			}
			ok, next := stepKV(s, ops[i].Input, ops[i].Output, ops[i].Return == Pending)
			if !ok {
				continue
			}
			used[i] = true
			if rec(depth+1, next) {
				return true
			}
			used[i] = false
		}
		return false
	}
	return rec(0, kvState{})
}

// randomHistory builds a linearizable history by choosing a linearization
// point inside each operation's interval, then optionally corrupts one output.
func randomHistory(rng *rand.Rand, n int, corrupt bool) []KVOp {
	type pending struct {
		op    KVOp
		point int64
	}
	values := []string{"a", "b", "c"}
	ops := make([]pending, n)
	for i := range ops {
		call := rng.Int64N(40)
		ret := call + 1 + rng.Int64N(15)
		in := KVInput{Key: "x"}
		switch rng.IntN(5) {
		case 0, 1:
			in.Op = kv.OpGet
		case 2:
			in.Op, in.Value = kv.OpPut, values[rng.IntN(3)]
		case 3:
			in.Op, in.Value = kv.OpAppend, values[rng.IntN(3)]
		case 4:
			in.Op, in.Expect, in.Value = kv.OpCAS, values[rng.IntN(3)], values[rng.IntN(3)]
		}
		ops[i] = pending{op: KVOp{Client: i, Call: call, Return: ret, Input: in}, point: call + rng.Int64N(ret-call)}
	}
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int { return int(ops[a].point - ops[b].point) })
	s := kvState{}
	for _, i := range order {
		// Compute the true output by stepping with "pending" (no check) and
		// reading what a correct store would have returned.
		out := trueOutput(s, ops[i].op.Input)
		_, s = stepKV(s, ops[i].op.Input, out, false)
		ops[i].op.Output = out
	}
	hist := make([]KVOp, n)
	for i := range ops {
		hist[i] = ops[i].op
		if rng.IntN(8) == 0 {
			hist[i].Return = Pending
		}
	}
	if corrupt {
		i := rng.IntN(n)
		hist[i].Output = KVOutput{Status: kv.StatusOK, Value: values[rng.IntN(3)] + values[rng.IntN(3)]}
	}
	return hist
}

func trueOutput(s kvState, in KVInput) KVOutput {
	for _, cand := range []KVOutput{
		{Status: kv.StatusOK},
		{Status: kv.StatusOK, Value: s.value},
		{Status: kv.StatusNotFound},
		{Status: kv.StatusCASMismatch, Value: s.value},
	} {
		if ok, _ := stepKV(s, in, cand, false); ok {
			return cand
		}
	}
	panic("no valid output")
}

func TestAgreesWithBruteForce(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	violations := 0
	for iter := range 3000 {
		n := 2 + rng.IntN(6)
		h := randomHistory(rng, n, iter%2 == 1)
		want := bruteForce(h)
		got := Check(KVModel, h, 0) == Linearizable
		if got != want {
			t.Fatalf("iteration %d: checker=%v brute force=%v\n%s", iter, got, want, Describe(h))
		}
		if !want {
			violations++
		}
		if iter%2 == 0 && !want {
			t.Fatalf("uncorrupted history judged non-linearizable:\n%s", Describe(h))
		}
	}
	if violations < 200 {
		t.Fatalf("only %d violating histories generated; the test is too weak", violations)
	}
}

func BenchmarkCheckManyConcurrentOps(b *testing.B) {
	rng := rand.New(rand.NewPCG(3, 4))
	h := randomHistory(rng, 60, false)
	b.ResetTimer()
	for range b.N {
		Check(KVModel, h, 0)
	}
}
