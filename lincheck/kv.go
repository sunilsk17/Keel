package lincheck

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/sunilsk17/Keel/kv"
)

// KVInput is a key-value operation as invoked by a client.
type KVInput struct {
	Op     kv.Op
	Key    string
	Value  string
	Expect string
}

// KVOutput is the observed result of a key-value operation.
type KVOutput struct {
	Status kv.Status
	Value  string
}

// KVOp is one operation in a key-value history.
type KVOp = Op[KVInput, KVOutput]

// kvState is the model state of a single key.
type kvState struct {
	exists bool
	value  string
}

// KVModel specifies a single key of the store in package kv.
var KVModel = Model[kvState, KVInput, KVOutput]{
	Init: func() kvState { return kvState{} },
	Step: stepKV,
}

func stepKV(s kvState, in KVInput, out KVOutput, pending bool) (bool, kvState) {
	want := KVOutput{}
	next := s
	switch in.Op {
	case kv.OpGet:
		if s.exists {
			want = KVOutput{Status: kv.StatusOK, Value: s.value}
		} else {
			want = KVOutput{Status: kv.StatusNotFound}
		}
	case kv.OpPut:
		want = KVOutput{Status: kv.StatusOK}
		next = kvState{exists: true, value: in.Value}
	case kv.OpDelete:
		if s.exists {
			want = KVOutput{Status: kv.StatusOK}
		} else {
			want = KVOutput{Status: kv.StatusNotFound}
		}
		next = kvState{}
	case kv.OpAppend:
		want = KVOutput{Status: kv.StatusOK}
		next = kvState{exists: true, value: s.value + in.Value}
	case kv.OpCAS:
		switch {
		case !s.exists:
			want = KVOutput{Status: kv.StatusNotFound}
		case s.value == in.Expect:
			want = KVOutput{Status: kv.StatusOK}
			next = kvState{exists: true, value: in.Value}
		default:
			want = KVOutput{Status: kv.StatusCASMismatch, Value: s.value}
		}
	default:
		return false, s
	}
	if !pending && out != want {
		return false, s
	}
	return true, next
}

// KVReport is the result of checking a key-value history.
type KVReport struct {
	Verdict Verdict
	// Key is the first key whose sub-history is not linearizable (or whose
	// check was inconclusive).
	Key string
	// Ops is that key's sub-history.
	Ops []KVOp
}

// CheckKV checks a key-value history one key at a time. budget bounds the
// search for each key; zero means unlimited.
func CheckKV(ops []KVOp, budget int) KVReport {
	byKey := make(map[string][]KVOp)
	for _, op := range ops {
		byKey[op.Input.Key] = append(byKey[op.Input.Key], op)
	}
	report := KVReport{Verdict: Linearizable}
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		switch v := Check(KVModel, byKey[key], budget); v {
		case Violation:
			return KVReport{Verdict: Violation, Key: key, Ops: byKey[key]}
		case Inconclusive:
			if report.Verdict == Linearizable {
				report = KVReport{Verdict: Inconclusive, Key: key, Ops: byKey[key]}
			}
		}
	}
	return report
}

// Describe renders a sub-history for a failure report, one operation per
// line in call order.
func Describe(ops []KVOp) string {
	sorted := slices.Clone(ops)
	slices.SortStableFunc(sorted, func(a, b KVOp) int {
		switch {
		case a.Call < b.Call:
			return -1
		case a.Call > b.Call:
			return 1
		}
		return 0
	})
	var sb strings.Builder
	for _, op := range sorted {
		ret := "pending"
		if op.Return != Pending {
			ret = fmt.Sprint(op.Return)
		}
		fmt.Fprintf(&sb, "client %-3d [%d, %s] %s(%q", op.Client, op.Call, ret, op.Input.Op, op.Input.Key)
		if op.Input.Op == kv.OpCAS {
			fmt.Fprintf(&sb, ", expect=%q", op.Input.Expect)
		}
		if op.Input.Op.IsWrite() && op.Input.Op != kv.OpDelete {
			fmt.Fprintf(&sb, ", %q", op.Input.Value)
		}
		sb.WriteString(")")
		if op.Return != Pending {
			fmt.Fprintf(&sb, " -> %s", op.Output.Status)
			if op.Output.Value != "" {
				fmt.Fprintf(&sb, " %q", op.Output.Value)
			}
		}
		sb.WriteByte('\n')
	}
	return sb.String()
}
