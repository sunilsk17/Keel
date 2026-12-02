// Package lincheck decides whether a concurrent history is linearizable with
// respect to a sequential model.
//
// The search is the Wing & Gong algorithm with the refinements of Lowe
// ("Testing for linearizability", 2017) also used by Knossos and Porcupine:
// operations are linearized just in time by walking a linked list of call and
// return events, and (linearized-set, model-state) pairs that were already
// explored are cached so equivalent branches are pruned. Histories are split
// into independent partitions (P-compositionality, Horn & Kroening 2015),
// which for a key-value store means one partition per key.
package lincheck

import (
	"math"
	"slices"
)

// Pending marks an operation whose outcome was never observed (the client
// gave up). It may take effect at any point after its call, or not at all.
const Pending int64 = math.MaxInt64

// Op is one operation in a history. Call and Return are timestamps from a
// single clock; op A precedes op B in real time iff A.Return < B.Call.
type Op[I, O any] struct {
	Client int
	Input  I
	Output O
	Call   int64
	Return int64
}

// Model is a sequential specification. Step reports whether out is a valid
// result of applying in to state s and returns the resulting state. For a
// pending operation Step is called with the zero-value output and must treat
// it as "any result".
type Model[S comparable, I, O any] struct {
	Init func() S
	Step func(s S, in I, out O, pending bool) (bool, S)
}

// Verdict is the outcome of a check.
type Verdict int

const (
	// Linearizable: a valid linearization was found.
	Linearizable Verdict = iota
	// Violation: no valid linearization exists.
	Violation
	// Inconclusive: the search budget ran out.
	Inconclusive
)

func (v Verdict) String() string {
	switch v {
	case Linearizable:
		return "linearizable"
	case Violation:
		return "violation"
	}
	return "inconclusive"
}

type event struct {
	id     int
	isCall bool
	time   int64
	match  *event // call <-> return
	prev   *event
	next   *event
}

type cacheKey[S comparable] struct {
	bits  string
	state S
}

type frame[S comparable] struct {
	call  *event
	state S
}

// Check decides linearizability of a single partition. budget bounds the
// number of search steps; zero means unlimited.
func Check[S comparable, I, O any](m Model[S, I, O], ops []Op[I, O], budget int) Verdict {
	if len(ops) == 0 {
		return Linearizable
	}
	head := buildList(ops)
	bits := newBitset(len(ops))
	cache := make(map[cacheKey[S]]struct{})
	var stack []frame[S]
	state := m.Init()
	steps := 0

	ev := head.next
	for head.next != nil {
		steps++
		if budget > 0 && steps > budget {
			return Inconclusive
		}
		if ev.isCall {
			op := ops[ev.id]
			ok, next := m.Step(state, op.Input, op.Output, op.Return == Pending)
			if ok {
				bits.set(ev.id)
				key := cacheKey[S]{bits: bits.key(), state: next}
				if _, seen := cache[key]; !seen {
					cache[key] = struct{}{}
					stack = append(stack, frame[S]{call: ev, state: state})
					state = next
					lift(ev)
					ev = head.next
					continue
				}
				bits.clear(ev.id)
			}
			ev = ev.next
			continue
		}
		// A return event: the operation it closes cannot be linearized later
		// than here, so this branch fails. Backtrack.
		if len(stack) == 0 {
			return Violation
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = top.state
		bits.clear(top.call.id)
		unlift(top.call)
		ev = top.call.next
	}
	return Linearizable
}

// buildList returns a sentinel head followed by all call and return events in
// time order. At equal timestamps calls come first, which treats touching
// intervals as concurrent: the conservative choice.
func buildList[I, O any](ops []Op[I, O]) *event {
	events := make([]*event, 0, 2*len(ops))
	for i, op := range ops {
		call := &event{id: i, isCall: true, time: op.Call}
		ret := &event{id: i, time: op.Return, match: call}
		call.match = ret
		events = append(events, call, ret)
	}
	slices.SortStableFunc(events, func(a, b *event) int {
		switch {
		case a.time < b.time:
			return -1
		case a.time > b.time:
			return 1
		case a.isCall && !b.isCall:
			return -1
		case !a.isCall && b.isCall:
			return 1
		}
		return 0
	})
	head := &event{id: -1}
	prev := head
	for _, e := range events {
		prev.next = e
		e.prev = prev
		prev = e
	}
	return head
}

// lift removes a call event and its matching return from the list.
func lift(call *event) {
	call.prev.next = call.next
	if call.next != nil {
		call.next.prev = call.prev
	}
	ret := call.match
	ret.prev.next = ret.next
	if ret.next != nil {
		ret.next.prev = ret.prev
	}
}

// unlift reverses lift. Events are restored in reverse order of removal.
func unlift(call *event) {
	ret := call.match
	ret.prev.next = ret
	if ret.next != nil {
		ret.next.prev = ret
	}
	call.prev.next = call
	if call.next != nil {
		call.next.prev = call
	}
}

type bitset []uint64

func newBitset(n int) bitset { return make(bitset, (n+63)/64) }

func (b bitset) set(i int)   { b[i/64] |= 1 << (uint(i) % 64) }
func (b bitset) clear(i int) { b[i/64] &^= 1 << (uint(i) % 64) }

func (b bitset) key() string {
	buf := make([]byte, 8*len(b))
	for i, w := range b {
		for j := range 8 {
			buf[8*i+j] = byte(w >> (8 * j))
		}
	}
	return string(buf)
}
