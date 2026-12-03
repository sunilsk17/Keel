package sim

import "time"

// engine is a discrete-event scheduler over virtual time. Events scheduled
// for the same instant run in the order they were scheduled, which together
// with seeded randomness makes every run reproducible.
type engine struct {
	now  time.Duration
	seq  uint64
	heap []event
	// processed counts executed events, for progress reporting.
	processed uint64
}

type event struct {
	at  time.Duration
	seq uint64
	fn  func()
}

func (e *engine) less(i, j int) bool {
	a, b := &e.heap[i], &e.heap[j]
	return a.at < b.at || (a.at == b.at && a.seq < b.seq)
}

// at schedules fn to run at time t, or now if t is in the past.
func (e *engine) at(t time.Duration, fn func()) {
	if t < e.now {
		t = e.now
	}
	e.seq++
	e.heap = append(e.heap, event{at: t, seq: e.seq, fn: fn})
	i := len(e.heap) - 1
	for i > 0 {
		p := (i - 1) / 2
		if !e.less(i, p) {
			break
		}
		e.heap[i], e.heap[p] = e.heap[p], e.heap[i]
		i = p
	}
}

// after schedules fn to run d from now.
func (e *engine) after(d time.Duration, fn func()) { e.at(e.now+d, fn) }

func (e *engine) pop() event {
	h := e.heap
	top := h[0]
	last := len(h) - 1
	h[0] = h[last]
	h[last] = event{}
	e.heap = h[:last]
	i := 0
	for {
		l, r, m := 2*i+1, 2*i+2, i
		if l < last && e.less(l, m) {
			m = l
		}
		if r < last && e.less(r, m) {
			m = r
		}
		if m == i {
			break
		}
		e.heap[i], e.heap[m] = e.heap[m], e.heap[i]
		i = m
	}
	return top
}

// runUntil executes every event scheduled at or before t and then sets the
// clock to t.
func (e *engine) runUntil(t time.Duration) {
	for len(e.heap) > 0 && e.heap[0].at <= t {
		ev := e.pop()
		e.now = ev.at
		e.processed++
		ev.fn()
	}
	if t > e.now {
		e.now = t
	}
}
