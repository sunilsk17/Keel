package replica

import (
	"fmt"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/raft"
)

// Discipline is the order in which a node takes work from its inbox.
type Discipline uint8

const (
	// FIFO serves peer messages and client requests in arrival order from a
	// single queue, as a node built around one event loop or actor mailbox
	// does.
	FIFO Discipline = iota
	// RoundRobin alternates between a peer queue and a client queue, which
	// approximates an event loop that selects fairly among several channels.
	RoundRobin
	// Priority always serves peer messages first (Keel K1).
	Priority
)

func (d Discipline) String() string {
	switch d {
	case FIFO:
		return "fifo"
	case RoundRobin:
		return "round-robin"
	case Priority:
		return "priority"
	}
	return fmt.Sprintf("Discipline(%d)", uint8(d))
}

// ParseDiscipline converts a name produced by String back to a Discipline.
func ParseDiscipline(s string) (Discipline, error) {
	for _, d := range []Discipline{FIFO, RoundRobin, Priority} {
		if d.String() == s {
			return d, nil
		}
	}
	return 0, fmt.Errorf("unknown queue discipline %q", s)
}

// ClientRequest is a request together with where to send the answer.
type ClientRequest struct {
	Req api.Request
	// Arrival is when the request reached the node, on the node's clock. The
	// request's deadline is Arrival + Req.Budget.
	Arrival time.Duration
	// Reply delivers the response. It must not block.
	Reply func(api.Response)
}

// Event is one unit of work in a node's inbox: a peer message or a client
// request.
type Event struct {
	Peer   *raft.Message
	Client *ClientRequest
}

// Inbox holds a node's pending work. It is not safe for concurrent use.
//
// An inbox may be bounded, as the buffers between a network and a server
// always are in practice. Under FIFO the bound applies to the single shared
// queue, so a flood of client requests can crowd out peer messages; under the
// other disciplines it applies to each queue separately.
type Inbox struct {
	disc     Discipline
	capacity int
	all      queue[Event]
	peer     queue[Event]
	client   queue[Event]
	turn     bool
	clients  int
}

// NewInbox returns an empty inbox with the given discipline. capacity bounds
// the number of queued events as described on Inbox; zero means unbounded.
func NewInbox(d Discipline, capacity int) *Inbox { return &Inbox{disc: d, capacity: capacity} }

// Discipline returns the inbox's discipline.
func (in *Inbox) Discipline() Discipline { return in.disc }

// Push adds an event. It reports false, and drops the event, if the queue
// the event belongs to is full.
func (in *Inbox) Push(ev Event) bool {
	q := &in.all
	if in.disc != FIFO {
		q = &in.client
		if ev.Peer != nil {
			q = &in.peer
		}
	}
	if in.capacity > 0 && q.len() >= in.capacity {
		return false
	}
	q.push(ev)
	if ev.Client != nil {
		in.clients++
	}
	return true
}

// Pop removes the next event according to the discipline.
func (in *Inbox) Pop() (Event, bool) {
	ev, ok := in.pop()
	if ok && ev.Client != nil {
		in.clients--
	}
	return ev, ok
}

func (in *Inbox) pop() (Event, bool) {
	switch in.disc {
	case FIFO:
		return in.all.pop()
	case Priority:
		if ev, ok := in.peer.pop(); ok {
			return ev, true
		}
		return in.client.pop()
	default:
		in.turn = !in.turn
		first, second := &in.peer, &in.client
		if !in.turn {
			first, second = second, first
		}
		if ev, ok := first.pop(); ok {
			return ev, true
		}
		return second.pop()
	}
}

// Len returns the number of queued events.
func (in *Inbox) Len() int { return in.all.len() + in.peer.len() + in.client.len() }

// ClientLen returns the number of queued client requests.
func (in *Inbox) ClientLen() int { return in.clients }

// queue is a FIFO that reuses its backing array.
type queue[T any] struct {
	items []T
	head  int
}

func (q *queue[T]) push(v T) { q.items = append(q.items, v) }

func (q *queue[T]) pop() (T, bool) {
	var zero T
	if q.head == len(q.items) {
		return zero, false
	}
	v := q.items[q.head]
	q.items[q.head] = zero
	q.head++
	if q.head == len(q.items) {
		q.items = q.items[:0]
		q.head = 0
	} else if q.head > 1024 && q.head*2 > len(q.items) {
		n := copy(q.items, q.items[q.head:])
		clear(q.items[n:])
		q.items = q.items[:n]
		q.head = 0
	}
	return v, true
}

func (q *queue[T]) len() int { return len(q.items) - q.head }
