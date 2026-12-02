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
type Inbox struct {
	disc    Discipline
	all     queue[Event]
	peer    queue[Event]
	client  queue[Event]
	turn    bool
	clients int
}

// NewInbox returns an empty inbox with the given discipline.
func NewInbox(d Discipline) *Inbox { return &Inbox{disc: d} }

// Discipline returns the inbox's discipline.
func (in *Inbox) Discipline() Discipline { return in.disc }

// Push adds an event.
func (in *Inbox) Push(ev Event) {
	if ev.Client != nil {
		in.clients++
	}
	if in.disc == FIFO {
		in.all.push(ev)
		return
	}
	if ev.Peer != nil {
		in.peer.push(ev)
	} else {
		in.client.push(ev)
	}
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
