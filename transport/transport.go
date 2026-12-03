// Package transport carries Raft messages between replicas over TCP.
//
// Every peer has a dedicated sender goroutine fed by a bounded queue. Send
// never blocks: when a peer's queue is full the message is dropped, as
// etcd's stream writer does. Raft tolerates lost messages, while a sender
// that blocked would stall the event loop behind the slowest peer.
//
// A connection starts with the sender's node ID; after that each frame
// holds one message in the encoding of package wire. Connections are
// re-established with backoff when they fail.
package transport

import (
	"bufio"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sunilsk17/Keel/internal/frame"
	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/wire"
)

// QueueSize is the capacity of each peer's send queue.
const QueueSize = 4096

// Transport sends messages to peers and delivers messages it receives.
type Transport struct {
	id      raft.NodeID
	ln      net.Listener
	deliver func(raft.Message)

	mu    sync.Mutex
	peers map[raft.NodeID]*peer
	conns map[net.Conn]struct{}

	done chan struct{}
	wg   sync.WaitGroup

	sent, dropped, received atomic.Uint64
}

// Stats counts messages.
type Stats struct {
	Sent, Dropped, Received uint64
}

// Listen starts a transport for node id listening on addr. deliver is called
// from receiver goroutines for every message received; it must be safe for
// concurrent use and should not block.
func Listen(id raft.NodeID, addr string, deliver func(raft.Message)) (*Transport, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	t := &Transport{
		id: id, ln: ln, deliver: deliver,
		peers: make(map[raft.NodeID]*peer),
		conns: make(map[net.Conn]struct{}),
		done:  make(chan struct{}),
	}
	t.wg.Add(1)
	go t.accept()
	return t, nil
}

// Addr returns the listening address.
func (t *Transport) Addr() net.Addr { return t.ln.Addr() }

// Stats returns message counters.
func (t *Transport) Stats() Stats {
	return Stats{Sent: t.sent.Load(), Dropped: t.dropped.Load(), Received: t.received.Load()}
}

// SetPeer sets the address of a peer, starting its sender if needed.
func (t *Transport) SetPeer(id raft.NodeID, addr string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p := t.peers[id]; p != nil {
		p.setAddr(addr)
		return
	}
	select {
	case <-t.done:
		return
	default:
	}
	p := &peer{t: t, id: id, addr: addr, queue: make(chan raft.Message, QueueSize)}
	t.peers[id] = p
	t.wg.Add(1)
	go p.run()
}

// Send queues messages for their destinations without blocking.
func (t *Transport) Send(msgs []raft.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, m := range msgs {
		p := t.peers[m.To]
		if p == nil {
			t.dropped.Add(1)
			continue
		}
		select {
		case p.queue <- m:
		default:
			t.dropped.Add(1)
		}
	}
}

// Close stops the transport and waits for its goroutines.
func (t *Transport) Close() error {
	t.mu.Lock()
	select {
	case <-t.done:
		t.mu.Unlock()
		return nil
	default:
	}
	close(t.done)
	err := t.ln.Close()
	for c := range t.conns {
		c.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
	return err
}

func (t *Transport) track(c net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.done:
		return false
	default:
	}
	t.conns[c] = struct{}{}
	return true
}

func (t *Transport) untrack(c net.Conn) {
	t.mu.Lock()
	delete(t.conns, c)
	t.mu.Unlock()
	c.Close()
}

func (t *Transport) accept() {
	defer t.wg.Done()
	for {
		c, err := t.ln.Accept()
		if err != nil {
			return
		}
		if !t.track(c) {
			c.Close()
			return
		}
		t.wg.Add(1)
		go t.receive(c)
	}
}

func (t *Transport) receive(c net.Conn) {
	defer t.wg.Done()
	defer t.untrack(c)
	r := bufio.NewReaderSize(c, 64<<10)
	buf, err := frame.Read(r, nil)
	if err != nil {
		return
	}
	hello := wire.NewReader(buf)
	from := raft.NodeID(hello.Uvarint())
	if hello.Done() != nil || from == raft.None {
		return
	}
	for {
		// A fresh buffer per frame: decoded messages alias it and outlive
		// this loop iteration.
		buf, err = frame.Read(r, nil)
		if err != nil {
			return
		}
		m, err := wire.DecodeMessage(buf)
		if err != nil || m.From != from || m.To != t.id {
			return
		}
		t.received.Add(1)
		t.deliver(m)
	}
}

type peer struct {
	t     *Transport
	id    raft.NodeID
	queue chan raft.Message

	mu   sync.Mutex
	addr string
	conn net.Conn
}

func (p *peer) setAddr(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.addr != addr {
		p.addr = addr
		if p.conn != nil {
			p.conn.Close()
		}
	}
}

func (p *peer) run() {
	defer p.t.wg.Done()
	backoff := 10 * time.Millisecond
	for {
		select {
		case <-p.t.done:
			return
		default:
		}
		p.mu.Lock()
		addr := p.addr
		p.mu.Unlock()
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			// Messages queued while the peer is unreachable are stale by the
			// time it comes back; Raft will resend what matters.
			p.drain()
			select {
			case <-p.t.done:
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, time.Second)
			continue
		}
		backoff = 10 * time.Millisecond
		if !p.t.track(c) {
			c.Close()
			return
		}
		p.mu.Lock()
		p.conn = c
		p.mu.Unlock()
		err = p.stream(c)
		p.t.untrack(c)
		if err == nil {
			return
		}
	}
}

func (p *peer) drain() {
	for {
		select {
		case <-p.queue:
			p.t.dropped.Add(1)
		default:
			return
		}
	}
}

// stream writes queued messages to c until it fails or the transport
// closes, in which case it returns nil.
func (p *peer) stream(c net.Conn) error {
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	w := bufio.NewWriterSize(c, 64<<10)
	hello := wire.NewWriter(nil)
	hello.Uvarint(uint64(p.t.id))
	if err := frame.Write(w, hello.Bytes()); err != nil {
		return err
	}
	for {
		select {
		case <-p.t.done:
			return nil
		case m := <-p.queue:
			if err := frame.Write(w, wire.EncodeMessage(m)); err != nil {
				return err
			}
			p.t.sent.Add(1)
			// Batch whatever else is queued into the same flush.
			for more := true; more; {
				select {
				case m := <-p.queue:
					if err := frame.Write(w, wire.EncodeMessage(m)); err != nil {
						return err
					}
					p.t.sent.Add(1)
				default:
					more = false
				}
			}
			if err := w.Flush(); err != nil {
				return err
			}
		}
	}
}
