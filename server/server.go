// Package server runs a replica as a network service: a write-ahead log on
// disk, a TCP transport to its peers, a TCP endpoint for clients and an
// HTTP endpoint for status and membership changes.
//
// All replica state is owned by a single event-loop goroutine, mirroring
// the node model of the simulator: readers push peer messages and client
// requests into a bounded inbox and wake the loop; each iteration takes a
// tick if one is due, handles up to Batch events, runs the replica's
// Process (which persists through the WAL, fsyncing as needed) and hands
// the resulting messages to the transport.
package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/internal/frame"
	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/replica"
	"github.com/sunilsk17/Keel/transport"
	"github.com/sunilsk17/Keel/wal"
)

// Config configures a server.
type Config struct {
	ID  raft.NodeID
	Dir string
	// Peers is the address book: the peer address of every node that is or
	// may become a member, this one included.
	Peers map[raft.NodeID]string
	// Voters is the founding membership. It defaults to every node in
	// Peers. A node not in Voters starts empty and waits to be added.
	Voters []raft.NodeID
	// ClientAddr is where clients connect. HTTPAddr, if set, serves status
	// and membership changes.
	ClientAddr string
	HTTPAddr   string

	Replica    replica.Config
	Discipline replica.Discipline
	InboxCap   int
	Tick       time.Duration
	Batch      int
	// ExecCost is synthetic CPU work spent executing each command, standing
	// in for a state machine more expensive than an in-memory map. The
	// experiments use it to give the real system and the simulator the
	// same capacity.
	ExecCost time.Duration
	// NoSync disables fsync. For tests only.
	NoSync bool
}

// DefaultConfig returns the configuration the simulator's defaults model:
// a 10ms tick, batches of 64 events and an inbox of 4096.
func DefaultConfig(id raft.NodeID) Config {
	return Config{
		ID:       id,
		Replica:  replica.DefaultConfig(id),
		InboxCap: 4096,
		Tick:     10 * time.Millisecond,
		Batch:    64,
	}
}

// Server is a running replica.
type Server struct {
	cfg   Config
	log   *wal.WAL
	rep   *replica.Replica
	tr    *transport.Transport
	cln   net.Listener
	httpd *http.Server
	start time.Time

	mu          sync.Mutex
	inbox       *replica.Inbox
	peerDrops   uint64
	clientDrops uint64
	conns       map[net.Conn]struct{}

	notify  chan struct{}
	admin   chan func()
	tickDue bool
	batch   []replica.Event

	statusMu sync.Mutex
	status   Status

	done    chan struct{}
	stopped chan struct{}
	wg      sync.WaitGroup
	errMu   sync.Mutex
	err     error
}

// Start opens the server's storage, recovers its state and starts serving.
func Start(cfg Config) (*Server, error) {
	if cfg.Tick <= 0 {
		cfg.Tick = 10 * time.Millisecond
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 64
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("server: node %d has no peer address", cfg.ID)
	}
	voters := cfg.Voters
	if len(voters) == 0 {
		for id := range cfg.Peers {
			voters = append(voters, id)
		}
	}
	slices.Sort(voters)
	var boot *raft.PersistentState
	if slices.Contains(voters, cfg.ID) {
		b := raft.Bootstrap(voters)
		boot = &b
	}
	log, err := wal.Open(cfg.Dir, wal.Options{NoSync: cfg.NoSync}, boot)
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg:     cfg,
		log:     log,
		start:   time.Now(),
		inbox:   replica.NewInbox(cfg.Discipline, cfg.InboxCap),
		conns:   make(map[net.Conn]struct{}),
		notify:  make(chan struct{}, 1),
		admin:   make(chan func()),
		done:    make(chan struct{}),
		stopped: make(chan struct{}),
	}
	rcfg := cfg.Replica
	rcfg.ID = cfg.ID
	if cfg.ExecCost > 0 {
		cost := cfg.ExecCost
		prev := rcfg.Hooks.OnApply
		rcfg.Hooks.OnApply = func(e raft.Entry) {
			if e.Type == raft.EntryNormal && len(e.Data) > 0 {
				spin(cost)
			}
			if prev != nil {
				prev(e)
			}
		}
	}
	s.rep, err = replica.New(rcfg, log, log.State())
	if err != nil {
		log.Close()
		return nil, err
	}
	s.tr, err = transport.Listen(cfg.ID, cfg.Peers[cfg.ID], s.deliverPeer)
	if err != nil {
		log.Close()
		return nil, err
	}
	for id, addr := range cfg.Peers {
		if id != cfg.ID {
			s.tr.SetPeer(id, addr)
		}
	}
	s.cln, err = net.Listen("tcp", cfg.ClientAddr)
	if err != nil {
		s.tr.Close()
		log.Close()
		return nil, err
	}
	if cfg.HTTPAddr != "" {
		ln, err := net.Listen("tcp", cfg.HTTPAddr)
		if err != nil {
			s.cln.Close()
			s.tr.Close()
			log.Close()
			return nil, err
		}
		s.httpd = &http.Server{Handler: s.handler(), ReadHeaderTimeout: 5 * time.Second}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.httpd.Serve(ln)
		}()
	}
	s.publishStatus()
	s.wg.Add(2)
	go s.acceptClients()
	go s.loop()
	return s, nil
}

// spin burns CPU for d, as executing an expensive command would.
func spin(d time.Duration) {
	for start := time.Now(); time.Since(start) < d; {
	}
}

// ClientAddr returns the address clients connect to.
func (s *Server) ClientAddr() string { return s.cln.Addr().String() }

// PeerAddr returns the address peers connect to.
func (s *Server) PeerAddr() string { return s.tr.Addr().String() }

// Err returns the error that stopped the server, if any.
func (s *Server) Err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

// Done is closed when the server's event loop has stopped.
func (s *Server) Done() <-chan struct{} { return s.stopped }

// Stop shuts the server down. Everything acknowledged is already durable,
// so stopping is equivalent to crashing.
func (s *Server) Stop() error {
	select {
	case <-s.done:
	default:
		close(s.done)
	}
	s.cln.Close()
	if s.httpd != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		s.httpd.Shutdown(ctx)
		cancel()
	}
	s.tr.Close()
	s.mu.Lock()
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	s.log.Close()
	return s.Err()
}

func (s *Server) now() time.Duration { return time.Since(s.start) }

func (s *Server) wake() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *Server) deliverPeer(m raft.Message) {
	s.mu.Lock()
	ok := s.inbox.Push(replica.Event{Peer: &m})
	if !ok {
		s.peerDrops++
	}
	s.mu.Unlock()
	if ok {
		s.wake()
	}
}

func (s *Server) fail(err error) {
	s.errMu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.errMu.Unlock()
}

// loop is the event loop. It is the only goroutine that touches the
// replica.
func (s *Server) loop() {
	defer s.wg.Done()
	defer close(s.stopped)
	ticker := time.NewTicker(s.cfg.Tick)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-s.notify:
		case <-ticker.C:
			s.tickDue = true
		case fn := <-s.admin:
			fn()
		}
		if err := s.iterate(ticker); err != nil {
			s.fail(err)
			// A replica that cannot persist must not keep running.
			go s.Stop()
			return
		}
	}
}

// iterate runs iterations until there is no work left.
func (s *Server) iterate(ticker *time.Ticker) error {
	for {
		select {
		case <-ticker.C:
			s.tickDue = true
		default:
		}
		if s.tickDue {
			s.tickDue = false
			s.rep.Tick(s.now())
			s.publishStatus()
		}
		s.mu.Lock()
		for len(s.batch) < s.cfg.Batch {
			ev, ok := s.inbox.Pop()
			if !ok {
				break
			}
			s.batch = append(s.batch, ev)
		}
		s.mu.Unlock()
		for _, ev := range s.batch {
			if ev.Peer != nil {
				// Step rejects only malformed messages, which the transport
				// has already filtered out.
				_ = s.rep.Step(*ev.Peer)
			} else {
				s.rep.HandleRequest(*ev.Client, s.now())
			}
		}
		clear(s.batch)
		s.batch = s.batch[:0]
		msgs, err := s.rep.Process(s.now())
		if err != nil {
			return err
		}
		s.tr.Send(msgs)
		s.mu.Lock()
		more := s.inbox.Len() > 0
		s.mu.Unlock()
		if !more && !s.rep.HasReady() {
			return nil
		}
		select {
		case <-s.done:
			return nil
		default:
		}
	}
}

// ---- clients ----

func (s *Server) acceptClients() {
	defer s.wg.Done()
	for {
		c, err := s.cln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		select {
		case <-s.done:
			s.mu.Unlock()
			c.Close()
			return
		default:
		}
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go s.serveClient(c)
	}
}

// replyQueue bounds the responses waiting to be written to one client
// connection; a client that does not read its responses loses them.
const replyQueue = 4096

func (s *Server) serveClient(c net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		c.Close()
	}()
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	out := make(chan []byte, replyQueue)
	closed := make(chan struct{})
	defer close(closed)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		w := bufio.NewWriterSize(c, 32<<10)
		for {
			select {
			case <-closed:
				return
			case b := <-out:
				if frame.Write(w, b) != nil {
					return
				}
				for more := true; more; {
					select {
					case b := <-out:
						if frame.Write(w, b) != nil {
							return
						}
					default:
						more = false
					}
				}
				if w.Flush() != nil {
					return
				}
			}
		}
	}()
	reply := func(resp api.Response) {
		b := resp.Encode()
		select {
		case out <- b:
		case <-closed:
		default:
		}
	}
	r := bufio.NewReaderSize(c, 32<<10)
	var buf []byte
	for {
		var err error
		buf, err = frame.Read(r, buf)
		if err != nil {
			return
		}
		req, err := api.DecodeRequest(buf)
		if err != nil {
			return
		}
		// The request's byte slices alias buf, which the next read reuses.
		req.Command.Value = slices.Clone(req.Command.Value)
		req.Command.Expect = slices.Clone(req.Command.Expect)
		cr := replica.ClientRequest{Req: req, Arrival: s.now(), Reply: reply}
		s.mu.Lock()
		ok := s.inbox.Push(replica.Event{Client: &cr})
		if !ok {
			s.clientDrops++
		}
		s.mu.Unlock()
		if ok {
			s.wake()
		}
	}
}

// ---- membership ----

// ErrNotLeader is returned by membership changes sent to a follower.
var ErrNotLeader = errors.New("server: not the leader")

// ChangeMembership asks this node, which must be the leader, to add or
// remove a voter. The new voter's address must be in the address book.
func (s *Server) ChangeMembership(cc raft.ConfChange) error {
	if cc.Type == raft.ConfChangeAddNode {
		if _, ok := s.cfg.Peers[cc.Node]; !ok {
			return fmt.Errorf("server: node %d has no address", cc.Node)
		}
	}
	errc := make(chan error, 1)
	select {
	case s.admin <- func() {
		if !s.rep.IsLeader() {
			errc <- ErrNotLeader
			return
		}
		errc <- s.rep.ProposeConfChange(cc)
	}:
	case <-s.stopped:
		return errors.New("server: stopped")
	}
	return <-errc
}
