package client

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/internal/frame"
	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/raft"
)

// ErrGaveUp is returned when the retry policy abandoned an operation. A
// write that fails this way may or may not have taken effect.
var ErrGaveUp = errors.New("client: gave up")

// ErrClosed is returned by operations on a closed client.
var ErrClosed = errors.New("client: closed")

// Config configures a Client.
type Config struct {
	// Servers maps each replica to its client address.
	Servers map[raft.NodeID]string
	// ID identifies the client's session. It must be unique among the
	// clients of a cluster; zero picks a random one.
	ID     uint64
	Policy RetryPolicy
	// DialTimeout bounds connection attempts. It defaults to the policy's
	// attempt timeout.
	DialTimeout time.Duration
	// Observe, if set, is called after every attempt.
	Observe func(Attempt)
}

// Attempt describes one attempt at an operation, for Config.Observe.
type Attempt struct {
	Op      kv.Op
	Target  raft.NodeID
	Number  int
	Latency time.Duration
	// Response is nil when the attempt timed out or the connection failed.
	Response *api.Response
}

// Client is a session with a cluster. It is safe for concurrent use; every
// write gets its own sequence number, and the server executes each one at
// most once however often it is retried.
type Client struct {
	cfg  Config
	ids  []raft.NodeID
	stop chan struct{}

	mu       sync.Mutex
	closed   bool
	conns    map[raft.NodeID]*conn
	target   raft.NodeID
	nextReq  uint64
	nextSeq  uint64
	ackFloor uint64
	open     map[uint64]bool
	rng      *mrand.Rand
}

// New returns a client for the cluster described by cfg. Connections are
// made on first use.
func New(cfg Config) (*Client, error) {
	if len(cfg.Servers) == 0 {
		return nil, errors.New("client: no servers")
	}
	if cfg.Policy.AttemptTimeout <= 0 {
		return nil, errors.New("client: policy has no attempt timeout")
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = cfg.Policy.AttemptTimeout
	}
	var seed [16]byte
	rand.Read(seed[:])
	if cfg.ID == 0 {
		cfg.ID = binary.LittleEndian.Uint64(seed[:8]) | 1
	}
	c := &Client{
		cfg:      cfg,
		stop:     make(chan struct{}),
		conns:    make(map[raft.NodeID]*conn),
		nextSeq:  1,
		ackFloor: 1,
		open:     make(map[uint64]bool),
		rng:      mrand.New(mrand.NewPCG(binary.LittleEndian.Uint64(seed[:8]), binary.LittleEndian.Uint64(seed[8:]))),
	}
	for id := range cfg.Servers {
		c.ids = append(c.ids, id)
	}
	slices.Sort(c.ids)
	c.target = c.ids[int(cfg.ID%uint64(len(c.ids)))]
	return c, nil
}

// ID returns the client's session identifier.
func (c *Client) ID() uint64 { return c.cfg.ID }

// Close closes the client's connections. Operations in progress fail.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	close(c.stop)
	conns := c.conns
	c.conns = nil
	c.mu.Unlock()
	for _, cn := range conns {
		cn.close()
	}
	return nil
}

// Get returns the value stored under key. found is false if there is none.
func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	res, err := c.Do(ctx, kv.Command{Op: kv.OpGet, Key: key})
	if err != nil {
		return nil, false, err
	}
	return res.Value, res.Status == kv.StatusOK, nil
}

// Put stores value under key.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.Do(ctx, kv.Command{Op: kv.OpPut, Key: key, Value: value})
	return err
}

// Append appends value to the value stored under key, creating it if needed.
func (c *Client) Append(ctx context.Context, key string, value []byte) error {
	_, err := c.Do(ctx, kv.Command{Op: kv.OpAppend, Key: key, Value: value})
	return err
}

// Delete removes key. existed reports whether it was present.
func (c *Client) Delete(ctx context.Context, key string) (existed bool, err error) {
	res, err := c.Do(ctx, kv.Command{Op: kv.OpDelete, Key: key})
	return res.Status == kv.StatusOK, err
}

// CAS replaces the value under key with value if it currently equals
// expect. On a mismatch it returns the stored value; found is false if the
// key does not exist.
func (c *Client) CAS(ctx context.Context, key string, expect, value []byte) (swapped bool, current []byte, found bool, err error) {
	res, err := c.Do(ctx, kv.Command{Op: kv.OpCAS, Key: key, Expect: expect, Value: value})
	if err != nil {
		return false, nil, false, err
	}
	switch res.Status {
	case kv.StatusOK:
		return true, value, true, nil
	case kv.StatusCASMismatch:
		return false, res.Value, true, nil
	}
	return false, nil, false, nil
}

// Do executes one command, retrying according to the policy until it gets
// an answer, the policy gives up, or ctx is done. The command's ClientID,
// Seq and Ack are filled in by the client.
func (c *Client) Do(ctx context.Context, cmd kv.Command) (kv.Result, error) {
	cmd.ClientID = c.cfg.ID
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return kv.Result{}, ErrClosed
	}
	if cmd.Op.IsWrite() {
		cmd.Seq = c.nextSeq
		c.nextSeq++
		c.open[cmd.Seq] = true
	}
	c.mu.Unlock()
	if cmd.Op.IsWrite() {
		defer func() {
			c.mu.Lock()
			delete(c.open, cmd.Seq)
			c.mu.Unlock()
		}()
	}

	start := time.Now()
	for attempt := 1; ; attempt++ {
		c.mu.Lock()
		target := c.target
		id := c.nextReq + 1
		c.nextReq++
		if cmd.Op.IsWrite() {
			cmd.Ack = c.ack()
		}
		c.mu.Unlock()

		elapsed := time.Since(start)
		budget := c.cfg.Policy.Budget(elapsed)
		if dl, ok := ctx.Deadline(); ok {
			budget = min(budget, time.Until(dl))
		}
		req := api.Request{ID: id, Command: cmd, Budget: budget, Attempt: uint32(attempt)}
		sent := time.Now()
		resp, err := c.attempt(ctx, target, &req, min(c.cfg.Policy.AttemptTimeout, max(budget, time.Millisecond)))
		if c.cfg.Observe != nil {
			c.cfg.Observe(Attempt{Op: cmd.Op, Target: target, Number: attempt, Latency: time.Since(sent), Response: resp})
		}
		if err != nil {
			return kv.Result{}, err
		}
		if resp != nil && resp.Code == api.CodeOK {
			return resp.Result, nil
		}

		c.mu.Lock()
		next := c.cfg.Policy.After(attempt, time.Since(start), resp, c.rng)
		if next.SwitchTarget && c.target == target {
			if resp != nil && resp.Leader != raft.None && resp.Leader != target {
				if _, ok := c.cfg.Servers[resp.Leader]; ok {
					c.target = resp.Leader
				}
			}
			if c.target == target {
				i := slices.Index(c.ids, target)
				c.target = c.ids[(i+1)%len(c.ids)]
			}
		}
		c.mu.Unlock()
		if next.GiveUp {
			return kv.Result{}, ErrGaveUp
		}
		if next.Delay > 0 {
			t := time.NewTimer(next.Delay)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return kv.Result{}, ctx.Err()
			case <-c.stop:
				t.Stop()
				return kv.Result{}, ErrClosed
			}
		}
	}
}

// ack returns the lowest sequence number whose result the client still
// needs. c.mu must be held.
func (c *Client) ack() uint64 {
	for c.ackFloor < c.nextSeq && !c.open[c.ackFloor] {
		c.ackFloor++
	}
	return c.ackFloor
}

// attempt sends req to target and waits up to timeout for the answer. It
// returns a nil response on a timeout or a connection failure, and an error
// only when the operation as a whole must stop.
func (c *Client) attempt(ctx context.Context, target raft.NodeID, req *api.Request, timeout time.Duration) (*api.Response, error) {
	t := time.NewTimer(timeout)
	defer t.Stop()
	cn, err := c.conn(target, timeout)
	if err != nil {
		if errors.Is(err, ErrClosed) {
			return nil, err
		}
		// Treat an unreachable server like a timeout, but do not retry it
		// faster than the timeout would have.
		select {
		case <-t.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.stop:
			return nil, ErrClosed
		}
		return nil, nil
	}
	ch, err := cn.send(req)
	if err != nil {
		c.drop(target, cn)
		return nil, nil
	}
	select {
	case resp, ok := <-ch:
		if !ok {
			c.drop(target, cn)
			return nil, nil
		}
		return &resp, nil
	case <-t.C:
		cn.forget(req.ID)
		return nil, nil
	case <-ctx.Done():
		cn.forget(req.ID)
		return nil, ctx.Err()
	case <-c.stop:
		return nil, ErrClosed
	}
}

func (c *Client) conn(id raft.NodeID, timeout time.Duration) (*conn, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	if cn := c.conns[id]; cn != nil {
		c.mu.Unlock()
		return cn, nil
	}
	c.mu.Unlock()

	nc, err := net.DialTimeout("tcp", c.cfg.Servers[id], min(timeout, c.cfg.DialTimeout))
	if err != nil {
		return nil, err
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	cn := newConn(nc)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		cn.close()
		return nil, ErrClosed
	}
	if prev := c.conns[id]; prev != nil {
		// Another goroutine connected first.
		cn.close()
		return prev, nil
	}
	c.conns[id] = cn
	return cn, nil
}

// drop forgets a broken connection so the next attempt redials.
func (c *Client) drop(id raft.NodeID, cn *conn) {
	c.mu.Lock()
	if c.conns != nil && c.conns[id] == cn {
		delete(c.conns, id)
	}
	c.mu.Unlock()
	cn.close()
}

// conn is one multiplexed connection to a server. Responses are matched to
// requests by ID.
type conn struct {
	nc net.Conn

	wmu sync.Mutex
	w   *bufio.Writer

	mu      sync.Mutex
	pending map[uint64]chan api.Response
	err     error
}

func newConn(nc net.Conn) *conn {
	cn := &conn{nc: nc, w: bufio.NewWriter(nc), pending: make(map[uint64]chan api.Response)}
	go cn.readLoop()
	return cn
}

// send writes req and returns the channel its response will arrive on. The
// channel is closed if the connection fails first.
func (cn *conn) send(req *api.Request) (<-chan api.Response, error) {
	ch := make(chan api.Response, 1)
	cn.mu.Lock()
	if cn.err != nil {
		cn.mu.Unlock()
		return nil, cn.err
	}
	cn.pending[req.ID] = ch
	cn.mu.Unlock()

	cn.wmu.Lock()
	err := frame.Write(cn.w, req.Encode())
	if err == nil {
		err = cn.w.Flush()
	}
	cn.wmu.Unlock()
	if err != nil {
		cn.fail(err)
		return nil, err
	}
	return ch, nil
}

func (cn *conn) forget(id uint64) {
	cn.mu.Lock()
	delete(cn.pending, id)
	cn.mu.Unlock()
}

func (cn *conn) readLoop() {
	r := bufio.NewReader(cn.nc)
	var buf []byte
	for {
		var err error
		buf, err = frame.Read(r, buf)
		if err != nil {
			cn.fail(err)
			return
		}
		resp, err := api.DecodeResponse(buf)
		if err != nil {
			cn.fail(fmt.Errorf("client: bad response: %w", err))
			return
		}
		resp.Result.Value = slices.Clone(resp.Result.Value)
		cn.mu.Lock()
		ch := cn.pending[resp.ID]
		delete(cn.pending, resp.ID)
		cn.mu.Unlock()
		if ch != nil {
			ch <- resp
		}
	}
}

// fail marks the connection broken and wakes every waiting attempt.
func (cn *conn) fail(err error) {
	cn.mu.Lock()
	if cn.err == nil {
		cn.err = err
		for id, ch := range cn.pending {
			close(ch)
			delete(cn.pending, id)
		}
	}
	cn.mu.Unlock()
	cn.nc.Close()
}

func (cn *conn) close() { cn.fail(ErrClosed) }
