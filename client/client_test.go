package client

import (
	"bufio"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/sunilsk17/Keel/api"
	"github.com/sunilsk17/Keel/internal/frame"
	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/raft"
)

// fakeServer answers each request with whatever handle returns; a nil
// response means no answer.
type fakeServer struct {
	ln     net.Listener
	handle func(api.Request) *api.Response

	mu   sync.Mutex
	seen []api.Request
}

func newFakeServer(t *testing.T, handle func(api.Request) *api.Response) *fakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeServer{ln: ln, handle: handle}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go f.serve(c)
		}
	}()
	return f
}

func (f *fakeServer) serve(c net.Conn) {
	defer c.Close()
	r, w := bufio.NewReader(c), bufio.NewWriter(c)
	var buf []byte
	for {
		var err error
		if buf, err = frame.Read(r, buf); err != nil {
			return
		}
		req, err := api.DecodeRequest(buf)
		if err != nil {
			return
		}
		f.mu.Lock()
		f.seen = append(f.seen, req)
		f.mu.Unlock()
		if resp := f.handle(req); resp != nil {
			resp.ID = req.ID
			if frame.Write(w, resp.Encode()) != nil || w.Flush() != nil {
				return
			}
		}
	}
}

func (f *fakeServer) requests() []api.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]api.Request(nil), f.seen...)
}

func ok(value string) *api.Response {
	return &api.Response{Code: api.CodeOK, Result: kv.Result{Status: kv.StatusOK, Value: []byte(value)}}
}

func testPolicy() RetryPolicy {
	p := Backoff()
	p.AttemptTimeout = 50 * time.Millisecond
	p.Deadline = time.Second
	p.BackoffBase, p.BackoffMax = time.Millisecond, 5*time.Millisecond
	return p
}

func newTestClient(t *testing.T, servers map[raft.NodeID]string, id uint64) *Client {
	t.Helper()
	c, err := New(Config{Servers: servers, ID: id, Policy: testPolicy()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestFollowsLeaderHint(t *testing.T) {
	leader := newFakeServer(t, func(api.Request) *api.Response { return ok("v") })
	follower := newFakeServer(t, func(api.Request) *api.Response {
		return &api.Response{Code: api.CodeNotLeader, Leader: 2}
	})
	// ID 2 makes the client start at node 1, the follower.
	c := newTestClient(t, map[raft.NodeID]string{1: follower.ln.Addr().String(), 2: leader.ln.Addr().String()}, 2)
	v, found, err := c.Get(context.Background(), "k")
	if err != nil || !found || string(v) != "v" {
		t.Fatalf("get = %q, %v, %v", v, found, err)
	}
	if n := len(follower.requests()); n != 1 {
		t.Fatalf("follower saw %d requests, want 1", n)
	}
	// The client now goes to the leader directly.
	if err := c.Put(context.Background(), "k", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if n := len(follower.requests()); n != 1 {
		t.Fatalf("follower saw %d requests after the redirect", n)
	}
}

func TestRetriesKeepSequenceNumber(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	srv := newFakeServer(t, func(req api.Request) *api.Response {
		mu.Lock()
		defer mu.Unlock()
		calls++
		switch calls {
		case 1:
			return nil // time out
		case 2:
			return &api.Response{Code: api.CodeUnavailable}
		}
		return ok("")
	})
	c := newTestClient(t, map[raft.NodeID]string{1: srv.ln.Addr().String()}, 1)
	ctx := context.Background()
	if err := c.Put(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Put(ctx, "b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	reqs := srv.requests()
	if len(reqs) != 4 {
		t.Fatalf("server saw %d requests, want 4", len(reqs))
	}
	for i, want := range []struct {
		seq, ack uint64
		attempt  uint32
	}{{1, 1, 1}, {1, 1, 2}, {1, 1, 3}, {2, 2, 1}} {
		got := reqs[i]
		if got.Command.Seq != want.seq || got.Command.Ack != want.ack || got.Attempt != want.attempt {
			t.Errorf("request %d: seq=%d ack=%d attempt=%d, want %+v", i, got.Command.Seq, got.Command.Ack, got.Attempt, want)
		}
		if got.Command.ClientID != 1 {
			t.Errorf("request %d: client ID %d", i, got.Command.ClientID)
		}
		if got.Budget <= 0 || got.Budget > testPolicy().AttemptTimeout {
			t.Errorf("request %d: budget %v", i, got.Budget)
		}
	}
	if reqs[0].ID == reqs[1].ID {
		t.Error("retries reuse a request ID")
	}
}

func TestGivesUpAtDeadline(t *testing.T) {
	srv := newFakeServer(t, func(api.Request) *api.Response { return nil })
	c := newTestClient(t, map[raft.NodeID]string{1: srv.ln.Addr().String()}, 1)
	start := time.Now()
	err := c.Put(context.Background(), "k", []byte("v"))
	if !errors.Is(err, ErrGaveUp) {
		t.Fatalf("err = %v, want ErrGaveUp", err)
	}
	if d := time.Since(start); d > 2*testPolicy().Deadline {
		t.Fatalf("gave up after %v", d)
	}
}

func TestUnreachableServerIsSkipped(t *testing.T) {
	srv := newFakeServer(t, func(api.Request) *api.Response { return ok("") })
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := dead.Addr().String()
	dead.Close()
	c := newTestClient(t, map[raft.NodeID]string{1: deadAddr, 2: srv.ln.Addr().String()}, 2)
	if err := c.Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
}

func TestOverloadHonorsRetryHint(t *testing.T) {
	var mu sync.Mutex
	var times []time.Time
	srv := newFakeServer(t, func(api.Request) *api.Response {
		mu.Lock()
		defer mu.Unlock()
		times = append(times, time.Now())
		if len(times) == 1 {
			return &api.Response{Code: api.CodeOverloaded, RetryAfter: 80 * time.Millisecond}
		}
		return ok("")
	})
	p := testPolicy()
	p.HonorRetryAfter = true
	c, err := New(Config{Servers: map[raft.NodeID]string{1: srv.ln.Addr().String()}, Policy: p})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if gap := times[1].Sub(times[0]); gap < 80*time.Millisecond {
		t.Fatalf("retried after %v despite an 80ms hint", gap)
	}
}

func TestContextAndClose(t *testing.T) {
	srv := newFakeServer(t, func(api.Request) *api.Response { return nil })
	c := newTestClient(t, map[raft.NodeID]string{1: srv.ln.Addr().String()}, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := c.Put(ctx, "k", []byte("v")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	done := make(chan error)
	go func() { done <- c.Put(context.Background(), "k", []byte("v")) }()
	time.Sleep(10 * time.Millisecond)
	c.Close()
	if err := <-done; !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	if _, _, err := c.Get(context.Background(), "k"); !errors.Is(err, ErrClosed) {
		t.Fatalf("after close: %v", err)
	}
}
