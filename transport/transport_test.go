package transport

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sunilsk17/Keel/raft"
)

type inbox struct {
	mu   sync.Mutex
	msgs []raft.Message
}

func (in *inbox) deliver(m raft.Message) {
	in.mu.Lock()
	in.msgs = append(in.msgs, m)
	in.mu.Unlock()
}

func (in *inbox) len() int {
	in.mu.Lock()
	defer in.mu.Unlock()
	return len(in.msgs)
}

// received returns a copy of the messages delivered so far.
func (in *inbox) received() []raft.Message {
	in.mu.Lock()
	defer in.mu.Unlock()
	return slices.Clone(in.msgs)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSendAndReceiveInOrder(t *testing.T) {
	var in1, in2 inbox
	t1, err := Listen(1, "127.0.0.1:0", in1.deliver)
	if err != nil {
		t.Fatal(err)
	}
	defer t1.Close()
	t2, err := Listen(2, "127.0.0.1:0", in2.deliver)
	if err != nil {
		t.Fatal(err)
	}
	defer t2.Close()
	t1.SetPeer(2, t2.Addr().String())
	const n = 2000
	for i := range n {
		t1.Send([]raft.Message{{Type: raft.MsgApp, From: 1, To: 2, Index: uint64(i),
			Entries: []raft.Entry{{Term: 1, Index: uint64(i), Data: []byte(fmt.Sprint(i))}}}})
		if i%100 == 0 {
			time.Sleep(time.Millisecond) // stay below the queue bound
		}
	}
	waitFor(t, func() bool { return in2.len() == n })
	for i, m := range in2.received() {
		if m.Index != uint64(i) || string(m.Entries[0].Data) != fmt.Sprint(i) {
			t.Fatalf("message %d: %+v", i, m)
		}
	}
	if st := t1.Stats(); st.Sent != n || st.Dropped != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestReconnectsAfterPeerRestart(t *testing.T) {
	var in2 inbox
	t1, _ := Listen(1, "127.0.0.1:0", func(raft.Message) {})
	defer t1.Close()
	t2, _ := Listen(2, "127.0.0.1:0", in2.deliver)
	addr := t2.Addr().String()
	t1.SetPeer(2, addr)
	send := func() { t1.Send([]raft.Message{{Type: raft.MsgHeartbeat, From: 1, To: 2}}) }
	send()
	waitFor(t, func() bool { return in2.len() == 1 })
	t2.Close()
	var in3 inbox
	var t3 *Transport
	waitFor(t, func() bool {
		var err error
		t3, err = Listen(2, addr, in3.deliver)
		return err == nil
	})
	defer t3.Close()
	waitFor(t, func() bool {
		send()
		return in3.len() > 0
	})
}

func TestUnknownPeerAndFullQueueDrop(t *testing.T) {
	t1, _ := Listen(1, "127.0.0.1:0", func(raft.Message) {})
	defer t1.Close()
	t1.Send([]raft.Message{{Type: raft.MsgHeartbeat, From: 1, To: 9}})
	if t1.Stats().Dropped != 1 {
		t.Fatal("message to unknown peer not counted as dropped")
	}
	// A peer that never answers: the queue fills and further sends drop
	// instead of blocking.
	t1.SetPeer(3, "127.0.0.1:1")
	for range QueueSize + 100 {
		t1.Send([]raft.Message{{Type: raft.MsgHeartbeat, From: 1, To: 3}})
	}
	if t1.Stats().Dropped < 100 {
		t.Fatalf("dropped %d", t1.Stats().Dropped)
	}
}

func TestRejectsMisaddressedMessages(t *testing.T) {
	var in2 inbox
	t1, _ := Listen(1, "127.0.0.1:0", func(raft.Message) {})
	defer t1.Close()
	t2, _ := Listen(2, "127.0.0.1:0", in2.deliver)
	defer t2.Close()
	t1.SetPeer(2, t2.Addr().String())
	// A message claiming another sender closes the connection.
	t1.Send([]raft.Message{{Type: raft.MsgHeartbeat, From: 7, To: 2}})
	t1.Send([]raft.Message{{Type: raft.MsgHeartbeat, From: 1, To: 2}})
	waitFor(t, func() bool {
		t1.Send([]raft.Message{{Type: raft.MsgHeartbeat, From: 1, To: 2}})
		return in2.len() > 0
	})
	for _, m := range in2.received() {
		if m.From != 1 {
			t.Fatalf("delivered forged message %+v", m)
		}
	}
}
