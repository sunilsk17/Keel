// Package api defines the client protocol: the requests a client sends to a
// replica and the responses it gets back. The same types are used by the TCP
// server, the Go client library and the simulator's client models.
package api

import (
	"fmt"
	"time"

	"github.com/sunilsk17/Keel/kv"
	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/wire"
)

// Request is one attempt at a client operation. Retries of the same
// operation reuse ClientID and Seq and carry a higher Attempt.
type Request struct {
	// ID matches responses to requests on a multiplexed connection. It is
	// unique per attempt.
	ID      uint64
	Command kv.Command
	// Budget is the time the client is still willing to wait for this
	// attempt, measured when the request is sent. The server converts it
	// into a local deadline on arrival, so client and server clocks need not
	// agree. Zero means no deadline.
	Budget  time.Duration
	Attempt uint32
}

// Code classifies a response.
type Code uint8

const (
	// CodeOK: the command executed; Result holds its outcome.
	CodeOK Code = iota + 1
	// CodeNotLeader: the replica is not the leader. Leader is a hint, or zero
	// if unknown.
	CodeNotLeader
	// CodeOverloaded: the leader refused the request without doing any work
	// on it. The client should wait at least RetryAfter before retrying.
	CodeOverloaded
	// CodeUnavailable: the request was accepted but its fate is unknown
	// (for example, leadership changed before it committed). Retrying with
	// the same sequence number is safe.
	CodeUnavailable
)

func (c Code) String() string {
	switch c {
	case CodeOK:
		return "ok"
	case CodeNotLeader:
		return "not-leader"
	case CodeOverloaded:
		return "overloaded"
	case CodeUnavailable:
		return "unavailable"
	}
	return fmt.Sprintf("Code(%d)", uint8(c))
}

// Response answers one Request attempt.
type Response struct {
	ID         uint64
	Code       Code
	Result     kv.Result
	Leader     raft.NodeID
	RetryAfter time.Duration
}

// Encode returns the wire form of r.
func (r *Request) Encode() []byte {
	w := wire.NewWriter(make([]byte, 0, 32))
	w.Uvarint(r.ID)
	w.Blob(r.Command.Encode())
	w.Uvarint(uint64(max(r.Budget, 0) / time.Microsecond))
	w.Uvarint(uint64(r.Attempt))
	return w.Bytes()
}

// DecodeRequest parses a request.
func DecodeRequest(b []byte) (Request, error) {
	rd := wire.NewReader(b)
	req := Request{ID: rd.Uvarint()}
	cmdBytes := rd.Blob()
	req.Budget = time.Duration(rd.Uvarint()) * time.Microsecond
	req.Attempt = uint32(rd.Uvarint())
	if err := rd.Done(); err != nil {
		return Request{}, err
	}
	cmd, err := kv.DecodeCommand(cmdBytes)
	if err != nil {
		return Request{}, err
	}
	req.Command = cmd
	return req, nil
}

// Encode returns the wire form of r.
func (r *Response) Encode() []byte {
	w := wire.NewWriter(make([]byte, 0, 16+len(r.Result.Value)))
	w.Uvarint(r.ID)
	w.Byte(byte(r.Code))
	w.Byte(byte(r.Result.Status))
	w.Blob(r.Result.Value)
	w.Uvarint(uint64(r.Leader))
	w.Uvarint(uint64(max(r.RetryAfter, 0) / time.Microsecond))
	return w.Bytes()
}

// DecodeResponse parses a response.
func DecodeResponse(b []byte) (Response, error) {
	rd := wire.NewReader(b)
	resp := Response{
		ID:   rd.Uvarint(),
		Code: Code(rd.Byte()),
		Result: kv.Result{
			Status: kv.Status(rd.Byte()),
			Value:  rd.Blob(),
		},
		Leader:     raft.NodeID(rd.Uvarint()),
		RetryAfter: time.Duration(rd.Uvarint()) * time.Microsecond,
	}
	if err := rd.Done(); err != nil {
		return Response{}, err
	}
	if resp.Code < CodeOK || resp.Code > CodeUnavailable {
		return Response{}, fmt.Errorf("api: unknown response code %d", resp.Code)
	}
	return resp, nil
}
