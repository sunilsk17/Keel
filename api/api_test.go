package api

import (
	"reflect"
	"testing"
	"time"

	"github.com/sunilsk17/Keel/kv"
)

func TestRequestRoundTrip(t *testing.T) {
	req := Request{
		ID:      42,
		Command: kv.Command{ClientID: 1, Seq: 2, Ack: 1, Op: kv.OpPut, Key: "k", Value: []byte("v")},
		Budget:  1500 * time.Microsecond,
		Attempt: 3,
	}
	got, err := DecodeRequest(req.Encode())
	if err != nil || !reflect.DeepEqual(got, req) {
		t.Fatalf("got %+v err=%v", got, err)
	}
}

func TestResponseRoundTrip(t *testing.T) {
	resp := Response{ID: 7, Code: CodeOverloaded, Leader: 3, RetryAfter: 20 * time.Millisecond,
		Result: kv.Result{Status: kv.StatusOK, Value: []byte("x")}}
	got, err := DecodeResponse(resp.Encode())
	if err != nil || !reflect.DeepEqual(got, resp) {
		t.Fatalf("got %+v err=%v", got, err)
	}
	if _, err := DecodeResponse([]byte{1, 99, 0, 0, 0, 0}); err == nil {
		t.Fatal("unknown code accepted")
	}
}
