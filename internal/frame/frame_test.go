package frame

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	var b bytes.Buffer
	w := bufio.NewWriter(&b)
	for _, p := range [][]byte{{}, []byte("a"), bytes.Repeat([]byte("x"), 70000)} {
		if err := Write(w, p); err != nil {
			t.Fatal(err)
		}
	}
	w.Flush()
	r := bufio.NewReader(&b)
	var buf []byte
	for _, want := range []int{0, 1, 70000} {
		got, err := Read(r, buf)
		if err != nil || len(got) != want {
			t.Fatalf("len %d err %v, want %d", len(got), err, want)
		}
		buf = got
	}
	if _, err := Read(r, buf); err != io.EOF {
		t.Fatalf("got %v at end, want EOF", err)
	}
}

func TestOversizedFrameRejected(t *testing.T) {
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], MaxSize+1)
	if _, err := Read(bufio.NewReader(bytes.NewReader(hdr[:])), nil); err == nil {
		t.Fatal("oversized frame accepted")
	}
}
