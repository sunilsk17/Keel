// Package frame reads and writes length-prefixed frames on a stream.
package frame

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
)

// MaxSize bounds a frame so that a corrupt or hostile length prefix cannot
// trigger a huge allocation.
const MaxSize = 64 << 20

// Write writes one frame: a 4-byte little-endian length and the payload.
func Write(w *bufio.Writer, payload []byte) error {
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// Read reads one frame into buf, growing it if needed, and returns the
// payload. The payload aliases buf.
func Read(r *bufio.Reader, buf []byte) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.LittleEndian.Uint32(hdr[:])
	if n > MaxSize {
		return nil, fmt.Errorf("frame: size %d exceeds limit", n)
	}
	if cap(buf) < int(n) {
		buf = make([]byte, n)
	}
	buf = buf[:n]
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}
