// Package tcpwire implements the shared, versioned TCP framing used by the
// replication and topology adapters. It is not an application-facing protocol API.
package tcpwire

import (
	"encoding/binary"
	"fmt"
	"io"
)

const (
	wireVersion           = "RVT1"
	DefaultMaxFrameBytes  = 32 << 20
	DefaultMaxStreamBytes = 1 << 30
	chunkSize             = 64 << 10
)

// Error preserves application error codes across the wire.
type Error struct{ Code, Message string }

func (e *Error) Error() string { return e.Code + ": " + e.Message }

type Request struct {
	Group, Method     string
	Data              []byte
	Upload, Streaming bool
	Size              int64
}

type response struct {
	Data   []byte
	Error  *Error
	Stream bool
	Size   int64
}

// Each frame has a four-byte magic/version and a network-order length. A zero
// length terminates a raw stream; RPC envelopes are always nonempty.
func writeFrame(w io.Writer, b []byte, limit int) error {
	if len(b) > limit {
		return fmt.Errorf("TCP frame exceeds %d bytes", limit)
	}
	var h [8]byte
	copy(h[:4], wireVersion)
	binary.BigEndian.PutUint32(h[4:], uint32(len(b)))
	if err := writeAll(w, h[:]); err != nil {
		return err
	}
	return writeAll(w, b)
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(b) {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func readFrame(r io.Reader, limit int) ([]byte, error) {
	var h [8]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return nil, err
	}
	if string(h[:4]) != wireVersion {
		return nil, fmt.Errorf("unsupported TCP protocol/version")
	}
	n := binary.BigEndian.Uint32(h[4:])
	if uint64(n) > uint64(limit) {
		return nil, fmt.Errorf("TCP frame exceeds %d bytes", limit)
	}
	b := make([]byte, int(n))
	_, err := io.ReadFull(r, b)
	return b, err
}

func writeMessage(w io.Writer, v any, limit int) error {
	b, err := encode(v, limit)
	if err != nil {
		return err
	}
	return writeFrame(w, b, limit)
}

func readMessage(r io.Reader, v any, limit int) error {
	b, err := readFrame(r, limit)
	if err != nil {
		return err
	}
	return Decode(b, v)
}

type chunkReader struct {
	r         io.Reader
	remaining int64
	buffer    []byte
	done      bool
}

func (r *chunkReader) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if r.done {
		return 0, io.EOF
	}
	if len(r.buffer) == 0 {
		block, err := readFrame(r.r, chunkSize)
		if err != nil {
			return 0, err
		}
		if len(block) == 0 {
			if r.remaining != 0 {
				return 0, io.ErrUnexpectedEOF
			}
			r.done = true
			return 0, io.EOF
		}
		if int64(len(block)) > r.remaining {
			return 0, fmt.Errorf("TCP stream exceeds declared size")
		}
		r.remaining -= int64(len(block))
		r.buffer = block
	}
	n := copy(b, r.buffer)
	r.buffer = r.buffer[n:]
	return n, nil
}

func writeStream(w io.Writer, r io.Reader, size int64) error {
	b := make([]byte, chunkSize)
	for size > 0 {
		count := int64(len(b))
		if size < count {
			count = size
		}
		n, err := io.ReadFull(r, b[:count])
		if err != nil {
			return err
		}
		if err = writeFrame(w, b[:n], chunkSize); err != nil {
			return err
		}
		size -= int64(n)
	}
	// Check the declared boundary before sending the terminator. Extra input
	// must never be silently truncated and acknowledged as a successful upload.
	var extra [1]byte
	if n, err := io.ReadFull(r, extra[:]); n != 0 || err != io.EOF {
		if err != nil {
			return err
		}
		return fmt.Errorf("TCP stream exceeds declared size")
	}
	return writeFrame(w, nil, chunkSize)
}
