package replica

import (
	"fmt"
	"io"

	"dbplan/storage"
	r "github.com/koleter/rivulet/replication"
)

func (s *engineLog) InstallStream(state r.LogState, reader io.Reader) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.install(state, reader)
}
func (s *engineLog) OpenCheckpoint(c r.Checkpoint) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.openCheckpoint(c)
}
func (s *engineLog) openCheckpoint(c r.Checkpoint) (io.ReadCloser, error) {
	if err := s.available(); err != nil {
		return nil, err
	}
	if !c.Streamed || c.Index != s.head.Checkpoint.Index || c.Epoch != s.head.Checkpoint.Epoch || c.Digest != s.head.Checkpoint.Digest || c.Checksum != s.head.Checkpoint.Checksum || c.Size != s.head.Checkpoint.Size {
		return nil, r.ErrCompacted
	}
	return &checkpointReader{engine: s.engine, prefix: s.generationPrefix(), remaining: c.Size}, nil
}

type checkpointReader struct {
	engine    storage.Engine
	prefix    string
	remaining int64
	index     uint64
	block     []byte
	closed    bool
}

func (rdr *checkpointReader) Read(b []byte) (int, error) {
	if rdr.closed {
		return 0, r.ErrLogClosed
	}
	if len(b) == 0 {
		return 0, nil
	}
	if rdr.remaining == 0 && len(rdr.block) == 0 {
		return 0, io.EOF
	}
	if len(rdr.block) == 0 {
		value, err := rdr.engine.Get([]byte(fmt.Sprintf("%schunk/%016x", rdr.prefix, rdr.index)))
		if err != nil {
			return 0, err
		}
		if value == nil {
			return 0, fmt.Errorf("%w: missing checkpoint chunk", r.ErrCorruptLog)
		}
		if err = decodeLogRecord(value, &rdr.block); err != nil {
			return 0, err
		}
		expected := int64(64 << 10)
		if expected > rdr.remaining {
			expected = rdr.remaining
		}
		if int64(len(rdr.block)) != expected {
			return 0, fmt.Errorf("%w: checkpoint chunk boundary", r.ErrCorruptLog)
		}
		rdr.index++
	}
	n := copy(b, rdr.block)
	rdr.block = rdr.block[n:]
	rdr.remaining -= int64(n)
	return n, nil
}
func (rdr *checkpointReader) Close() error { rdr.closed = true; rdr.block = nil; return nil }

var _ r.StreamLogStore = (*engineLog)(nil)
