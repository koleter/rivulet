package replica

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"sync"

	"dbplan/storage"
	r "github.com/koleter/rivulet/replication"
)

// Each install writes a fresh generation in bounded batches, then publishes a
// single atomic manifest. Crashes before publication leave the previous log
// intact. Garbage collection never touches the active generation.
type engineManifest struct {
	Generation string
	Head       r.LogHead // Checkpoint.State is stored separately, not on every commit.
}

type engineLog struct {
	mu           sync.Mutex
	engine       storage.Engine
	scan         storage.RangeScanner
	prefix       string
	legacyPrefix string
	manifest     engineManifest
	head         r.LogHead
	failed       error
	closed       bool
}

func openEngineLog(engine storage.Engine, shard string) (r.LogStore, error) {
	scan, ok := engine.(storage.RangeScanner)
	if !ok {
		manifest, err := engine.Get([]byte("replica-log/v4/" + hex.EncodeToString([]byte(shard)) + "/manifest"))
		if err != nil {
			return nil, err
		}
		if manifest != nil {
			return nil, fmt.Errorf("v4 replication log requires storage.RangeScanner")
		}
		return openLegacyEngineLog(engine, shard)
	}
	s := &engineLog{engine: engine, scan: scan, prefix: "replica-log/v4/" + hex.EncodeToString([]byte(shard)) + "/", legacyPrefix: "replica-log/v3/" + hex.EncodeToString([]byte(shard)) + "/"}
	b, err := engine.Get([]byte(s.prefix + "manifest"))
	if err != nil {
		return nil, err
	}
	if b == nil {
		if err = s.importV3(shard); err != nil {
			return nil, err
		}
	} else {
		if err = decodeLogRecord(b, &s.manifest); err != nil {
			return nil, fmt.Errorf("%w: %v", r.ErrCorruptLog, err)
		}
		g, err := hex.DecodeString(s.manifest.Generation)
		if err != nil || len(g) != 16 {
			return nil, fmt.Errorf("%w: invalid log generation", r.ErrCorruptLog)
		}
		s.head = s.manifest.Head
		if s.head.Checkpoint.State != nil {
			return nil, fmt.Errorf("%w: inline manifest checkpoint", r.ErrCorruptLog)
		}
		if s.head.Checkpoint.Index > 0 {
			b, err = engine.Get([]byte(s.generationPrefix() + "checkpoint"))
			if err != nil {
				return nil, err
			}
			var c r.Checkpoint
			if b == nil {
				return nil, fmt.Errorf("%w: missing checkpoint", r.ErrCorruptLog)
			}
			if err = decodeLogRecord(b, &c); err != nil {
				return nil, fmt.Errorf("%w: %v", r.ErrCorruptLog, err)
			}
			d := s.head.Checkpoint
			if c.Index != d.Index || c.Epoch != d.Epoch || c.Digest != d.Digest || c.Checksum != d.Checksum || c.Streamed != d.Streamed || c.Size != d.Size {
				return nil, fmt.Errorf("%w: checkpoint manifest mismatch", r.ErrCorruptLog)
			}
			s.head.Checkpoint = c
		}
		if err = r.ValidateLogHead(s.head); err != nil {
			return nil, err
		}
	}
	if err = s.collect(); err != nil {
		return nil, err
	}
	return s, nil
}

func newGeneration() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func prefixEnd(prefix []byte) []byte {
	out := bytes.Clone(prefix)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 255 {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

func (s *engineLog) generationPrefix() string {
	return s.prefix + "data/" + s.manifest.Generation + "/"
}
func (s *engineLog) entryKey(index uint64) []byte {
	b := append([]byte(s.generationPrefix()+"entry/"), make([]byte, 8)...)
	binary.BigEndian.PutUint64(b[len(b)-8:], index)
	return b
}
func (s *engineLog) available() error {
	if s.closed {
		return r.ErrLogClosed
	}
	return s.failed
}
func (s *engineLog) write(updates []storage.Update) error {
	if err := s.available(); err != nil {
		return err
	}
	s.failed = s.engine.Write(updates)
	return s.failed
}
func (s *engineLog) manifestUpdate(h r.LogHead) (storage.Update, error) {
	m := engineManifest{Generation: s.manifest.Generation, Head: h}
	m.Head.Checkpoint.State = nil
	b, err := encodeLogRecord(m)
	return storage.Update{Key: []byte(s.prefix + "manifest"), Value: b}, err
}

// Old readers must fail explicitly rather than reopen stale v3/v2 evidence.
func (s *engineLog) legacyGuard() storage.Update {
	return storage.Update{Key: []byte(s.legacyPrefix + "metadata"), Value: []byte("engine log v4 requires an upgraded reader")}
}
func (s *engineLog) Head() (r.LogHead, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h := s.head
	h.Checkpoint.State = bytes.Clone(h.Checkpoint.State)
	return h, s.available()
}
func (s *engineLog) read(first, end uint64) ([]r.Entry, error) {
	if err := s.available(); err != nil {
		return nil, err
	}
	if first <= s.head.Checkpoint.Index {
		return nil, r.ErrCompacted
	}
	if end < first || end > s.head.LastIndex+1 {
		return nil, fmt.Errorf("invalid log range")
	}
	var out []r.Entry
	for index := first; index < end; index++ {
		b, err := s.engine.Get(s.entryKey(index))
		if err != nil {
			return nil, err
		}
		if b == nil {
			return nil, fmt.Errorf("%w: missing entry %d", r.ErrCorruptLog, index)
		}
		var e r.Entry
		if err = decodeLogRecord(b, &e); err != nil {
			return nil, fmt.Errorf("%w: %v", r.ErrCorruptLog, err)
		}
		if e.LSN != index {
			return nil, fmt.Errorf("%w: log entry key mismatch", r.ErrCorruptLog)
		}
		out = append(out, e)
	}
	return out, nil
}
func (s *engineLog) Read(first, end uint64) ([]r.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.read(first, end)
}
func (s *engineLog) Load() (r.LogState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := s.read(s.head.Checkpoint.Index+1, s.head.LastIndex+1)
	c := s.head.Checkpoint
	c.State = bytes.Clone(c.State)
	if c.Streamed {
		reader, e := s.openCheckpoint(c)
		if e != nil {
			return r.LogState{}, e
		}
		c.State, e = io.ReadAll(reader)
		_ = reader.Close()
		if e != nil {
			return r.LogState{}, e
		}
		c.Streamed = false
		c.Size = 0
	}
	return r.LogState{Metadata: s.head.Metadata, Checkpoint: c, Entries: entries}, err
}
func (s *engineLog) Append(entries []r.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.available(); err != nil {
		return err
	}
	if err := r.ValidateLogAppend(s.head, entries); err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	h := s.head
	e := entries[len(entries)-1]
	h.LastIndex, h.LastEpoch, h.LastDigest = e.LSN, e.Epoch, e.Digest
	var updates []storage.Update
	for _, e := range entries {
		b, err := encodeLogRecord(e)
		if err != nil {
			return err
		}
		updates = append(updates, storage.Update{Key: s.entryKey(e.LSN), Value: b})
	}
	m, err := s.manifestUpdate(h)
	if err != nil {
		return err
	}
	updates = append(updates, m)
	if err = s.write(updates); err != nil {
		return err
	}
	s.head = h
	return nil
}
func (s *engineLog) SaveMetadata(m r.LogMetadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.available(); err != nil {
		return err
	}
	if err := r.ValidateLogMetadata(s.head, m); err != nil {
		return err
	}
	h := s.head
	h.Metadata = m
	u, err := s.manifestUpdate(h)
	if err != nil {
		return err
	}
	updates := []storage.Update{u}
	if s.head.Metadata.ID == "" {
		updates = append(updates, s.legacyGuard())
	}
	if err = s.write(updates); err != nil {
		return err
	}
	s.head = h
	return nil
}
func (s *engineLog) TruncateSuffix(last uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.available(); err != nil {
		return err
	}
	if last < s.head.Metadata.Commit || last < s.head.Checkpoint.Index || last > s.head.LastIndex {
		return fmt.Errorf("cannot truncate committed or absent entries")
	}
	h := s.head
	h.LastIndex, h.LastEpoch, h.LastDigest = last, h.Checkpoint.Epoch, h.Checkpoint.Digest
	if last > h.Checkpoint.Index {
		es, err := s.read(last, last+1)
		if err != nil {
			return err
		}
		h.LastEpoch, h.LastDigest = es[0].Epoch, es[0].Digest
	}
	u, err := s.manifestUpdate(h)
	if err != nil {
		return err
	}
	if err = s.write([]storage.Update{u}); err != nil {
		return err
	}
	s.head = h
	// Hidden suffix keys are safe after a crash and overwritten on later append.
	return nil
}
func (s *engineLog) install(state r.LogState, reader io.Reader) (err error) {
	if state.Checkpoint.Streamed && reader == nil {
		return fmt.Errorf("streamed checkpoint requires a reader")
	}
	if err := s.available(); err != nil {
		return err
	}
	if err := r.ValidateLogState(state); err != nil {
		return err
	}
	g, err := newGeneration()
	if err != nil {
		return err
	}
	old := s.manifest
	s.manifest.Generation = g
	published := false
	defer func() {
		if !published {
			s.manifest = old
		}
		if err != nil {
			s.failed = err
		}
	}()
	checkpoint, err := encodeLogRecord(state.Checkpoint)
	if err != nil {
		return err
	}
	if err = s.write([]storage.Update{{Key: []byte(s.generationPrefix() + "checkpoint"), Value: checkpoint}}); err != nil {
		return err
	}
	if state.Checkpoint.Streamed {
		h := sha256.New()
		remaining := state.Checkpoint.Size
		for index := uint64(0); remaining > 0; index++ {
			size := int64(64 << 10)
			if size > remaining {
				size = remaining
			}
			b := make([]byte, int(size))
			if _, err = io.ReadFull(reader, b); err != nil {
				return err
			}
			_, _ = h.Write(b)
			value, e := encodeLogRecord(b)
			if e != nil {
				return e
			}
			if err = s.write([]storage.Update{{Key: []byte(fmt.Sprintf("%schunk/%016x", s.generationPrefix(), index)), Value: value}}); err != nil {
				return err
			}
			remaining -= size
		}
		var extra [1]byte
		n, e := reader.Read(extra[:])
		if n != 0 || e != io.EOF {
			return fmt.Errorf("invalid checkpoint stream boundary")
		}
		if hex.EncodeToString(h.Sum(nil)) != state.Checkpoint.Checksum {
			return fmt.Errorf("%w: checkpoint stream hash", r.ErrCorruptLog)
		}
	}
	for first := 0; first < len(state.Entries); {
		end := first + 64
		if end > len(state.Entries) {
			end = len(state.Entries)
		}
		var updates []storage.Update
		for _, e := range state.Entries[first:end] {
			b, err := encodeLogRecord(e)
			if err != nil {
				return err
			}
			updates = append(updates, storage.Update{Key: s.entryKey(e.LSN), Value: b})
		}
		if err = s.write(updates); err != nil {
			return err
		}
		first = end
	}
	h := r.LogHead{Metadata: state.Metadata, Checkpoint: state.Checkpoint, LastIndex: state.Checkpoint.Index, LastEpoch: state.Checkpoint.Epoch, LastDigest: state.Checkpoint.Digest}
	if len(state.Entries) > 0 {
		e := state.Entries[len(state.Entries)-1]
		h.LastIndex, h.LastEpoch, h.LastDigest = e.LSN, e.Epoch, e.Digest
	}
	u, err := s.manifestUpdate(h)
	if err != nil {
		return err
	}
	if err = s.write([]storage.Update{u, s.legacyGuard()}); err != nil {
		return err
	}
	h.Checkpoint.State = bytes.Clone(h.Checkpoint.State)
	s.head = h
	s.manifest.Head = h
	s.manifest.Head.Checkpoint.State = nil
	published = true
	return s.collect()
}
func (s *engineLog) Install(state r.LogState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.install(state, nil)
}
func (s *engineLog) Sync() error      { s.mu.Lock(); defer s.mu.Unlock(); return s.available() }
func (s *engineLog) Persistent() bool { return s.engine.Persistent() }
func (s *engineLog) Close() error     { s.mu.Lock(); defer s.mu.Unlock(); s.closed = true; return nil }

func (s *engineLog) collect() error {
	prefix := []byte(s.prefix + "data/")
	active := []byte(s.generationPrefix())
	for _, bounds := range [][2][]byte{{prefix, active}, {prefixEnd(active), prefixEnd(prefix)}} {
		if err := s.deleteRange(bounds[0], bounds[1]); err != nil {
			return err
		}
	}
	if s.head.Metadata.ID != "" {
		oldEntries := []byte(s.legacyPrefix + "entry/")
		if err := s.deleteRange(oldEntries, prefixEnd(oldEntries)); err != nil {
			return err
		}
		if err := s.write([]storage.Update{{Key: []byte(s.legacyPrefix + "checkpoint"), Delete: true}}); err != nil {
			return err
		}
	}
	return nil
}

func (s *engineLog) deleteRange(start, end []byte) error {
	if deleter, ok := s.engine.(storage.RangeDeleter); ok {
		if err := deleter.DeleteRange(start, end); err != nil {
			s.failed = err
			return err
		}
		return nil
	}
	for {
		pairs, err := s.scan.ScanRange(start, end, 64)
		if err != nil {
			return err
		}
		if len(pairs) == 0 {
			return nil
		}
		var updates []storage.Update
		for _, p := range pairs {
			updates = append(updates, storage.Update{Key: p.Key, Delete: true})
		}
		if len(updates) > 0 {
			if err = s.write(updates); err != nil {
				return err
			}
		}
		start = append(bytes.Clone(pairs[len(pairs)-1].Key), 0)
	}
}

// v3 migration validates and copies one bounded page at a time. Publication is
// delayed until the entire old chain and its commit/checkpoint are verified.
func (s *engineLog) importV3(shard string) error {
	legacy := "replica-log/v3/" + hex.EncodeToString([]byte(shard)) + "/"
	b, err := s.engine.Get([]byte(legacy + "metadata"))
	if err != nil {
		return err
	}
	g, err := newGeneration()
	if err != nil {
		return err
	}
	s.manifest.Generation = g
	if b == nil {
		pairs, err := s.scan.ScanRange([]byte(legacy), prefixEnd([]byte(legacy)), 1)
		if err != nil {
			return err
		}
		if len(pairs) > 0 {
			return fmt.Errorf("%w: v3 metadata missing", r.ErrCorruptLog)
		}
		return nil
	}
	var h r.LogHead
	if err = decodeLogRecord(b, &h.Metadata); err != nil {
		return fmt.Errorf("%w: %v", r.ErrCorruptLog, err)
	}
	b, err = s.engine.Get([]byte(legacy + "checkpoint"))
	if err != nil {
		return err
	}
	if b != nil {
		if err = decodeLogRecord(b, &h.Checkpoint); err != nil {
			return fmt.Errorf("%w: %v", r.ErrCorruptLog, err)
		}
	}
	h.LastIndex, h.LastEpoch, h.LastDigest = h.Checkpoint.Index, h.Checkpoint.Epoch, h.Checkpoint.Digest
	prefix := []byte(legacy + "entry/")
	start, end := prefix, prefixEnd(prefix)
	for {
		pairs, err := s.scan.ScanRange(start, end, 64)
		if err != nil {
			return err
		}
		if len(pairs) == 0 {
			break
		}
		var updates []storage.Update
		for _, p := range pairs {
			var e r.Entry
			if err = decodeLogRecord(p.Value, &e); err != nil {
				return fmt.Errorf("%w: %v", r.ErrCorruptLog, err)
			}
			key := append(bytes.Clone(prefix), make([]byte, 8)...)
			binary.BigEndian.PutUint64(key[len(key)-8:], e.LSN)
			if !bytes.Equal(key, p.Key) {
				return fmt.Errorf("%w: v3 entry key mismatch", r.ErrCorruptLog)
			}
			if err = r.ValidateLogAppend(h, []r.Entry{e}); err != nil {
				return err
			}
			h.LastIndex, h.LastEpoch, h.LastDigest = e.LSN, e.Epoch, e.Digest
			updates = append(updates, storage.Update{Key: s.entryKey(e.LSN), Value: p.Value})
		}
		if err = s.write(updates); err != nil {
			return err
		}
		start = append(bytes.Clone(pairs[len(pairs)-1].Key), 0)
	}
	if err = r.ValidateLogHead(h); err != nil {
		return err
	}
	checkpoint, err := encodeLogRecord(h.Checkpoint)
	if err != nil {
		return err
	}
	u, err := s.manifestUpdate(h)
	if err != nil {
		return err
	}
	if err = s.write([]storage.Update{{Key: []byte(s.generationPrefix() + "checkpoint"), Value: checkpoint}, u, s.legacyGuard()}); err != nil {
		return err
	}
	s.head = h
	return nil
}

var _ r.IndexedLogStore = (*engineLog)(nil)
