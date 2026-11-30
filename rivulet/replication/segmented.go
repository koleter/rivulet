package replication

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// SegmentedLogOptions uses an exclusively owned directory. SegmentBytes is a
// soft target (default 16 MiB); one entry can occupy a segment by itself.
type SegmentedLogOptions struct {
	Path         string
	SegmentBytes int64
}

// logSegment describes one segment's entry range and its on-disk sizes.
type logSegment struct {
	Name        string
	First, Last uint64
	Bytes       int64
}

// segmentManifest is the checksummed recovery boundary naming the live
// checkpoint and segments.
type segmentManifest struct {
	Version        int
	Head           LogHead // checkpoint payload is in CheckpointFile
	CheckpointFile string
	Segments       []logSegment
}

// segmentedLog is a directory-backed LogStore that keeps only segment
// descriptors in memory; entries are read through per-segment offset indexes.
type segmentedLog struct {
	mu             sync.Mutex
	options        SegmentedLogOptions
	head           LogHead
	segments       []logSegment
	checkpointFile string
	data, index    *os.File
	failed         error
	closed         bool
	needsCollect   bool
}

// OpenSegmentedLog stores entry offsets on disk, retaining only segment
// descriptors in memory. A checksummed manifest is the recovery boundary.
// Sync orders data/index fsync before atomic manifest publication. Unpublished
// files/tails are never inferred to be committed after a crash.
func OpenSegmentedLog(o SegmentedLogOptions) (LogStore, error) {
	if o.Path == "" {
		return nil, fmt.Errorf("segmented log directory required")
	}
	if o.SegmentBytes <= 0 {
		o.SegmentBytes = 16 << 20
	}
	if err := os.MkdirAll(o.Path, 0700); err != nil {
		return nil, err
	}
	s := &segmentedLog{options: o}
	b, err := readSegmentFile(filepath.Join(o.Path, "MANIFEST"))
	if os.IsNotExist(err) {
		if err = s.collect(); err != nil {
			return nil, err
		}
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	var m segmentManifest
	if err = decodeSegmentRecord(b, &m); err != nil {
		return nil, err
	}
	if m.Version != 1 || m.Head.Checkpoint.State != nil {
		return nil, fmt.Errorf("%w: segment manifest version/state", ErrCorruptLog)
	}
	s.head, s.segments, s.checkpointFile = m.Head, m.Segments, m.CheckpointFile
	if m.Head.Checkpoint.Index > 0 {
		if !validSegmentName(m.CheckpointFile, "checkpoint-") {
			return nil, fmt.Errorf("%w: checkpoint path", ErrCorruptLog)
		}
		if m.Head.Checkpoint.Streamed {
			info, e := os.Stat(filepath.Join(o.Path, m.CheckpointFile))
			if e != nil || info.Size() != m.Head.Checkpoint.Size {
				return nil, fmt.Errorf("%w: streamed checkpoint file", ErrCorruptLog)
			}
		} else {
			b, err = readSegmentFile(filepath.Join(o.Path, m.CheckpointFile))
			if err != nil {
				return nil, fmt.Errorf("%w: checkpoint: %v", ErrCorruptLog, err)
			}
			var c Checkpoint
			if err = decodeSegmentRecord(b, &c); err != nil {
				return nil, err
			}
			d := m.Head.Checkpoint
			if c.Index != d.Index || c.Epoch != d.Epoch || c.Digest != d.Digest || c.Checksum != d.Checksum {
				return nil, fmt.Errorf("%w: checkpoint descriptor", ErrCorruptLog)
			}
			s.head.Checkpoint = c
		}
	} else if m.CheckpointFile != "" {
		return nil, fmt.Errorf("%w: unexpected checkpoint file", ErrCorruptLog)
	}
	if err = ValidateLogHead(s.head); err != nil {
		return nil, err
	}
	next := s.head.Checkpoint.Index + 1
	for _, segment := range s.segments {
		if !validSegmentName(segment.Name, "segment-") || segment.First != next || segment.Last < segment.First || segment.Last > s.head.LastIndex || segment.Last-segment.First >= uint64(^uint64(0)>>1)/8 || segment.Bytes <= 0 {
			return nil, fmt.Errorf("%w: segment boundaries", ErrCorruptLog)
		}
		for _, file := range []struct {
			name string
			size int64
		}{{segment.Name, segment.Bytes}, {segment.Name + ".idx", int64(segment.Last-segment.First+1) * 8}} {
			info, err := os.Stat(filepath.Join(o.Path, file.name))
			if err != nil || info.Size() < file.size {
				return nil, fmt.Errorf("%w: missing/truncated segment %s", ErrCorruptLog, file.name)
			}
			// Only physical bytes outside the durable manifest are discarded.
			if info.Size() > file.size {
				f, err := os.OpenFile(filepath.Join(o.Path, file.name), os.O_RDWR, 0600)
				if err != nil {
					return nil, err
				}
				err = f.Truncate(file.size)
				if err == nil {
					err = f.Sync()
				}
				_ = f.Close()
				if err != nil {
					return nil, err
				}
			}
		}
		next = segment.Last + 1
	}
	if next != s.head.LastIndex+1 {
		return nil, fmt.Errorf("%w: incomplete segment set", ErrCorruptLog)
	}
	// Open a fresh segment on the next append. Existing segments may contain an
	// unpublished physical tail, so they are immutable after reopening.
	if err = s.collect(); err != nil {
		return nil, err
	}
	return s, nil
}

// validSegmentName checks a prefix plus 16-byte hex name.
func validSegmentName(name, prefix string) bool {
	if !strings.HasPrefix(name, prefix) {
		return false
	}
	b, err := hex.DecodeString(strings.TrimPrefix(name, prefix))
	return err == nil && len(b) == 16
}

// readSegmentFile reads one bounded, checksummed record file.
func readSegmentFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() < recordHeader || info.Size() > maxLogRecord+recordHeader {
		return nil, fmt.Errorf("%w: oversized/short record file", ErrCorruptLog)
	}
	return io.ReadAll(io.LimitReader(f, maxLogRecord+recordHeader+1))
}

// randomSegmentName generates a collision-resistant prefixed name.
func randomSegmentName(prefix string) (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return prefix + hex.EncodeToString(b[:]), nil
}

// decodeSegmentRecord verifies a record's framing and checksum, then decodes
// its JSON payload into target.
func decodeSegmentRecord(b []byte, target any) error {
	if len(b) < recordHeader {
		return fmt.Errorf("%w: short record", ErrCorruptLog)
	}
	size := binary.BigEndian.Uint32(b)
	if size == 0 || size > maxLogRecord || binary.BigEndian.Uint32(b[4:]) != ^size || uint64(len(b)) != uint64(recordHeader)+uint64(size) {
		return fmt.Errorf("%w: record boundary", ErrCorruptLog)
	}
	sum := sha256.Sum256(b[recordHeader:])
	if !bytes.Equal(sum[:], b[8:recordHeader]) {
		return fmt.Errorf("%w: record checksum", ErrCorruptLog)
	}
	if err := json.Unmarshal(b[recordHeader:], target); err != nil {
		return fmt.Errorf("%w: %v", ErrCorruptLog, err)
	}
	return nil
}

// segmentRecord encodes v as one checksummed record.
func segmentRecord(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return encodeRecord(b)
}

// available reports whether the log is open and healthy.
func (s *segmentedLog) available() error {
	if s.closed {
		return ErrLogClosed
	}
	if s.failed != nil {
		return fmt.Errorf("log requires reopen: %w", s.failed)
	}
	return nil
}

// Head returns the current log head, cloning the checkpoint state.
func (s *segmentedLog) Head() (LogHead, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h := s.head
	h.Checkpoint.State = bytes.Clone(h.Checkpoint.State)
	return h, s.available()
}

// Read returns entries [first, end).
func (s *segmentedLog) Read(first, end uint64) ([]Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.read(first, end)
}

// read is the locked entry reader spanning the relevant segments.
func (s *segmentedLog) read(first, end uint64) ([]Entry, error) {
	if err := s.available(); err != nil {
		return nil, err
	}
	if first <= s.head.Checkpoint.Index {
		return nil, ErrCompacted
	}
	if end < first || end > s.head.LastIndex+1 {
		return nil, fmt.Errorf("invalid log range")
	}
	var out []Entry
	for first < end {
		at := sort.Search(len(s.segments), func(i int) bool { return s.segments[i].Last >= first })
		if at == len(s.segments) || s.segments[at].First > first {
			return nil, ErrCorruptLog
		}
		segment := s.segments[at]
		boundary := end
		if boundary > segment.Last+1 {
			boundary = segment.Last + 1
		}
		entries, err := s.readSegment(segment, first, boundary)
		if err != nil {
			return nil, err
		}
		out = append(out, entries...)
		first = boundary
	}
	return out, nil
}

// readSegment reads entries [first, end) from one segment's data and index
// files.
func (s *segmentedLog) readSegment(segment logSegment, first, end uint64) ([]Entry, error) {
	data, err := os.Open(filepath.Join(s.options.Path, segment.Name))
	if err != nil {
		return nil, err
	}
	defer data.Close()
	index, err := os.Open(filepath.Join(s.options.Path, segment.Name+".idx"))
	if err != nil {
		return nil, err
	}
	defer index.Close()
	var out []Entry
	for lsn := first; lsn < end; lsn++ {
		var offset [8]byte
		if _, err = index.ReadAt(offset[:], int64(lsn-segment.First)*8); err != nil {
			return nil, fmt.Errorf("%w: index: %v", ErrCorruptLog, err)
		}
		position := binary.BigEndian.Uint64(offset[:])
		if segment.Bytes < recordHeader || position > uint64(segment.Bytes-recordHeader) {
			return nil, fmt.Errorf("%w: segment offset", ErrCorruptLog)
		}
		header := make([]byte, recordHeader)
		if _, err = data.ReadAt(header, int64(position)); err != nil {
			return nil, fmt.Errorf("%w: entry header", ErrCorruptLog)
		}
		size := binary.BigEndian.Uint32(header)
		if size == 0 || size > maxLogRecord || binary.BigEndian.Uint32(header[4:]) != ^size || uint64(recordHeader)+uint64(size) > uint64(segment.Bytes)-position {
			return nil, fmt.Errorf("%w: segment record size", ErrCorruptLog)
		}
		b := make([]byte, recordHeader+int(size))
		copy(b, header)
		if _, err = data.ReadAt(b[recordHeader:], int64(position)+recordHeader); err != nil {
			return nil, fmt.Errorf("%w: entry body", ErrCorruptLog)
		}
		var e Entry
		if err = decodeSegmentRecord(b, &e); err != nil {
			return nil, err
		}
		if e.LSN != lsn || e.Digest != entryDigest(e) {
			return nil, fmt.Errorf("%w: segment entry identity", ErrCorruptLog)
		}
		out = append(out, e)
	}
	return out, nil
}

// Load materializes the whole log state, including the checkpoint payload.
func (s *segmentedLog) Load() (LogState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	es, err := s.read(s.head.Checkpoint.Index+1, s.head.LastIndex+1)
	c := s.head.Checkpoint
	c.State = bytes.Clone(c.State)
	if c.Streamed {
		reader, e := s.openCheckpoint(c)
		if e != nil {
			return LogState{}, e
		}
		c.State, e = io.ReadAll(reader)
		_ = reader.Close()
		if e != nil {
			return LogState{}, e
		}
		if StateChecksum(c.State) != c.Checksum {
			return LogState{}, ErrCorruptLog
		}
		c.Streamed = false
		c.Size = 0
	}
	return LogState{Metadata: s.head.Metadata, Checkpoint: c, Entries: es}, err
}

// closeActive closes the active segment's data and index files.
func (s *segmentedLog) closeActive() error {
	var err error
	if s.data != nil {
		err = s.data.Close()
		s.data = nil
	}
	if s.index != nil {
		e := s.index.Close()
		if err == nil {
			err = e
		}
		s.index = nil
	}
	return err
}

// startSegment creates a fresh segment beginning at first.
func (s *segmentedLog) startSegment(first uint64) error {
	if err := s.closeActive(); err != nil {
		return err
	}
	name, err := randomSegmentName("segment-")
	if err != nil {
		return err
	}
	s.data, err = os.OpenFile(filepath.Join(s.options.Path, name), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	s.index, err = os.OpenFile(filepath.Join(s.options.Path, name+".idx"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		_ = s.closeActive()
		return err
	}
	s.segments = append(s.segments, logSegment{Name: name, First: first, Last: first - 1})
	return nil
}

// writeFull writes b entirely or fails with io.ErrShortWrite.
func writeFull(f *os.File, b []byte) error {
	n, err := f.Write(b)
	if err == nil && n != len(b) {
		return io.ErrShortWrite
	}
	return err
}

// append validates and writes entries, rolling to a new segment when the soft
// size target is exceeded.
func (s *segmentedLog) append(entries []Entry) (err error) {
	if err = s.available(); err != nil {
		return err
	}
	if err = ValidateLogAppend(s.head, entries); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			s.failed = err
		}
	}()
	for _, e := range entries {
		b, err := segmentRecord(e)
		if err != nil {
			return err
		}
		if s.data == nil || (s.segments[len(s.segments)-1].Bytes > 0 && s.segments[len(s.segments)-1].Bytes+int64(len(b)) > s.options.SegmentBytes) {
			// A closed segment must cross its barrier before its descriptor can be
			// published, even when Append rolls more than once before Sync.
			if s.data != nil {
				if err = s.data.Sync(); err != nil {
					return err
				}
				if err = s.index.Sync(); err != nil {
					return err
				}
			}
			if err = s.startSegment(e.LSN); err != nil {
				return err
			}
		}
		segment := &s.segments[len(s.segments)-1]
		var offset [8]byte
		binary.BigEndian.PutUint64(offset[:], uint64(segment.Bytes))
		if err = writeFull(s.data, b); err != nil {
			return err
		}
		if err = writeFull(s.index, offset[:]); err != nil {
			return err
		}
		segment.Last = e.LSN
		segment.Bytes += int64(len(b))
		s.head.LastIndex, s.head.LastEpoch, s.head.LastDigest = e.LSN, e.Epoch, e.Digest
	}
	return nil
}

// Append writes entries after the current tail.
func (s *segmentedLog) Append(entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.append(entries)
}

// SaveMetadata replaces the metadata after validation.
func (s *segmentedLog) SaveMetadata(m LogMetadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.available(); err != nil {
		return err
	}
	if err := ValidateLogMetadata(s.head, m); err != nil {
		return err
	}
	s.head.Metadata = m
	return nil
}

// atomicLogFile publishes b as name through fsync and rename.
func atomicLogFile(dir, name string, b []byte) error {
	f, err := os.CreateTemp(dir, ".publish-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err = writeFull(f, b); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	return syncDirectory(dir)
}

// sync is the durability barrier: data/index fsync, then atomic manifest
// publication, then deferred collection.
func (s *segmentedLog) sync() (err error) {
	if err = s.available(); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			s.failed = err
		}
	}()
	if s.data != nil {
		if err = s.data.Sync(); err != nil {
			return err
		}
		if err = s.index.Sync(); err != nil {
			return err
		}
	}
	if err = validateLogHead(s.head, false); err != nil {
		return err
	}
	m := segmentManifest{Version: 1, Head: s.head, CheckpointFile: s.checkpointFile, Segments: s.segments}
	m.Head.Checkpoint.State = nil
	b, err := segmentRecord(m)
	if err != nil {
		return err
	}
	// Persist new segment directory entries BEFORE the manifest can name them.
	if err = syncDirectory(s.options.Path); err != nil {
		return err
	}
	if err = atomicLogFile(s.options.Path, "MANIFEST", b); err != nil {
		return err
	}
	if s.needsCollect {
		if err = s.collect(); err != nil {
			return err
		}
		s.needsCollect = false
	}
	return nil
}

// Sync is the locked durability barrier.
func (s *segmentedLog) Sync() error { s.mu.Lock(); defer s.mu.Unlock(); return s.sync() }

// TruncateSuffix drops entries after last, closing the active segment and
// trimming any segment that straddles the boundary.
func (s *segmentedLog) TruncateSuffix(last uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.available(); err != nil {
		return err
	}
	if last < s.head.Metadata.Commit || last < s.head.Checkpoint.Index || last > s.head.LastIndex {
		return fmt.Errorf("cannot truncate committed or absent entries")
	}
	epoch, digest := s.head.Checkpoint.Epoch, s.head.Checkpoint.Digest
	if last > s.head.Checkpoint.Index {
		es, err := s.read(last, last+1)
		if err != nil {
			return err
		}
		epoch, digest = es[0].Epoch, es[0].Digest
	}
	if s.data != nil {
		if err := s.data.Sync(); err != nil {
			s.failed = err
			return err
		}
		if err := s.index.Sync(); err != nil {
			s.failed = err
			return err
		}
	}
	if err := s.closeActive(); err != nil {
		s.failed = err
		return err
	}
	keep := 0
	for i := range s.segments {
		if s.segments[i].First > last {
			break
		}
		if s.segments[i].Last > last {
			s.segments[i].Last = last
		}
		keep++
	}
	s.segments = s.segments[:keep]
	if last < s.head.LastIndex {
		s.needsCollect = true
	}
	s.head.LastIndex, s.head.LastEpoch, s.head.LastDigest = last, epoch, digest
	return nil
}

// Install atomically replaces the whole log with state.
func (s *segmentedLog) Install(state LogState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.install(state, nil)
}

// InstallStream is Install with a streamed checkpoint payload.
func (s *segmentedLog) InstallStream(state LogState, reader io.Reader) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.install(state, reader)
}

// install builds a complete replacement log (checkpoint, then entries) in new
// files and swaps it in after it syncs successfully.
func (s *segmentedLog) install(state LogState, reader io.Reader) (err error) {
	if state.Checkpoint.Streamed && reader == nil {
		return fmt.Errorf("checkpoint stream required")
	}
	if err = s.available(); err != nil {
		return err
	}
	if err = ValidateLogState(state); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			s.failed = err
		}
	}()
	if err = s.closeActive(); err != nil {
		return err
	}
	next := &segmentedLog{options: s.options, head: LogHead{Metadata: state.Metadata, Checkpoint: state.Checkpoint, LastIndex: state.Checkpoint.Index, LastEpoch: state.Checkpoint.Epoch, LastDigest: state.Checkpoint.Digest}}
	defer next.closeActive()
	if state.Checkpoint.Index > 0 {
		next.checkpointFile, err = randomSegmentName("checkpoint-")
		if err != nil {
			return err
		}
		if state.Checkpoint.Streamed {
			f, e := os.CreateTemp(s.options.Path, ".publish-*")
			if e != nil {
				return e
			}
			defer os.Remove(f.Name())
			defer f.Close()
			hash := sha256.New()
			count, e := io.Copy(io.MultiWriter(f, hash), io.LimitReader(reader, state.Checkpoint.Size+1))
			if e != nil {
				return e
			}
			if count != state.Checkpoint.Size || hex.EncodeToString(hash.Sum(nil)) != state.Checkpoint.Checksum {
				return fmt.Errorf("%w: checkpoint stream", ErrCorruptLog)
			}
			if err = f.Sync(); err != nil {
				return err
			}
			if err = os.Rename(f.Name(), filepath.Join(s.options.Path, next.checkpointFile)); err != nil {
				return err
			}
			if err = syncDirectory(s.options.Path); err != nil {
				return err
			}
		} else {
			b, e := segmentRecord(state.Checkpoint)
			if e != nil {
				return e
			}
			if err = atomicLogFile(s.options.Path, next.checkpointFile, b); err != nil {
				return err
			}
		}
	}
	if err = next.append(state.Entries); err != nil {
		return err
	}
	if err = next.sync(); err != nil {
		return err
	}
	s.head, s.segments, s.checkpointFile = next.head, next.segments, next.checkpointFile
	s.head.Checkpoint.State = bytes.Clone(s.head.Checkpoint.State)
	return s.collect()
}

// collect deletes orphaned segment/checkpoint files and syncs the directory.
func (s *segmentedLog) collect() error {
	live := map[string]bool{}
	if s.checkpointFile != "" {
		live[s.checkpointFile] = true
	}
	for _, seg := range s.segments {
		live[seg.Name] = true
		live[seg.Name+".idx"] = true
	}
	dir, err := os.Open(s.options.Path)
	if err != nil {
		return err
	}
	defer dir.Close()
	for {
		names, err := dir.Readdirnames(64)
		if err != nil && err != io.EOF {
			return err
		}
		for _, name := range names {
			base := strings.TrimSuffix(name, ".idx")
			owned := validSegmentName(base, "segment-") || validSegmentName(name, "checkpoint-") || strings.HasPrefix(name, ".publish-")
			if owned && !live[name] {
				if err := os.Remove(filepath.Join(s.options.Path, name)); err != nil && !os.IsNotExist(err) {
					return err
				}
			}
		}
		if err == io.EOF {
			return syncDirectory(s.options.Path)
		}
	}
}

// Persistent reports that the log is durable.
func (s *segmentedLog) Persistent() bool { return true }

// Close closes the active segment files; later operations fail.
func (s *segmentedLog) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.closeActive()
}

var _ IndexedLogStore = (*segmentedLog)(nil)

// OpenCheckpoint opens the checkpoint payload matching c.
func (s *segmentedLog) OpenCheckpoint(c Checkpoint) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.openCheckpoint(c)
}

// openCheckpoint verifies c matches the installed checkpoint and opens its
// payload file.
func (s *segmentedLog) openCheckpoint(c Checkpoint) (io.ReadCloser, error) {
	if err := s.available(); err != nil {
		return nil, err
	}
	if !c.Streamed || c.Index != s.head.Checkpoint.Index || c.Epoch != s.head.Checkpoint.Epoch || c.Digest != s.head.Checkpoint.Digest || c.Checksum != s.head.Checkpoint.Checksum || c.Size != s.head.Checkpoint.Size {
		return nil, ErrCompacted
	}
	return os.Open(filepath.Join(s.options.Path, s.checkpointFile))
}

var _ StreamLogStore = (*segmentedLog)(nil)
