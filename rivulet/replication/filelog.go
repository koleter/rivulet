package replication

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// FileLogOptions configures an append-only single-file log.
type FileLogOptions struct {
	Path string // exclusively owned by one process; not a configuration file
}

// fileLogBackend is the append-only file backing a journal: records are
// length-prefixed and SHA-256 checksummed.
type fileLogBackend struct {
	file *os.File
	path string
}

// recordHeader is the on-disk prefix of every record: length, its complement,
// and a SHA-256 checksum.
const recordHeader = 8 + sha256.Size

// maxLogRecord bounds one record's payload size.
const maxLogRecord = 256 << 20

// A record has a length and its complement, a SHA-256 checksum, and JSON data.
// A physically incomplete final record is an unacknowledged torn tail and is
// removed on open. Complete records with bad checksums are NEVER discarded.
func encodeRecord(b []byte) ([]byte, error) {
	if len(b) > maxLogRecord {
		return nil, fmt.Errorf("log record too large")
	}
	out := make([]byte, recordHeader+len(b))
	binary.BigEndian.PutUint32(out, uint32(len(b)))
	binary.BigEndian.PutUint32(out[4:], ^uint32(len(b)))
	sum := sha256.Sum256(b)
	copy(out[8:], sum[:])
	copy(out[recordHeader:], b)
	return out, nil
}

// OpenFileLog opens (creating if necessary) a single-file log and replays it
// into a fresh journal.
func OpenFileLog(o FileLogOptions) (LogStore, error) {
	if o.Path == "" {
		return nil, fmt.Errorf("log path required")
	}
	if err := os.MkdirAll(filepath.Dir(o.Path), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(o.Path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	backend := &fileLogBackend{file: f, path: o.Path}
	j := &journal{backend: backend}
	if err = replayFile(f, &j.state); err == nil {
		err = syncDirectory(filepath.Dir(o.Path))
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return j, nil
}

// replayFile replays records into state, truncating a physically torn tail but
// failing on complete-but-corrupt records.
func replayFile(f *os.File, state *LogState) error {
	var offset int64
	for {
		header := make([]byte, recordHeader)
		_, err := io.ReadFull(f, header)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			if err = f.Truncate(offset); err != nil {
				return err
			}
			if _, err = f.Seek(offset, io.SeekStart); err != nil {
				return err
			}
			return f.Sync()
		}
		if err != nil {
			return err
		}
		size := binary.BigEndian.Uint32(header)
		if size == 0 || size > maxLogRecord || binary.BigEndian.Uint32(header[4:]) != ^size {
			return fmt.Errorf("%w: record header at %d", ErrCorruptLog, offset)
		}
		data := make([]byte, int(size))
		if _, err = io.ReadFull(f, data); err == io.EOF || err == io.ErrUnexpectedEOF {
			if err = f.Truncate(offset); err != nil {
				return err
			}
			if _, err = f.Seek(offset, io.SeekStart); err != nil {
				return err
			}
			return f.Sync()
		} else if err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		if !bytes.Equal(sum[:], header[8:]) {
			return fmt.Errorf("%w: record checksum at %d", ErrCorruptLog, offset)
		}
		var op logOperation
		if err = json.Unmarshal(data, &op); err != nil {
			return fmt.Errorf("%w: %v", ErrCorruptLog, err)
		}
		if err = op.validate(*state); err != nil {
			return fmt.Errorf("%w: %v", ErrCorruptLog, err)
		}
		op.apply(state)
		offset += int64(recordHeader) + int64(size)
	}
}

// append encodes and writes one record to the file.
func (b *fileLogBackend) append(data []byte) error {
	record, err := encodeRecord(data)
	if err != nil {
		return err
	}
	n, err := b.file.Write(record)
	if err == nil && n != len(record) {
		err = io.ErrShortWrite
	}
	return err
}

// sync flushes the file to stable storage.
func (b *fileLogBackend) sync() error { return b.file.Sync() }

// persistent reports that the backend is durable.
func (b *fileLogBackend) persistent() bool { return true }

// close closes the underlying file.
func (b *fileLogBackend) close() error { return b.file.Close() }

// replace atomically publishes data as the whole file via fsync and rename,
// then reopens it for appending.
func (b *fileLogBackend) replace(data []byte) error {
	record, err := encodeRecord(data)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(b.path), ".replication-log-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if n, e := f.Write(record); e != nil {
		return e
	} else if n != len(record) {
		return io.ErrShortWrite
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), b.path); err != nil {
		return err
	}
	if err = syncDirectory(filepath.Dir(b.path)); err != nil {
		return err
	}
	next, err := os.OpenFile(b.path, os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	err = b.file.Close()
	b.file = next
	return err
}

// syncDirectory fsyncs a directory so file creation and renames survive a
// crash.
func syncDirectory(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
