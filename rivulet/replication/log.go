package replication

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/koleter/rivulet"
	"sync"
)

// Sentinel errors for log corruption, compaction, and closure.
var (
	ErrCorruptLog = errors.New("corrupt replication log")
	ErrCompacted  = errors.New("replication log compacted")
	ErrLogClosed  = errors.New("replication log closed")
)

// LogMetadata is recovery evidence, including the durable commit decision.
type LogMetadata struct {
	Maintenance                                                             MaintenanceState
	ID, Group                                                               string
	Epoch                                                                   uint64
	TransferTarget, TransferDigest                                          string `json:",omitempty"`
	TransferEpoch, TransferIndex                                            uint64 `json:",omitempty"`
	ConsensusConfig, VotedFor                                               string `json:",omitempty"`
	Role                                                                    rivulet.Role
	Commit                                                                  uint64
	RejoinID                                                                string `json:",omitempty"`
	RejoinCommit                                                            uint64 `json:",omitempty"`
	RejoinDigest                                                            string `json:",omitempty"`
	PendingConfiguration, ConfigurationID, ConfigurationDigest, RetentionID string `json:",omitempty"`
	RetentionFloor                                                          uint64 `json:",omitempty"`
	RestoredArchive                                                         string `json:",omitempty"`
}

// Checkpoint contains ALL application state at Index, including prepared
// transactions, locks, decisions and idempotency results owned by that machine.
type Checkpoint struct {
	Index, Epoch     uint64
	Digest, Checksum string
	State            []byte
	Streamed         bool  `json:",omitempty"`
	Size             int64 `json:",omitempty"`
}

// LogState is the complete durable log: metadata, checkpoint, and the
// contiguous suffix after the checkpoint.
type LogState struct {
	Metadata   LogMetadata
	Checkpoint Checkpoint
	Entries    []Entry // contiguous entries AFTER Checkpoint.Index
}

// LogStore has one owner. Append and SaveMetadata stage records; Sync is the
// durability barrier. Install atomically replaces the checkpoint AND suffix and
// crosses the barrier before returning. Failed writes require reopen/recovery.
// Read uses [first, end); reads at/before the checkpoint return ErrCompacted.
// Node takes ownership on successful New and closes the store in Close.
type LogStore interface {
	Load() (LogState, error)
	Read(first, end uint64) ([]Entry, error)
	Append([]Entry) error
	SaveMetadata(LogMetadata) error
	TruncateSuffix(last uint64) error
	Sync() error
	Install(LogState) error
	Persistent() bool
	Close() error
}

// StateChecksum returns the hex SHA-256 of a state payload.
func StateChecksum(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// ValidateLogState is also available to third-party storage adapters.
func ValidateLogState(s LogState) error {
	if err := ValidateLogHead(headOf(s)); err != nil {
		return err
	}
	return validateEntries(s.Entries, s.Checkpoint.Index, s.Checkpoint.Digest, s.Metadata.Epoch)
}

// validateEntries checks that entries continue the hash chain at index with
// previous digest within the given epoch.
func validateEntries(entries []Entry, index uint64, previous string, epoch uint64) error {
	for _, e := range entries {
		index++
		if ((e.Noop && len(e.Data) != 0) || (e.TransferTarget != "" && !e.Noop)) || e.LSN != index || e.Epoch == 0 || e.Epoch > epoch || e.Previous != previous || e.Digest != entryDigest(e) {
			return fmt.Errorf("%w: entry at %d", ErrCorruptLog, index)
		}
		previous = e.Digest
	}
	return nil
}

// cloneEntries deep-copies entries, cloning their data buffers.
func cloneEntries(entries []Entry) []Entry {
	copy := append([]Entry(nil), entries...)
	for i := range copy {
		copy[i].Data = bytes.Clone(copy[i].Data)
	}
	return copy
}

// cloneLog deep-copies a log state, including checkpoint and entry payloads.
func cloneLog(s LogState) LogState {
	s.Checkpoint.State = bytes.Clone(s.Checkpoint.State)
	s.Entries = cloneEntries(s.Entries)
	return s
}

// logOperation is one journal record: a metadata update, an append, a suffix
// truncation, or a full reset.
type logOperation struct {
	Version  int
	Metadata *LogMetadata `json:",omitempty"`
	Entries  []Entry      `json:",omitempty"`
	Truncate *uint64      `json:",omitempty"`
	Reset    *LogState    `json:",omitempty"`
}

// Validate before mutating: a rejected operation never partially changes state.
func (o logOperation) validate(s LogState) error {
	if o.Version != 1 {
		return fmt.Errorf("unsupported log record version %d", o.Version)
	}
	if o.Reset != nil {
		return ValidateLogState(*o.Reset)
	}
	last := s.Checkpoint.Index + uint64(len(s.Entries))
	if o.Metadata != nil {
		if err := ValidateLogMetadata(headOf(s), *o.Metadata); err != nil {
			return err
		}
	}
	if o.Truncate != nil && (*o.Truncate < s.Metadata.Commit || *o.Truncate < s.Checkpoint.Index || *o.Truncate > last) {
		return fmt.Errorf("cannot truncate committed or absent entries")
	}
	previous := s.Checkpoint.Digest
	if len(s.Entries) != 0 {
		previous = s.Entries[len(s.Entries)-1].Digest
	}
	return ValidateLogAppend(LogHead{Metadata: s.Metadata, LastIndex: last, LastDigest: previous}, o.Entries)
}

// apply mutates the state per a previously validated operation.
func (o logOperation) apply(s *LogState) {
	if o.Reset != nil {
		*s = cloneLog(*o.Reset)
		return
	}
	if o.Metadata != nil {
		s.Metadata = *o.Metadata
	}
	if o.Truncate != nil {
		s.Entries = s.Entries[:*o.Truncate-s.Checkpoint.Index]
	}
	s.Entries = append(s.Entries, cloneEntries(o.Entries)...)
}

// logBackend is the physical storage beneath a journal.
type logBackend interface {
	append([]byte) error
	sync() error
	replace([]byte) error
	close() error
	persistent() bool
}

// journal is the in-memory LogStore implementation over a logBackend; each
// record is validated before it mutates the in-memory state.
type journal struct {
	mu      sync.Mutex
	state   LogState
	backend logBackend
	failed  error
	closed  bool
}

// memoryLogBackend discards all writes; it backs volatile logs.
type memoryLogBackend struct{}

func (memoryLogBackend) append([]byte) error  { return nil }
func (memoryLogBackend) sync() error          { return nil }
func (memoryLogBackend) replace([]byte) error { return nil }
func (memoryLogBackend) close() error         { return nil }
func (memoryLogBackend) persistent() bool     { return false }

// NewMemoryLog returns a non-persistent in-memory log.
func NewMemoryLog() LogStore { return &journal{backend: memoryLogBackend{}} }

// available reports whether the journal is open and healthy.
func (j *journal) available() error {
	if j.closed {
		return ErrLogClosed
	}
	if j.failed != nil {
		return fmt.Errorf("log requires reopen: %w", j.failed)
	}
	return nil
}

// Load returns a deep copy of the complete log state.
func (j *journal) Load() (LogState, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return cloneLog(j.state), j.available()
}

// Read returns entries [first, end); reads at/before the checkpoint return
// ErrCompacted.
func (j *journal) Read(first, end uint64) ([]Entry, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.available(); err != nil {
		return nil, err
	}
	base := j.state.Checkpoint.Index
	if first <= base {
		return nil, ErrCompacted
	}
	if end < first || end > base+uint64(len(j.state.Entries))+1 {
		return nil, fmt.Errorf("invalid log range")
	}
	return cloneEntries(j.state.Entries[first-base-1 : end-base-1]), nil
}

// write validates, encodes, and persists one operation, then applies it to
// the in-memory state.
func (j *journal) write(o logOperation) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	o.Version = 1
	if err := j.available(); err != nil {
		return err
	}
	if err := o.validate(j.state); err != nil {
		return err
	}
	b, err := json.Marshal(o)
	if err != nil {
		return err
	}
	if o.Reset != nil {
		err = j.backend.replace(b)
	} else {
		err = j.backend.append(b)
	}
	if err != nil {
		j.failed = err
		return err
	}
	o.apply(&j.state)
	return nil
}

// Append writes entries after the current tail.
func (j *journal) Append(e []Entry) error { return j.write(logOperation{Entries: e}) }

// SaveMetadata replaces the metadata.
func (j *journal) SaveMetadata(m LogMetadata) error { return j.write(logOperation{Metadata: &m}) }

// TruncateSuffix drops entries after last.
func (j *journal) TruncateSuffix(last uint64) error { return j.write(logOperation{Truncate: &last}) }

// Install atomically replaces the complete log state; streamed checkpoints are
// unsupported here.
func (j *journal) Install(s LogState) error {
	if s.Checkpoint.Streamed {
		return fmt.Errorf("streamed checkpoint unsupported by legacy journal")
	}
	return j.write(logOperation{Reset: &s})
}

// Persistent reports whether the backend is durable.
func (j *journal) Persistent() bool { return j.backend.persistent() }

// Sync is the durability barrier for previously staged records.
func (j *journal) Sync() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.available(); err != nil {
		return err
	}
	j.failed = j.backend.sync()
	return j.failed
}

// Close closes the journal; all later operations fail with ErrLogClosed.
func (j *journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	return j.backend.close()
}

// recoveryRoleChange reports whether a same-epoch role change is a legal
// recovery transition (switch maintenance or rejoin activation).
func recoveryRoleChange(old, next LogMetadata) bool {
	if next.Role == rivulet.Maintenance {
		return next.Maintenance.ID != "" && (old.Role != rivulet.Maintenance || old.Maintenance == next.Maintenance)
	}
	if old.Role == rivulet.Maintenance {
		return next.Role == old.Maintenance.Role && next.Epoch == old.Maintenance.Epoch && next.Maintenance == (MaintenanceState{})
	}
	if next.Role == rivulet.Recovering {
		return next.RejoinID != ""
	}
	return old.Role == rivulet.Recovering && next.Role == rivulet.Follower && old.RejoinID != "" && old.RejoinID == next.RejoinID
}
