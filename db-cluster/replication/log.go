package replication

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

var (
	ErrCorruptLog = errors.New("corrupt replication log")
	ErrCompacted  = errors.New("replication log compacted")
	ErrLogClosed  = errors.New("replication log closed")
)

// LogMetadata is recovery evidence, including the durable commit decision.
type LogMetadata struct {
	Maintenance  MaintenanceState
	ID, Group    string
	Epoch        uint64
	Role         Role
	Commit       uint64
	RejoinID     string `json:",omitempty"`
	RejoinCommit uint64 `json:",omitempty"`
	RejoinDigest string `json:",omitempty"`
}

// Checkpoint contains ALL application state at Index, including prepared
// transactions, locks, decisions and idempotency results owned by that machine.
type Checkpoint struct {
	Index, Epoch     uint64
	Digest, Checksum string
	State            []byte
}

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

func StateChecksum(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// ValidateLogState is also available to third-party storage adapters.
func ValidateLogState(s LogState) error {
	m, c := s.Metadata, s.Checkpoint
	if err := validateMaintenance(m); err != nil {
		return err
	}
	if m.ID == "" || m.Group == "" || m.Epoch == 0 || (m.Role != Primary && m.Role != Follower && m.Role != Recovering && m.Role != Maintenance) || m.Commit < c.Index || m.Commit > c.Index+uint64(len(s.Entries)) {
		return fmt.Errorf("%w: metadata or commit boundary", ErrCorruptLog)
	}
	if c.Index == 0 {
		if c.Epoch != 0 || c.Digest != "" || len(c.State) != 0 || c.Checksum != "" {
			return fmt.Errorf("%w: nonempty origin checkpoint", ErrCorruptLog)
		}
	} else if c.Epoch == 0 || c.Epoch > m.Epoch || c.Digest == "" || c.Checksum != StateChecksum(c.State) {
		return fmt.Errorf("%w: checkpoint checksum or epoch", ErrCorruptLog)
	}
	if m.RejoinCommit > m.Commit || (m.RejoinID == "" && (m.RejoinCommit != 0 || m.RejoinDigest != "")) || (m.RejoinCommit > 0 && m.RejoinDigest == "") || (m.RejoinCommit == 0 && m.RejoinDigest != "") {
		return fmt.Errorf("%w: invalid activation proof", ErrCorruptLog)
	}
	if m.Role == Recovering && m.RejoinID == "" {
		return fmt.Errorf("%w: missing rejoin identity", ErrCorruptLog)
	}
	return validateEntries(s.Entries, c.Index, c.Digest, m.Epoch)
}

func validateEntries(entries []Entry, index uint64, previous string, epoch uint64) error {
	for _, e := range entries {
		index++
		if e.LSN != index || e.Epoch == 0 || e.Epoch > epoch || e.Previous != previous || e.Digest != entryDigest(e) {
			return fmt.Errorf("%w: entry at %d", ErrCorruptLog, index)
		}
		previous = e.Digest
	}
	return nil
}

func cloneEntries(entries []Entry) []Entry {
	copy := append([]Entry(nil), entries...)
	for i := range copy {
		copy[i].Data = bytes.Clone(copy[i].Data)
	}
	return copy
}
func cloneLog(s LogState) LogState {
	s.Checkpoint.State = bytes.Clone(s.Checkpoint.State)
	s.Entries = cloneEntries(s.Entries)
	return s
}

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
		m := *o.Metadata
		if err := validateMaintenance(m); err != nil {
			return err
		}
		if m.Role == Recovering && m.RejoinID == "" {
			return fmt.Errorf("recovering metadata requires operation ID")
		}
		if m.ID == "" || m.Group == "" || m.Epoch == 0 || (m.Role != Primary && m.Role != Follower && m.Role != Recovering && m.Role != Maintenance) || m.Commit < s.Checkpoint.Index || m.Commit > last {
			return fmt.Errorf("invalid log metadata")
		}
		old := s.Metadata
		if old.ID != "" && (old.ID != m.ID || old.Group != m.Group || m.Epoch < old.Epoch || m.Commit < old.Commit || (m.Role != old.Role && m.Epoch == old.Epoch && !recoveryRoleChange(old, m))) {
			return fmt.Errorf("nonmonotonic log metadata")
		}
	}
	if o.Truncate != nil && (*o.Truncate < s.Metadata.Commit || *o.Truncate < s.Checkpoint.Index || *o.Truncate > last) {
		return fmt.Errorf("cannot truncate committed or absent entries")
	}
	previous := s.Checkpoint.Digest
	if len(s.Entries) != 0 {
		previous = s.Entries[len(s.Entries)-1].Digest
	}
	return validateEntries(o.Entries, last, previous, s.Metadata.Epoch)
}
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

type logBackend interface {
	append([]byte) error
	sync() error
	replace([]byte) error
	close() error
	persistent() bool
}
type journal struct {
	mu      sync.Mutex
	state   LogState
	backend logBackend
	failed  error
	closed  bool
}

type memoryLogBackend struct{}

func (memoryLogBackend) append([]byte) error  { return nil }
func (memoryLogBackend) sync() error          { return nil }
func (memoryLogBackend) replace([]byte) error { return nil }
func (memoryLogBackend) close() error         { return nil }
func (memoryLogBackend) persistent() bool     { return false }

func NewMemoryLog() LogStore { return &journal{backend: memoryLogBackend{}} }
func (j *journal) available() error {
	if j.closed {
		return ErrLogClosed
	}
	if j.failed != nil {
		return fmt.Errorf("log requires reopen: %w", j.failed)
	}
	return nil
}
func (j *journal) Load() (LogState, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return cloneLog(j.state), j.available()
}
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
func (j *journal) Append(e []Entry) error           { return j.write(logOperation{Entries: e}) }
func (j *journal) SaveMetadata(m LogMetadata) error { return j.write(logOperation{Metadata: &m}) }
func (j *journal) TruncateSuffix(last uint64) error { return j.write(logOperation{Truncate: &last}) }
func (j *journal) Install(s LogState) error         { return j.write(logOperation{Reset: &s}) }
func (j *journal) Persistent() bool                 { return j.backend.persistent() }
func (j *journal) Sync() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.available(); err != nil {
		return err
	}
	j.failed = j.backend.sync()
	return j.failed
}
func (j *journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	return j.backend.close()
}

func recoveryRoleChange(old, next LogMetadata) bool {
	if next.Role == Maintenance {
		return next.Maintenance.ID != "" && (old.Role != Maintenance || old.Maintenance == next.Maintenance)
	}
	if old.Role == Maintenance {
		return next.Role == old.Maintenance.Role && next.Epoch == old.Maintenance.Epoch && next.Maintenance == (MaintenanceState{})
	}
	if next.Role == Recovering {
		return next.RejoinID != ""
	}
	return old.Role == Recovering && next.Role == Follower && old.RejoinID != "" && old.RejoinID == next.RejoinID
}
