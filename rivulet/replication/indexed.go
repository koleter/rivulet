package replication

import (
	"bytes"
	"fmt"
	"github.com/koleter/rivulet"
)

// LogHead describes a log without loading its suffix. Checkpoint still owns a
// complete application snapshot; bounded log replay does not bound that state.
type LogHead struct {
	Metadata             LogMetadata
	Checkpoint           Checkpoint
	LastIndex, LastEpoch uint64
	LastDigest           string
}

// IndexedLogStore opts into bounded Node replay and disk-backed replication.
// Read and Head must be safe while an earlier replication worker is finishing.
// Load remains an explicitly unbounded compatibility/export operation.
type IndexedLogStore interface {
	LogStore
	Head() (LogHead, error)
}

// headOf derives the LogHead summary of a fully materialized log state.
func headOf(s LogState) LogHead {
	h := LogHead{Metadata: s.Metadata, Checkpoint: s.Checkpoint, LastIndex: s.Checkpoint.Index, LastEpoch: s.Checkpoint.Epoch, LastDigest: s.Checkpoint.Digest}
	if len(s.Entries) > 0 {
		e := s.Entries[len(s.Entries)-1]
		h.LastIndex, h.LastEpoch, h.LastDigest = e.LSN, e.Epoch, e.Digest
	}
	return h
}

// ValidateLogHead checks log head consistency, including the checkpoint's
// inline state checksum.
func ValidateLogHead(h LogHead) error {
	return validateLogHead(h, true)
}

// validateLogHead checks head consistency; checksum controls whether the
// checkpoint's inline state checksum is verified.
func validateLogHead(h LogHead, checksum bool) error {
	m, c := h.Metadata, h.Checkpoint
	if (m.TransferIndex == 0 && (m.TransferTarget != "" || m.TransferDigest != "" || m.TransferEpoch != 0)) || (m.TransferIndex > 0 && (m.TransferIndex > m.Commit || m.TransferEpoch == 0 || m.TransferEpoch > m.Epoch || m.TransferTarget == "" || len(m.TransferDigest) != 64 || m.ConsensusConfig == "")) {
		return fmt.Errorf("%w: invalid leadership transfer proof", ErrCorruptLog)
	}
	if (m.ConsensusConfig == "" && m.VotedFor != "") || (m.ConsensusConfig != "" && ((m.Role != rivulet.Primary && m.Role != rivulet.Follower) || (m.Role == rivulet.Primary && m.VotedFor != m.ID) || m.PendingConfiguration != "" || m.RejoinID != "" || m.Maintenance.ID != "")) {
		return fmt.Errorf("%w: invalid consensus metadata", ErrCorruptLog)
	}
	if err := validateMaintenance(m); err != nil {
		return fmt.Errorf("%w: %v", ErrCorruptLog, err)
	}
	if m.ID == "" || m.Group == "" || m.Epoch == 0 || (m.Role != rivulet.Primary && m.Role != rivulet.Follower && m.Role != rivulet.Recovering && m.Role != rivulet.Maintenance) || m.Commit < c.Index || m.Commit > h.LastIndex || h.LastIndex < c.Index || h.LastIndex == ^uint64(0) {
		return fmt.Errorf("%w: metadata or log boundary", ErrCorruptLog)
	}
	if c.Index == 0 {
		if c.Epoch != 0 || c.Digest != "" || len(c.State) != 0 || c.Checksum != "" || c.Streamed || c.Size != 0 {
			return fmt.Errorf("%w: nonempty origin checkpoint", ErrCorruptLog)
		}
	} else if c.Epoch == 0 || c.Epoch > m.Epoch || c.Digest == "" || c.Checksum == "" || (c.Streamed && (c.Size <= 0 || c.Size == int64(^uint64(0)>>1) || c.State != nil)) || (!c.Streamed && (c.Size != 0 || (checksum && c.Checksum != StateChecksum(c.State)))) {
		return fmt.Errorf("%w: checkpoint checksum or epoch", ErrCorruptLog)
	}
	if h.LastIndex == c.Index {
		if h.LastEpoch != c.Epoch || h.LastDigest != c.Digest {
			return fmt.Errorf("%w: checkpoint tail mismatch", ErrCorruptLog)
		}
	} else if h.LastEpoch == 0 || h.LastEpoch > m.Epoch || h.LastDigest == "" {
		return fmt.Errorf("%w: invalid tail", ErrCorruptLog)
	}
	if m.RejoinCommit > m.Commit || (m.RejoinID == "" && (m.RejoinCommit != 0 || m.RejoinDigest != "")) || (m.RejoinCommit > 0 && m.RejoinDigest == "") || (m.RejoinCommit == 0 && m.RejoinDigest != "") || (m.Role == rivulet.Recovering && m.RejoinID == "") {
		return fmt.Errorf("%w: invalid activation proof", ErrCorruptLog)
	}
	return nil
}

// ValidateLogAppend checks that entries extend the head's log continuously
// and consistently.
func ValidateLogAppend(h LogHead, entries []Entry) error {
	if uint64(len(entries)) >= ^uint64(0)-h.LastIndex {
		return fmt.Errorf("log index overflow")
	}
	return validateEntries(entries, h.LastIndex, h.LastDigest, h.Metadata.Epoch)
}

// ValidateLogMetadata checks that m is a legal monotonic successor of the
// head's current metadata.
func ValidateLogMetadata(h LogHead, m LogMetadata) error {
	old := h.Metadata
	next := h
	next.Metadata = m
	if err := validateLogHead(next, false); err != nil {
		return err
	}
	if old.ConsensusConfig != "" && (m.ConsensusConfig != old.ConsensusConfig || (m.Epoch == old.Epoch && old.VotedFor != "" && old.VotedFor != m.VotedFor)) {
		return fmt.Errorf("consensus configuration or vote changed without a new epoch")
	}
	consensusRole := old.ConsensusConfig != "" && m.ConsensusConfig == old.ConsensusConfig && (m.Role == rivulet.Follower || (m.Role == rivulet.Primary && m.VotedFor == m.ID))
	if old.ID != "" && (old.ID != m.ID || old.Group != m.Group || m.Epoch < old.Epoch || m.Commit < old.Commit || (m.Role != old.Role && m.Epoch == old.Epoch && !recoveryRoleChange(old, m) && !consensusRole)) {
		return fmt.Errorf("nonmonotonic log metadata")
	}
	return nil
}

// Head returns the current log head, cloning the checkpoint state.
func (j *journal) Head() (LogHead, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	h := headOf(j.state)
	h.Checkpoint.State = bytes.Clone(h.Checkpoint.State)
	return h, j.available()
}
