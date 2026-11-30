package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/koleter/rivulet"
	"time"
)

// persistent reports whether the configured storage is durable.
func persistent(o Options) bool {
	if o.LogStore != nil {
		return o.LogStore.Persistent()
	}
	return o.Store != nil && o.Store.Persistent()
}

// last returns the highest LSN in the log, including uncommitted entries.
func (n *Node) last() uint64 {
	if n.indexed {
		return n.tail
	}
	return n.image.Base + uint64(len(n.image.Entries))
}

// metadata extracts the durable LogMetadata from the image. The caller must
// hold n.mu.
func (i diskImage) metadata() LogMetadata {
	return LogMetadata{Maintenance: i.Maintenance, ID: i.ID, Group: i.Group, Epoch: i.Epoch, Role: i.Role, Commit: i.Commit, RejoinID: i.RejoinID, RejoinCommit: i.RejoinCommit, RejoinDigest: i.RejoinDigest, PendingConfiguration: i.PendingConfiguration, ConfigurationID: i.ConfigurationID, ConfigurationDigest: i.ConfigurationDigest, RetentionID: i.RetentionID, RestoredArchive: i.RestoredArchive, RetentionFloor: i.RetentionFloor}
}

// logState converts the image into a LogState; entries are shared, not
// copied.
func (i diskImage) logState() LogState {
	return LogState{Metadata: i.metadata(), Checkpoint: Checkpoint{Index: i.Base, Epoch: i.BaseEpoch, Digest: i.BaseDigest, State: i.BaseState, Checksum: i.BaseChecksum, Streamed: i.BaseStreamed, Size: i.BaseSize}, Entries: i.Entries}
}

// imageFromLog converts a LogState into a version-3 diskImage.
func imageFromLog(s LogState) diskImage {
	m, c := s.Metadata, s.Checkpoint
	return diskImage{Maintenance: m.Maintenance, Version: 3, ID: m.ID, Group: m.Group, Epoch: m.Epoch, Role: m.Role, Commit: m.Commit, RejoinID: m.RejoinID, RejoinCommit: m.RejoinCommit, RejoinDigest: m.RejoinDigest, Base: c.Index, BaseEpoch: c.Epoch, BaseDigest: c.Digest, BaseState: c.State, BaseChecksum: c.Checksum, BaseStreamed: c.Streamed, BaseSize: c.Size, Entries: s.Entries, PendingConfiguration: m.PendingConfiguration, ConfigurationID: m.ConfigurationID, ConfigurationDigest: m.ConfigurationDigest, RetentionID: m.RetentionID, RestoredArchive: m.RestoredArchive, RetentionFloor: m.RetentionFloor}
}

// imageDigest returns the entry digest at index within an image.
func imageDigest(i diskImage, index uint64) (string, bool) {
	if index == i.Base {
		return i.BaseDigest, true
	}
	if index < i.Base || index > i.Base+uint64(len(i.Entries)) {
		return "", false
	}
	return i.Entries[index-i.Base-1].Digest, true
}

// entryDigest computes an entry's chain digest, excluding the Digest field
// itself.
func entryDigest(e Entry) string { e.Digest = ""; return digest(e) }

// replay rebuilds a state machine from a whole image, validating the log and
// enforcing the recovery budget.
func (n *Node) replay(i diskImage) (StateMachine, error) {
	start := time.Now()
	if err := n.checkRecovery(start, uint64(len(i.Entries)), 0); err != nil {
		return nil, err
	}
	var size uint64
	for _, e := range i.Entries {
		if len(e.Data) > n.options.MaxPayload {
			return nil, fmt.Errorf("recovery entry exceeds MaxPayload")
		}
		size += uint64(len(e.Data))
		if err := n.checkRecovery(start, uint64(len(i.Entries)), size); err != nil {
			return nil, err
		}
	}
	if (i.Version != 2 && i.Version != 3) || (i.Version == 2 && i.Base != 0) {
		return nil, fmt.Errorf("unsupported snapshot version")
	}
	if err := ValidateLogState(i.logState()); err != nil {
		return nil, err
	}
	m := n.options.NewStateMachine()
	success := false
	defer func() {
		if !success {
			discardMachine(m)
		}
	}()
	if m == nil {
		return nil, fmt.Errorf("state-machine factory returned nil")
	}
	if i.Base > 0 {
		if err := m.Restore(bytes.Clone(i.BaseState)); err != nil {
			return nil, err
		}
		canonical, err := m.Snapshot()
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(canonical, i.BaseState) {
			return nil, E(Invalid, "restored checkpoint does not preserve canonical application state")
		}
	}
	for p := i.Base; p < i.Commit; p++ {
		if err := n.checkRecovery(start, uint64(len(i.Entries)), size); err != nil {
			return nil, err
		}
		if _, err := applyEntry(m, i.Entries[p-i.Base]); err != nil {
			return nil, fmt.Errorf("state replay: %w", err)
		}
	}
	if i.State != nil {
		if verifier, ok := m.(interface{ ValidateSnapshot([]byte) error }); ok {
			if err := verifier.ValidateSnapshot(i.State); err != nil {
				return nil, err
			}
		} else {
			expected, err := m.Snapshot()
			if err != nil {
				return nil, err
			}
			if !bytes.Equal(expected, i.State) {
				return nil, E(Invalid, "snapshot state does not match committed log")
			}
		}
	}
	n.replayEntries, n.replayBytes = uint64(len(i.Entries)), size
	if err := n.checkRecovery(start, n.replayEntries, n.replayBytes); err != nil {
		return nil, err
	}
	success = true
	return m, nil
}

// restore loads durable state at startup, replaying the committed prefix and
// resuming any switch or configuration recovery.
func (n *Node) restore() error {
	var loaded bool
	var streamed bool
	var head LogHead
	if n.options.LogStore != nil {
		var s LogState
		var err error
		if log, ok := n.options.LogStore.(IndexedLogStore); ok {
			n.indexed = true
			head, err = log.Head()
			s = LogState{Metadata: head.Metadata, Checkpoint: head.Checkpoint}
			n.tail = head.LastIndex
			streamed = head.Metadata.ID != ""
		} else {
			s, err = n.options.LogStore.Load()
		}
		if err != nil {
			return err
		}
		if s.Metadata.ID == "" && (s.Metadata != (LogMetadata{}) || s.Checkpoint.Index != 0 || s.Checkpoint.Epoch != 0 || s.Checkpoint.Digest != "" || s.Checkpoint.Checksum != "" || len(s.Checkpoint.State) != 0 || len(s.Entries) != 0 || head.LastIndex != 0 || head.LastEpoch != 0 || head.LastDigest != "") {
			return fmt.Errorf("%w: nonempty log without identity", ErrCorruptLog)
		}
		if s.Metadata.ID != "" {
			n.image = imageFromLog(s)
			loaded = true
			n.persisted = n.last()
			n.persistedMeta = s.Metadata
		}
	}
	// The legacy mirror is only consulted when the new log has no identity.
	// A corrupt or mismatched new log must never fall back to stale legacy data.
	if !loaded && n.options.Store != nil {
		b, err := n.options.Store.Load()
		if err != nil {
			return err
		}
		if b != nil {
			if err = json.Unmarshal(b, &n.image); err != nil {
				return err
			}
			loaded = true
			if n.indexed {
				n.tail = n.image.Base + uint64(len(n.image.Entries))
			}
		}
	}
	if loaded {
		if n.image.ID != n.options.ID || n.image.Group != n.options.Group || (n.options.Configuration == nil && ((n.options.Role != rivulet.Recovering && n.options.SwitchRecovery == nil && (n.image.Epoch != n.options.Epoch || n.image.Role != n.options.Role)) || (n.options.Role == rivulet.Recovering && n.image.Epoch > n.options.Epoch))) {
			return fmt.Errorf("stored identity/epoch/role mismatch")
		}
		var m StateMachine
		var err error
		if streamed {
			m, err = n.replayIndexed(head)
		} else {
			m, err = n.replay(n.image)
		}
		if err != nil {
			return err
		}
		discardMachine(n.machine)
		n.machine = m
	}
	if n.options.SwitchRecovery != nil {
		if err := n.restoreMaintenance(loaded); err != nil {
			return err
		}
	}
	if n.options.Configuration != nil {
		if err := n.restoreConfiguration(loaded); err != nil {
			return err
		}
	}
	if n.options.Role == rivulet.Recovering && n.options.Configuration == nil {
		activated := n.image.Role == rivulet.Follower && n.image.Epoch == n.options.Epoch && n.image.RejoinID == n.options.RejoinID
		if !activated {
			n.image.Role = rivulet.Recovering
			n.image.Maintenance = MaintenanceState{}
			n.image.Epoch = n.options.Epoch
			n.image.RejoinID = n.options.RejoinID
			n.image.RejoinCommit = 0
			n.image.RejoinDigest = ""
		}
	}
	if n.options.LogStore != nil {
		n.image.Version = 3
		if n.persistedMeta.ID == "" && loaded {
			if err := n.options.LogStore.Install(n.image.logState()); err != nil {
				return err
			}
			n.persisted = n.last()
			n.persistedMeta = n.image.metadata()
		}
		if n.indexed {
			n.image.Entries = nil
			n.image.State = nil
		}
	}
	return nil
}

// persist writes appended entries and changed metadata to the log store and
// crosses the durability barrier; a failure is sticky on the node.
func (n *Node) persist() (err error) {
	defer func() {
		if err != nil {
			n.failed = err
		}
	}()
	if log := n.options.LogStore; log != nil {
		last := n.last()
		if last < n.persisted {
			if err = log.TruncateSuffix(last); err != nil {
				return err
			}
		}
		if last > n.persisted {
			if n.persisted < n.image.Base {
				return fmt.Errorf("log checkpoint not installed")
			}
			entries := n.image.Entries
			if !n.indexed {
				entries = entries[n.persisted-n.image.Base:]
			}
			if err = log.Append(entries); err != nil {
				return err
			}
		}
		meta := n.image.metadata()
		if meta != n.persistedMeta {
			if err = log.SaveMetadata(meta); err != nil {
				return err
			}
		}
		if err = log.Sync(); err != nil {
			return err
		}
		n.persisted = last
		n.persistedMeta = meta
		if n.indexed {
			n.image.Entries = nil
		}
		return nil
	}
	state, err := n.machine.Snapshot()
	if err != nil {
		return err
	}
	n.image.State = state
	b, err := json.Marshal(n.image)
	if err != nil {
		return err
	}
	if err = n.options.Store.Save(b); err != nil {
		return err
	}
	n.persisted = n.last()
	n.persistedMeta = n.image.metadata()
	return nil
}

// Snapshot returns the whole-image JSON snapshot (legacy StateStore
// interface).
func (n *Node) Snapshot() ([]byte, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.available(); err != nil {
		return nil, err
	}
	i, err := n.materialize()
	if err != nil {
		return nil, err
	}
	state, err := n.machine.Snapshot()
	if err != nil {
		return nil, err
	}
	i.State = state
	return json.Marshal(i)
}

// Install receives a whole-image snapshot on a follower.
func (n *Node) Install(ctx context.Context, b []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.available(); err != nil {
		return err
	}
	return n.install(ctx, b)
}

// install is the internal whole-image receiver for ordinary snapshots.
func (n *Node) install(ctx context.Context, b []byte) error { return n.installImage(ctx, b, false) }

// installImage validates and atomically installs a snapshot image; a rejoining
// target keeps its quarantined recovery role.
func (n *Node) installImage(ctx context.Context, b []byte, rejoining bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var next diskImage
	if err := json.Unmarshal(b, &next); err != nil {
		return err
	}
	if ((!rejoining && n.image.Role != rivulet.Follower) || (rejoining && n.image.Role != rivulet.Recovering)) || next.Group != n.image.Group || next.Epoch != n.image.Epoch || next.Commit < n.image.Commit {
		return E(Conflict, "unsafe snapshot")
	}
	// A nonempty committed prefix behind a compacted base cannot be proven.
	// Safe checkpointing confirms all configured replicas first. Restoring an
	// older backup under the same identity therefore needs fenced recovery.
	if n.image.Commit > 0 {
		local, ok := n.digestAt(n.image.Commit)
		remote, found := imageDigest(next, n.image.Commit)
		if !ok || !found || local != remote {
			return E(Conflict, "snapshot cannot prove committed prefix; fenced recovery required")
		}
	}
	m, err := n.replay(next)
	if err != nil {
		return err
	}
	installed := false
	defer func() {
		if !installed {
			discardMachine(m)
		}
	}()
	next.ID = n.image.ID
	next.Role = rivulet.Follower
	next.RejoinID = n.image.RejoinID
	next.RejoinCommit = n.image.RejoinCommit
	next.RejoinDigest = n.image.RejoinDigest
	if rejoining {
		next.Role = rivulet.Recovering
		next.RejoinID = n.image.RejoinID
	}
	if n.options.LogStore != nil {
		next.Version = 3
		if err = n.options.LogStore.Install(next.logState()); err != nil {
			n.failed = err
			return err
		}
	} else {
		b, err = json.Marshal(next)
		if err != nil {
			return err
		}
		if err = n.options.Store.Save(b); err != nil {
			n.failed = err
			return err
		}
	}
	n.image = next
	if n.indexed {
		n.tail = next.Base + uint64(len(next.Entries))
		n.image.Entries = nil
		n.clearCache()
	}
	discardMachine(n.machine)
	n.machine = m
	installed = true
	n.persisted = n.last()
	n.persistedMeta = next.metadata()
	return nil
}

// Checkpoint confirms the applied prefix on ALL configured descendants, then
// atomically saves application recovery state and removes only committed logs.
// It ignores timeout degradation. An offline replica blocks collection.
func (n *Node) Checkpoint(ctx context.Context) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.available(); err != nil {
		return err
	}
	if n.options.LogStore == nil {
		return E(Invalid, "checkpoint requires incremental LogStore")
	}
	if len(n.options.Downstream) > 0 && len(n.options.Members) == 0 {
		return E(Invalid, "checkpoint requires all descendant member IDs")
	}
	if n.image.RetentionID != "" {
		return E(Unavailable, "checkpoint protected by active recovery %s", n.image.RetentionID)
	}
	if n.image.Commit == n.image.Base {
		return nil
	}
	attempt, cancel := context.WithTimeout(ctx, n.options.Timeout)
	defer cancel()
	if !n.ship(attempt, All{}, Applied{}, n.image.Commit) {
		return E(Unavailable, "checkpoint requires all configured replicas to apply committed prefix")
	}
	next := n.image
	index := next.Commit
	entry, err := n.entry(index)
	if err != nil {
		return err
	}
	next.BaseDigest = entry.Digest
	next.BaseEpoch = entry.Epoch
	next.Entries, err = n.readEntries(index+1, n.last()+1)
	if err != nil {
		return err
	}
	next.Base = index
	if sm, ok := n.machine.(StreamMachine); ok {
		if log, ok := n.options.LogStore.(StreamLogStore); ok {
			return n.streamCheckpoint(ctx, next.logState(), sm, log)
		}
	}
	state, err := n.machine.Snapshot()
	if err != nil {
		return err
	}
	next.BaseState = bytes.Clone(state)
	next.BaseChecksum = StateChecksum(state)
	next.BaseStreamed = false
	next.BaseSize = 0
	next.State = nil
	next.Version = 3
	if err = n.options.LogStore.Install(next.logState()); err != nil {
		n.failed = err
		return err
	}
	n.image = next
	if n.indexed {
		n.image.Entries = nil
		n.clearCache()
	}
	n.persisted = n.last()
	n.persistedMeta = next.metadata()
	return nil
}
