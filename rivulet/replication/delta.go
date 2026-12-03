package replication

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/koleter/rivulet"
	"io"
)

// receipt builds this node's current replication receipt. The caller must
// hold n.mu.
func (n *Node) receipt() Receipt {
	digest, _ := n.digestAt(n.last())
	r := Receipt{ID: n.image.ID, Group: n.image.Group, Epoch: n.image.Epoch, Base: n.image.Base, LastDigest: digest, Received: n.last(), Committed: n.persistedMeta.Commit, Applied: n.image.Commit}
	_, r.Streaming = n.options.LogStore.(StreamLogStore)
	if persistent(n.options) {
		r.Durable = n.persisted
	}
	return r
}

// logSource is an immutable read-only view of the sender's log, shared by
// concurrent replication workers.
type logSource struct {
	image          diskImage
	last           uint64
	read           func(uint64, uint64) ([]Entry, error)
	openCheckpoint func(Checkpoint) (io.ReadCloser, error)
}

// digestAt returns the entry digest at index, proving the log prefix.
func (s logSource) digestAt(index uint64) (string, bool) {
	if index == s.image.Base {
		return s.image.BaseDigest, true
	}
	if index < s.image.Base || index > s.last {
		return "", false
	}
	es, err := s.read(index, index+1)
	if err != nil || len(es) != 1 || es[0].LSN != index || es[0].Digest != entryDigest(es[0]) {
		return "", false
	}
	return es[0].Digest, true
}

// shipPeer probes the actual receiver on every attempt. A lost response or a
// restarted receiver cannot make a cached cursor silently skip missing records.
func shipPeer(ctx context.Context, peer Peer, source logSource, batchEntries, batchBytes int) ([]Receipt, error) {
	image := source.image
	probe, err := peer.Sync(ctx, Frame{Group: image.Group, Epoch: image.Epoch, Probe: true})
	if err != nil {
		return nil, err
	}
	if len(probe) == 0 {
		return nil, fmt.Errorf("empty replication probe")
	}
	r := probe[0]
	if r.Group != image.Group || r.Epoch != image.Epoch {
		return nil, E(Conflict, "probe identity/epoch mismatch")
	}
	last := source.last
	if r.Received < image.Base {
		if r.Committed != 0 {
			return nil, E(Conflict, "restored replica is behind checkpoint; fenced recovery required")
		}
		// Only the durable checkpoint is transferred; remaining logs use batches.
		checkpoint := image
		checkpoint.Entries = nil
		checkpoint.Commit = image.Base
		checkpoint.State = image.BaseState
		if image.BaseStreamed {
			reader, e := source.openCheckpoint(image.logState().Checkpoint)
			if e != nil {
				return nil, e
			}
			if target, ok := peer.(CheckpointPeer); ok && r.Streaming {
				probe, err = target.SyncCheckpoint(ctx, CheckpointFrame{Group: image.Group, Epoch: image.Epoch, Checkpoint: image.logState().Checkpoint}, reader)
				_ = reader.Close()
				if err != nil {
					return nil, err
				}
				if len(probe) == 0 {
					return nil, fmt.Errorf("empty checkpoint receipt")
				}
				r = probe[0]
				goto checkpointReady
			}
			checkpoint.BaseState, e = io.ReadAll(reader)
			_ = reader.Close()
			if e != nil {
				return nil, e
			}
			checkpoint.State = checkpoint.BaseState
			checkpoint.BaseStreamed = false
			checkpoint.BaseSize = 0
		}
		b, e := json.Marshal(checkpoint)
		if e != nil {
			return nil, e
		}
		probe, err = peer.Sync(ctx, Frame{Group: image.Group, Epoch: image.Epoch, Snapshot: b})
		if err != nil {
			return nil, err
		}
		if len(probe) == 0 {
			return nil, fmt.Errorf("empty snapshot receipt")
		}
		r = probe[0]
	}
checkpointReady:
	for {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		previous, ok := source.digestAt(r.Received)
		if !ok || r.Received > last || previous != r.LastDigest {
			return nil, E(Conflict, "divergent replica log requires fenced recovery")
		}
		end := r.Received
		var entries []Entry
		size := 0
		for end < last && len(entries) < batchEntries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			es, err := source.read(end+1, end+2)
			if err != nil {
				return nil, err
			}
			if len(es) != 1 {
				return nil, ErrCorruptLog
			}
			if len(entries) > 0 && size+len(es[0].Data) > batchBytes {
				break
			}
			size += len(es[0].Data)
			entries = append(entries, es[0])
			end++
		}
		if err := validateEntries(entries, r.Received, previous, image.Epoch); err != nil {
			return nil, err
		}
		commit := image.Commit
		if commit > end {
			commit = end
		}
		acks, e := peer.Sync(ctx, Frame{Group: image.Group, Epoch: image.Epoch, PreviousIndex: r.Received, PreviousDigest: previous, Entries: entries, Commit: commit})
		if e != nil {
			return nil, e
		}
		if len(acks) == 0 {
			return nil, fmt.Errorf("empty replication receipt")
		}
		next := acks[0]
		if next.ID != r.ID || next.Group != image.Group || next.Epoch != image.Epoch || next.Received < end || next.Committed < commit {
			return nil, E(Conflict, "invalid replication progress")
		}
		if d, ok := source.digestAt(next.Received); !ok || next.LastDigest != d {
			return nil, E(Conflict, "replication receipt has an unproven prefix")
		}
		if end == last {
			return acks, nil
		}
		if next.Received <= r.Received {
			return nil, E(Unavailable, "replica made no progress")
		}
		r = next
	}
}

// shipBatch carries one peer's receipts; receipts are nil when the worker
// failed.
type shipBatch struct{ receipts []Receipt }

// send launches one shipping worker per downstream peer and returns the
// channel of their results.
func (n *Node) send(ctx context.Context) <-chan shipBatch {
	// A shallow immutable entry copy isolates workers that outlive an early ACK.
	// Application byte buffers and checkpoint buffers are never mutated in place.
	image := n.image
	source := logSource{image: image, last: n.last()}
	if store, ok := n.options.LogStore.(StreamLogStore); ok {
		source.openCheckpoint = store.OpenCheckpoint
	}
	if n.indexed {
		source.read = n.options.LogStore.Read
	} else {
		image.Entries = append([]Entry(nil), image.Entries...)
		source.image = image
		source.read = func(first, end uint64) ([]Entry, error) {
			if first <= image.Base || end < first || end > source.last+1 {
				return nil, ErrCompacted
			}
			return cloneEntries(image.Entries[first-image.Base-1 : end-image.Base-1]), nil
		}
	}
	batchEntries, batchBytes := n.options.BatchEntries, n.options.BatchBytes
	out := make(chan shipBatch, len(n.options.Downstream))
	for _, peer := range n.options.Downstream {
		go func(peer Peer) {
			acks, err := shipPeer(ctx, peer, source, batchEntries, batchBytes)
			if err != nil {
				acks = nil
			}
			out <- shipBatch{acks}
		}(peer)
	}
	return out
}

// ship replicates to all downstream peers until the policy is satisfied at
// LSN l; it reports whether the condition was met.
func (n *Node) ship(ctx context.Context, p AckPolicy, c Condition, l uint64) bool {
	if p.Satisfied(n.options.Members, nil, c, l) {
		return true
	}
	out := n.send(ctx)
	acks := map[string]Receipt{}
	allowed := map[string]bool{}
	for _, id := range n.options.Members {
		allowed[id] = true
	}
	for range n.options.Downstream {
		select {
		case <-ctx.Done():
			return false
		case batch := <-out:
			for _, a := range batch.receipts {
				if allowed[a.ID] {
					acks[a.ID] = a
				}
			}
			if p.Satisfied(n.options.Members, acks, c, l) {
				return true
			}
		}
	}
	return p.Satisfied(n.options.Members, acks, c, l)
}

// Sync is the replication endpoint for a frame from an upstream peer.
func (n *Node) Sync(ctx context.Context, f Frame) ([]Receipt, error) {
	return n.syncFrame(ctx, f, "")
}

// syncFrame applies one frame on a follower (or on a quarantined recovering
// node during configuration synchronization) and cascades downstream.
func (n *Node) syncFrame(ctx context.Context, f Frame, configuration string) ([]Receipt, error) {
	// Detach caller-owned bytes; malformed frames are rejected before mutation.
	f.Entries = cloneEntries(f.Entries)
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.election != nil {
		return nil, E(Invalid, "consensus nodes reject ordinary replication")
	}
	var available error
	if configuration != "" {
		available = n.storageAvailable()
		if n.image.PendingConfiguration != configuration || f.Snapshot != nil || f.Probe {
			available = E(Conflict, "invalid configuration synchronization")
		}
	} else {
		available = n.available()
	}
	if available != nil {
		return nil, available
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if (n.image.Role != rivulet.Follower && !(configuration != "" && n.image.Role == rivulet.Recovering)) || f.Group != n.image.Group || f.Epoch != n.image.Epoch {
		return nil, E(Conflict, "replica role/group/epoch mismatch")
	}
	if f.Probe {
		if len(f.Entries) != 0 || f.Snapshot != nil || f.Commit != 0 || f.PreviousIndex != 0 || f.PreviousDigest != "" {
			return nil, E(Invalid, "invalid probe")
		}
		return []Receipt{n.receipt()}, nil
	}
	if f.Snapshot != nil {
		if len(f.Entries) != 0 || f.Commit != 0 || f.PreviousIndex != 0 || f.PreviousDigest != "" {
			return nil, E(Invalid, "snapshot cannot carry log mutations")
		}
		if err := n.install(ctx, f.Snapshot); err != nil {
			return nil, err
		}
	} else {
		end := f.PreviousIndex + uint64(len(f.Entries))
		if end < f.PreviousIndex || end == ^uint64(0) || f.Commit > end || f.PreviousIndex > n.last() {
			return nil, E(Invalid, "invalid log/commit boundary")
		}
		if err := validateEntries(f.Entries, f.PreviousIndex, f.PreviousDigest, n.image.Epoch); err != nil {
			return nil, err
		}
		for _, e := range f.Entries {
			if len(e.Data) > n.options.MaxPayload {
				return nil, E(Invalid, "replication payload exceeds maximum")
			}
		}
		// Legacy full-prefix frames remain valid when their retained overlap agrees.
		if f.PreviousIndex < n.image.Base {
			if end < n.image.Base {
				return nil, ErrCompacted
			}
			if f.Entries[n.image.Base-f.PreviousIndex-1].Digest != n.image.BaseDigest {
				return nil, E(Conflict, "checkpoint prefix mismatch")
			}
		} else if previous, ok := n.digestAt(f.PreviousIndex); !ok || previous != f.PreviousDigest {
			return nil, E(Conflict, "log prefix mismatch")
		}
		for _, e := range f.Entries {
			if e.LSN > n.image.Base && e.LSN <= n.last() {
				if d, ok := n.digestAt(e.LSN); !ok || d != e.Digest {
					return nil, E(Conflict, "divergent log requires fenced recovery")
				}
			}
		}
		changed := false
		if end > n.last() {
			n.appendEntries(f.Entries[n.last()-f.PreviousIndex:])
			changed = true
		}
		for n.image.Commit < f.Commit {
			entry, err := n.entry(n.image.Commit + 1)
			if err != nil {
				return nil, err
			}
			if _, err := applyEntry(n.machine, entry); err != nil {
				n.failed = err
				return nil, E(InDoubt, "state machine apply failed: %v", err)
			}
			n.image.Commit++
			changed = true
		}
		if changed {
			if err := n.persist(); err != nil {
				return nil, err
			}
		}
	}
	receipts := []Receipt{n.receipt()}
	// Cascades use their OWN receiver cursors, rather than forwarding an upstream
	// delta whose previous position may be ahead of a descendant.
	attempt, cancel := context.WithTimeout(ctx, n.options.Timeout)
	defer cancel()
	out := n.send(attempt)
	for range n.options.Downstream {
		select {
		case <-attempt.Done():
			return receipts, nil
		case batch := <-out:
			receipts = append(receipts, batch.receipts...)
		}
	}
	return receipts, nil
}
