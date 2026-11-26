package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
)

func (n *Node) receipt() Receipt {
	digest, _ := imageDigest(n.image, n.last())
	r := Receipt{ID: n.image.ID, Group: n.image.Group, Epoch: n.image.Epoch, Base: n.image.Base, LastDigest: digest, Received: n.last(), Committed: n.persistedMeta.Commit, Applied: n.image.Commit}
	if persistent(n.options) {
		r.Durable = n.persisted
	}
	return r
}

// shipPeer probes the actual receiver on every attempt. A lost response or a
// restarted receiver cannot make a cached cursor silently skip missing records.
func shipPeer(ctx context.Context, peer Peer, image diskImage, batchEntries, batchBytes int) ([]Receipt, error) {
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
	last := image.Base + uint64(len(image.Entries))
	if r.Received < image.Base {
		if r.Committed != 0 {
			return nil, E(Conflict, "restored replica is behind checkpoint; fenced recovery required")
		}
		// Only the durable checkpoint is transferred; remaining logs use batches.
		checkpoint := image
		checkpoint.Entries = nil
		checkpoint.Commit = image.Base
		checkpoint.State = image.BaseState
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
	for {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		previous, ok := imageDigest(image, r.Received)
		if !ok || r.Received > last || previous != r.LastDigest {
			return nil, E(Conflict, "divergent replica log requires fenced recovery")
		}
		start := r.Received - image.Base
		end := start
		size := 0
		for end < uint64(len(image.Entries)) && end-start < uint64(batchEntries) {
			size += len(image.Entries[end].Data)
			if end > start && size > batchBytes {
				break
			}
			end++
		}
		commit := image.Commit
		if boundary := image.Base + end; commit > boundary {
			commit = boundary
		}
		acks, e := peer.Sync(ctx, Frame{Group: image.Group, Epoch: image.Epoch, PreviousIndex: r.Received, PreviousDigest: previous, Entries: cloneEntries(image.Entries[start:end]), Commit: commit})
		if e != nil {
			return nil, e
		}
		if len(acks) == 0 {
			return nil, fmt.Errorf("empty replication receipt")
		}
		next := acks[0]
		if next.ID != r.ID || next.Group != image.Group || next.Epoch != image.Epoch || next.Received < image.Base+end || next.Committed < commit {
			return nil, E(Conflict, "invalid replication progress")
		}
		if image.Base+end == last {
			return acks, nil
		}
		if next.Received <= r.Received {
			return nil, E(Unavailable, "replica made no progress")
		}
		r = next
	}
}

type shipBatch struct{ receipts []Receipt }

func (n *Node) send(ctx context.Context) <-chan shipBatch {
	// A shallow immutable entry copy isolates workers that outlive an early ACK.
	// Application byte buffers and checkpoint buffers are never mutated in place.
	image := n.image
	image.Entries = append([]Entry(nil), image.Entries...)
	batchEntries, batchBytes := n.options.BatchEntries, n.options.BatchBytes
	out := make(chan shipBatch, len(n.options.Downstream))
	for _, peer := range n.options.Downstream {
		go func(peer Peer) {
			acks, err := shipPeer(ctx, peer, image, batchEntries, batchBytes)
			if err != nil {
				acks = nil
			}
			out <- shipBatch{acks}
		}(peer)
	}
	return out
}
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

func (n *Node) Sync(ctx context.Context, f Frame) ([]Receipt, error) {
	// Detach caller-owned bytes; malformed frames are rejected before mutation.
	f.Entries = cloneEntries(f.Entries)
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.available(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n.image.Role != Follower || f.Group != n.image.Group || f.Epoch != n.image.Epoch {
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
		if end < f.PreviousIndex || f.Commit > end || f.PreviousIndex > n.last() {
			return nil, E(Invalid, "invalid log/commit boundary")
		}
		if err := validateEntries(f.Entries, f.PreviousIndex, f.PreviousDigest, n.image.Epoch); err != nil {
			return nil, err
		}
		// Legacy full-prefix frames remain valid when their retained overlap agrees.
		if f.PreviousIndex < n.image.Base {
			if end < n.image.Base {
				return nil, ErrCompacted
			}
			if f.Entries[n.image.Base-f.PreviousIndex-1].Digest != n.image.BaseDigest {
				return nil, E(Conflict, "checkpoint prefix mismatch")
			}
		} else if previous, _ := imageDigest(n.image, f.PreviousIndex); previous != f.PreviousDigest {
			return nil, E(Conflict, "log prefix mismatch")
		}
		for _, e := range f.Entries {
			if e.LSN > n.image.Base && e.LSN <= n.last() {
				if d, _ := imageDigest(n.image, e.LSN); d != e.Digest {
					return nil, E(Conflict, "divergent log requires fenced recovery")
				}
			}
		}
		changed := false
		if end > n.last() {
			n.image.Entries = append(n.image.Entries, f.Entries[n.last()-f.PreviousIndex:]...)
			changed = true
		}
		for n.image.Commit < f.Commit {
			if _, err := n.machine.Apply(bytes.Clone(n.image.Entries[n.image.Commit-n.image.Base].Data)); err != nil {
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
