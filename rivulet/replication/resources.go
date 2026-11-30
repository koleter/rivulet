package replication

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/koleter/rivulet"
	"io"
	"time"
)

// ErrRecoveryBudget is returned when startup replay exceeds its configured
// budget.
var ErrRecoveryBudget = errors.New("recovery budget exceeded")

// Maintain is suitable for an application's existing maintenance loop. It never
// changes the ACK policy; an unavailable configured descendant blocks GC.
// Failure does not change the outcome of an earlier successful Execute.
func (n *Node) Maintain(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n.mu.Lock()
	err := n.available()
	role := n.image.Role
	due := n.options.LogStore != nil && n.options.CheckpointEntries > 0 && n.image.Commit-n.image.Base >= n.options.CheckpointEntries
	n.mu.Unlock()
	if err != nil {
		return err
	}
	if role == rivulet.Primary {
		if err := n.Flush(ctx); err != nil {
			return err
		}
	}
	if due {
		return n.Checkpoint(ctx)
	}
	return nil
}

// RecoveryBudget stops startup without changing recovery evidence. Zero values
// are unlimited. Bytes counts application log bytes, including uncommitted tail.
type RecoveryBudget struct {
	MaxEntries, MaxBytes uint64
	Timeout              time.Duration
}

// ResourceStats reports the node's in-memory resource usage.
type ResourceStats struct {
	Indexed                    bool
	CachedEntries, CachedBytes int
	ReplayEntries, ReplayBytes uint64
	RetainedEntries            uint64
}

// Resources reports current cache, replay, and retention statistics.
func (n *Node) Resources() ResourceStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return ResourceStats{Indexed: n.indexed, CachedEntries: len(n.cache), CachedBytes: n.cacheBytes, ReplayEntries: n.replayEntries, ReplayBytes: n.replayBytes, RetainedEntries: n.last() - n.image.Base}
}

// entrySize estimates an entry's in-memory footprint.
func entrySize(e Entry) int { return len(e.Data) + len(e.Previous) + len(e.Digest) + 64 }

// clearCache drops all cached entries.
func (n *Node) clearCache() { n.cache = nil; n.cacheOrder = nil; n.cacheBytes = 0 }

// cacheEntry stores an entry in the bounded FIFO-eviction cache.
func (n *Node) cacheEntry(e Entry) {
	if n.options.CacheEntries < 0 || n.options.CacheBytes < 0 || entrySize(e) > n.options.CacheBytes {
		return
	}
	if _, ok := n.cache[e.LSN]; ok {
		return
	}
	if n.cache == nil {
		n.cache = make(map[uint64]Entry)
	}
	for len(n.cache) >= n.options.CacheEntries || n.cacheBytes+entrySize(e) > n.options.CacheBytes {
		old := n.cacheOrder[0]
		n.cacheOrder = n.cacheOrder[1:]
		n.cacheBytes -= entrySize(n.cache[old])
		delete(n.cache, old)
	}
	e.Data = bytes.Clone(e.Data)
	n.cache[e.LSN] = e
	n.cacheOrder = append(n.cacheOrder, e.LSN)
	n.cacheBytes += entrySize(e)
}

// readEntries returns entries [first, end), reading the persisted prefix from
// the log store and the in-memory suffix beyond it.
func (n *Node) readEntries(first, end uint64) ([]Entry, error) {
	if first <= n.image.Base {
		return nil, ErrCompacted
	}
	if end < first || end > n.last()+1 {
		return nil, fmt.Errorf("invalid log range")
	}
	if !n.indexed {
		return cloneEntries(n.image.Entries[first-n.image.Base-1 : end-n.image.Base-1]), nil
	}
	var out []Entry
	if first <= n.persisted {
		boundary := end
		if boundary > n.persisted+1 {
			boundary = n.persisted + 1
		}
		entries, err := n.options.LogStore.Read(first, boundary)
		if err != nil {
			n.failed = err
			return nil, err
		}
		if uint64(len(entries)) != boundary-first {
			n.failed = ErrCorruptLog
			return nil, fmt.Errorf("%w: short log read", ErrCorruptLog)
		}
		out = entries
		first = boundary
	}
	if first < end {
		out = append(out, cloneEntries(n.image.Entries[first-n.persisted-1:end-n.persisted-1])...)
	}
	return out, nil
}

// entry returns one validated entry at index, using the cache when possible.
func (n *Node) entry(index uint64) (Entry, error) {
	if e, ok := n.cache[index]; ok {
		return e, nil
	}
	es, err := n.readEntries(index, index+1)
	if err != nil {
		n.failed = err
		return Entry{}, err
	}
	if len(es) != 1 || es[0].LSN != index || es[0].Digest != entryDigest(es[0]) {
		n.failed = ErrCorruptLog
		return Entry{}, ErrCorruptLog
	}
	n.cacheEntry(es[0])
	return es[0], nil
}

// digestAt returns the entry digest at index, proving the log prefix.
func (n *Node) digestAt(index uint64) (string, bool) {
	if index == n.image.Base {
		return n.image.BaseDigest, true
	}
	if index < n.image.Base || index > n.last() {
		return "", false
	}
	e, err := n.entry(index)
	return e.Digest, err == nil
}

// appendEntries extends the in-memory log suffix.
func (n *Node) appendEntries(entries []Entry) {
	n.image.Entries = append(n.image.Entries, entries...)
	if n.indexed {
		n.tail += uint64(len(entries))
	}
}

// materialize is used only by the explicitly whole-image snapshot APIs.
func (n *Node) materialize() (diskImage, error) {
	i := n.image
	if i.BaseStreamed {
		reader, err := n.openCheckpoint(i.logState().Checkpoint)
		if err != nil {
			return diskImage{}, err
		}
		i.BaseState, err = io.ReadAll(reader)
		_ = reader.Close()
		if err != nil {
			return diskImage{}, err
		}
		i.BaseStreamed = false
		i.BaseSize = 0
	}
	if !n.indexed {
		return i, nil
	}
	i.Entries = nil
	for first := i.Base + 1; first <= n.last(); {
		end := first + uint64(n.options.BatchEntries)
		if end > n.last()+1 || end < first {
			end = n.last() + 1
		}
		es, err := n.readEntries(first, end)
		if err != nil {
			return diskImage{}, err
		}
		i.Entries = append(i.Entries, es...)
		first = end
	}
	return i, nil
}

// checkRecovery enforces the startup recovery budget.
func (n *Node) checkRecovery(start time.Time, count, size uint64) error {
	b := n.options.Recovery
	if (b.MaxEntries > 0 && count > b.MaxEntries) || (b.MaxBytes > 0 && size > b.MaxBytes) || (b.Timeout > 0 && time.Since(start) > b.Timeout) {
		return fmt.Errorf("%w (entries=%d bytes=%d)", ErrRecoveryBudget, count, size)
	}
	return nil
}

// replayIndexed rebuilds a state machine from an indexed log head, reading and
// validating entries one at a time within the recovery budget.
func (n *Node) replayIndexed(h LogHead) (StateMachine, error) {
	start := time.Now()
	if err := ValidateLogHead(h); err != nil {
		return nil, err
	}
	if err := n.checkRecovery(start, h.LastIndex-h.Checkpoint.Index, 0); err != nil {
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
	if h.Checkpoint.Streamed {
		reader, err := n.openCheckpoint(h.Checkpoint)
		if err != nil {
			return nil, err
		}
		err = restoreStream(m, reader, h.Checkpoint)
		_ = reader.Close()
		if err != nil {
			return nil, err
		}
	} else if h.Checkpoint.Index > 0 {
		if err := m.Restore(bytes.Clone(h.Checkpoint.State)); err != nil {
			return nil, err
		}
		canonical, err := m.Snapshot()
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(canonical, h.Checkpoint.State) {
			return nil, fmt.Errorf("checkpoint does not preserve canonical state")
		}
	}
	previous := h.Checkpoint.Digest
	lastEpoch := h.Checkpoint.Epoch
	for first := h.Checkpoint.Index + 1; first <= h.LastIndex; {
		if err := n.checkRecovery(start, n.replayEntries, n.replayBytes); err != nil {
			return nil, err
		}
		// One entry at a time bounds replay by MaxPayload rather than log length.
		es, err := n.options.LogStore.Read(first, first+1)
		if err != nil {
			return nil, err
		}
		if len(es) != 1 {
			return nil, fmt.Errorf("%w: missing replay entry", ErrCorruptLog)
		}
		if err = validateEntries(es, first-1, previous, h.Metadata.Epoch); err != nil {
			return nil, err
		}
		e := es[0]
		if len(e.Data) > n.options.MaxPayload {
			return nil, fmt.Errorf("recovery entry exceeds MaxPayload")
		}
		n.replayEntries++
		n.replayBytes += uint64(len(e.Data))
		if err = n.checkRecovery(start, n.replayEntries, n.replayBytes); err != nil {
			return nil, err
		}
		if e.LSN <= h.Metadata.Commit {
			if _, err = applyEntry(m, e); err != nil {
				return nil, fmt.Errorf("state replay: %w", err)
			}
		}
		previous, lastEpoch = e.Digest, e.Epoch
		first++
	}
	if previous != h.LastDigest || lastEpoch != h.LastEpoch {
		return nil, fmt.Errorf("%w: tail evidence mismatch", ErrCorruptLog)
	}
	if err := n.checkRecovery(start, n.replayEntries, n.replayBytes); err != nil {
		return nil, err
	}
	success = true
	return m, nil
}
