package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"github.com/koleter/rivulet"
	"io"
	"os"
)

// StreamMachine and StreamLogStore allow checkpoints without whole-state byte
// buffers. The checkpoint descriptor's size/checksum must match the raw stream.
type StreamMachine interface {
	WriteSnapshot(io.Writer) error
	ReadSnapshot(io.Reader) error
}

// StreamLogStore installs and opens streamed checkpoints without holding the
// whole payload in memory.
type StreamLogStore interface {
	LogStore
	InstallStream(LogState, io.Reader) error
	OpenCheckpoint(Checkpoint) (io.ReadCloser, error)
}

// CheckpointFrame identifies one streamed checkpoint transfer.
type CheckpointFrame struct {
	Group      string
	Epoch      uint64
	Checkpoint Checkpoint
}

// CheckpointPeer is a peer that can receive a streamed checkpoint.
type CheckpointPeer interface {
	SyncCheckpoint(context.Context, CheckpointFrame, io.Reader) ([]Receipt, error)
}

// contextReader aborts reads when the context is canceled.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

// Read fails immediately if the context is canceled.
func (r contextReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(b)
}

// countWriter counts the bytes written through it.
type countWriter struct {
	w io.Writer
	n int64
}

// Write forwards to the inner writer and accumulates the count.
func (w *countWriter) Write(b []byte) (int, error) {
	n, err := w.w.Write(b)
	w.n += int64(n)
	return n, err
}

// restoreStream restores a machine from a streamed checkpoint, verifying the
// stream's size/checksum and that the machine reproduces the canonical state.
func restoreStream(m StateMachine, reader io.Reader, c Checkpoint) error {
	h := sha256.New()
	limited := &io.LimitedReader{R: reader, N: c.Size + 1}
	counter := &countWriter{w: h}
	r := io.TeeReader(limited, counter)
	if sm, ok := m.(StreamMachine); ok {
		if err := sm.ReadSnapshot(r); err != nil {
			return err
		}
	} else {
		b, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		if err = m.Restore(b); err != nil {
			return err
		}
	}
	if counter.n != c.Size || hex.EncodeToString(h.Sum(nil)) != c.Checksum {
		return fmt.Errorf("%w: streamed checkpoint checksum/size", ErrCorruptLog)
	}
	canonicalHash := sha256.New()
	canonical := &countWriter{w: canonicalHash}
	if sm, ok := m.(StreamMachine); ok {
		if err := sm.WriteSnapshot(canonical); err != nil {
			return err
		}
	} else {
		b, err := m.Snapshot()
		if err != nil {
			return err
		}
		if _, err = canonical.Write(b); err != nil {
			return err
		}
	}
	if canonical.n != c.Size || hex.EncodeToString(canonicalHash.Sum(nil)) != c.Checksum {
		return fmt.Errorf("%w: noncanonical streamed state", ErrCorruptLog)
	}
	return nil
}

// streamCheckpoint installs a streamed checkpoint, staging the snapshot in a
// temp file before installing it into the log store.
func (n *Node) streamCheckpoint(ctx context.Context, state LogState, sm StreamMachine, log StreamLogStore) error {
	f, err := os.CreateTemp("", "dbplan-checkpoint-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	h := sha256.New()
	count := &countWriter{w: io.MultiWriter(f, h)}
	if err = sm.WriteSnapshot(count); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	state.Checkpoint.State = nil
	state.Checkpoint.Streamed = true
	state.Checkpoint.Size = count.n
	state.Checkpoint.Checksum = hex.EncodeToString(h.Sum(nil))
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	// The complete local snapshot is already staged and verified. Once storage
	// installation starts, finish its publication boundary even if a maintenance
	// deadline expires. Injecting cancellation into the reader midway can leave
	// a backend partially installed and force an otherwise healthy node offline.
	if err = log.InstallStream(state, f); err != nil {
		n.failed = err
		return err
	}
	n.image = imageFromLog(state)
	n.tail = state.Checkpoint.Index + uint64(len(state.Entries))
	if n.indexed {
		n.image.Entries = nil
	}
	n.clearCache()
	n.persisted = n.last()
	n.persistedMeta = state.Metadata
	return nil
}

// openCheckpoint returns a reader over a checkpoint payload, inline or streamed.
func (n *Node) openCheckpoint(c Checkpoint) (io.ReadCloser, error) {
	if !c.Streamed {
		return io.NopCloser(bytes.NewReader(c.State)), nil
	}
	store, ok := n.options.LogStore.(StreamLogStore)
	if !ok {
		return nil, fmt.Errorf("streaming checkpoint backend required")
	}
	return store.OpenCheckpoint(c)
}

// SyncCheckpoint installs a verified checkpoint on an empty ordinary follower.
// A nonempty committed prefix must match the checkpoint anchor exactly; this
// endpoint cannot bypass fenced rejoin evidence for an older committed prefix.
func (n *Node) SyncCheckpoint(ctx context.Context, frame CheckpointFrame, reader io.Reader) ([]Receipt, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.election != nil {
		return nil, E(Invalid, "consensus nodes reject ordinary checkpoints")
	}
	if err := n.available(); err != nil {
		return nil, err
	}
	c := frame.Checkpoint
	if n.image.Role != rivulet.Follower || frame.Group != n.image.Group || frame.Epoch != n.image.Epoch || !c.Streamed || c.State != nil || c.Size <= 0 || c.Size == int64(^uint64(0)>>1) || c.Index < n.image.Commit {
		return nil, E(Conflict, "unsafe streamed checkpoint")
	}
	if n.image.Commit > 0 {
		d, ok := n.digestAt(n.image.Commit)
		if !ok || n.image.Commit != c.Index || d != c.Digest {
			return nil, E(Conflict, "unproven committed checkpoint prefix")
		}
	}
	log, ok := n.options.LogStore.(StreamLogStore)
	if !ok {
		return nil, E(Invalid, "stream checkpoint unsupported by log backend")
	}
	state := LogState{Metadata: n.image.metadata(), Checkpoint: c}
	state.Metadata.Commit = c.Index
	h := headOf(state)
	if err := ValidateLogHead(h); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp("", "dbplan-receive-*")
	if err != nil {
		return nil, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err = io.Copy(f, contextReader{ctx: ctx, r: io.LimitReader(reader, c.Size+1)}); err != nil {
		return nil, err
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	m := n.options.NewStateMachine()
	if m == nil {
		return nil, fmt.Errorf("nil machine")
	}
	installed := false
	defer func() {
		if !installed {
			discardMachine(m)
		}
	}()
	if err = restoreStream(m, f, c); err != nil {
		return nil, err
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	if err = log.InstallStream(state, contextReader{ctx: ctx, r: f}); err != nil {
		n.failed = err
		return nil, err
	}
	discardMachine(n.machine)
	n.machine = m
	n.image = imageFromLog(state)
	n.tail = c.Index
	n.persisted = c.Index
	n.persistedMeta = state.Metadata
	n.clearCache()
	installed = true
	return []Receipt{n.receipt()}, nil
}
