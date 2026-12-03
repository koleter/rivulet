package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/koleter/rivulet"
	"hash"
	"io"
	"os"
	"time"
)

// ErrTransferBudget is returned when a recovery transfer exceeds its
// configured byte budget.
var ErrTransferBudget = errors.New("recovery transfer budget exceeded")

// TransferOptions bounds a recovery archive transfer. Zero values are
// unlimited.
type TransferOptions struct {
	BytesPerSecond int64 `json:"bytes_per_second,omitempty"` // streaming rate limit; 0 disables pacing
	MaxBytes       int64 `json:"max_bytes,omitempty"`        // total byte budget; 0 is unlimited
	Concurrency    int   `json:"concurrency,omitempty"`
}

// Validate rejects negative transfer options.
func (o TransferOptions) Validate() error {
	if o.BytesPerSecond < 0 || o.MaxBytes < 0 || o.Concurrency < 0 {
		return fmt.Errorf("invalid transfer budget")
	}
	return nil
}

// Archive describes a streamed recovery snapshot; the payload itself travels
// on the reader returned beside it.
type Archive struct {
	Origin        string          `json:",omitempty"` // identity of the restore this archive came from
	Format        int             // archive format version; currently 1
	Source, Group string          // archive source node and its group
	Epoch         uint64          // source epoch at archive time
	Checkpoint    Checkpoint      // committed boundary plus payload size/checksum
	Anchor        *RecoveryAnchor `json:",omitempty"` // fenced recovery target/authority proof
}

// RecoveryArchiver is optional; old byte-slice APIs remain source compatible.
type RecoveryArchiver interface {
	OpenRecoveryArchive(context.Context, *RecoveryAnchor, TransferOptions) (Archive, io.ReadCloser, error)
	InstallRecoveryArchive(context.Context, Archive, io.Reader, TransferOptions) error
}

// archiveStage buffers an archive payload in a temp file or in memory.
type archiveStage struct {
	file   *os.File      // non-nil when staged on disk
	memory *bytes.Buffer // non-nil when staged in memory
}

// stageArchive creates a staging buffer, backed by a temp file when disk is
// true.
func stageArchive(disk bool) (*archiveStage, error) {
	s := &archiveStage{}
	if disk {
		f, err := os.CreateTemp("", "dbplan-archive-*")
		if err != nil {
			return nil, err
		}
		s.file = f
	} else {
		s.memory = &bytes.Buffer{}
	}
	return s, nil
}

// Write appends b to the active staging buffer.
func (s *archiveStage) Write(b []byte) (int, error) {
	if s.file != nil {
		return s.file.Write(b)
	}
	return s.memory.Write(b)
}

// reader rewinds the staging buffer so its contents can be read back.
func (s *archiveStage) reader() (io.Reader, error) {
	if s.file != nil {
		_, err := s.file.Seek(0, io.SeekStart)
		return s.file, err
	}
	return bytes.NewReader(s.memory.Bytes()), nil
}

// Close releases the staging buffer, removing any temp file.
func (s *archiveStage) Close() error {
	if s.file == nil {
		return nil
	}
	name := s.file.Name()
	return errors.Join(s.file.Close(), os.Remove(name))
}

// stagedReader pairs a stage reader with the stage's cleanup.
type stagedReader struct {
	io.Reader
	stage *archiveStage
}

// Close releases the underlying stage.
func (r *stagedReader) Close() error { return r.stage.Close() }

// budgetWriter enforces a byte budget and hashes every byte written.
type budgetWriter struct {
	ctx        context.Context
	w          io.Writer
	hash       hash.Hash
	max, total int64
}

// Write writes b unless the budget is exhausted, updating the running hash.
func (w *budgetWriter) Write(b []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if w.max > 0 && int64(len(b)) > w.max-w.total {
		return 0, ErrTransferBudget
	}
	n, err := w.w.Write(b)
	w.total += int64(n)
	_, _ = w.hash.Write(b[:n])
	return n, err
}

// pacedReader throttles a reader to a configured bytes-per-second rate.
type pacedReader struct {
	ctx         context.Context
	r           io.Reader
	rate, total int64
	start       time.Time
}

// Read returns at most 64 KiB per call, delaying until the cumulative byte
// count is within the configured rate.
func (r *pacedReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if len(b) > 64<<10 {
		b = b[:64<<10]
	}
	if r.rate > 0 && r.total > 0 {
		due := time.Duration(float64(r.total) / float64(r.rate) * float64(time.Second))
		delay := due - time.Since(r.start)
		if delay > 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-r.ctx.Done():
				return 0, r.ctx.Err()
			case <-timer.C:
			}
		}
	}
	n, err := r.r.Read(b)
	r.total += int64(n)
	return n, err
}

// PaceReader bounds streaming transfer rate and reacts to cancellation. It
// permits an initial chunk; the following chunk waits for its byte budget.
func PaceReader(ctx context.Context, r io.Reader, o TransferOptions) io.Reader {
	return &pacedReader{ctx: ctx, r: r, rate: o.BytesPerSecond, start: time.Now()}
}

// OpenRecoveryArchive streams a snapshot of the primary's committed state as a
// recovery archive. A non-nil anchor must prove the target's committed prefix.
func (n *Node) OpenRecoveryArchive(ctx context.Context, anchor *RecoveryAnchor, o TransferOptions) (Archive, io.ReadCloser, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	var archive Archive
	if err := o.Validate(); err != nil {
		return archive, nil, err
	}
	if err := ctx.Err(); err != nil {
		return archive, nil, err
	}
	if err := n.storageAvailable(); err != nil {
		return archive, nil, err
	}
	if n.image.Role != rivulet.Primary {
		return archive, nil, E(NotPrimary, "archive source must be primary")
	}
	if n.image.PendingConfiguration != "" && (anchor == nil || anchor.Operation != n.image.PendingConfiguration) {
		return archive, nil, E(Conflict, "archive configuration operation differs")
	}
	if anchor != nil {
		a := *anchor
		if a.Group != n.image.Group || a.Epoch != n.image.Epoch || a.Node == n.image.ID || a.Operation == "" || a.Committed > n.image.Commit {
			return archive, nil, E(Conflict, "invalid archive recovery anchor")
		}
		// An empty target has no committed data to overwrite. Nonempty targets
		// must prove their exact committed prefix, including compacted boundaries.
		if a.Committed != 0 || a.Digest != "" {
			d, ok := n.digestAt(a.Committed)
			if !ok || d != a.Digest {
				return archive, nil, E(Conflict, "cannot prove target committed prefix")
			}
		}
		anchor = &a
	}
	cut := n.image.Commit
	var epoch uint64
	var digest string
	if cut > 0 {
		var ok bool
		digest, ok = n.digestAt(cut)
		if !ok {
			return archive, nil, E(InDoubt, "committed archive boundary unavailable")
		}
		if cut == n.image.Base {
			epoch = n.image.BaseEpoch
		} else {
			e, err := n.entry(cut)
			if err != nil {
				return archive, nil, err
			}
			epoch = e.Epoch
		}
	}
	stage, err := stageArchive(persistent(n.options))
	if err != nil {
		return archive, nil, err
	}
	success := false
	defer func() {
		if !success {
			_ = stage.Close()
		}
	}()
	w := &budgetWriter{ctx: ctx, w: stage, hash: sha256.New(), max: o.MaxBytes}
	if sm, ok := n.machine.(StreamMachine); ok {
		err = sm.WriteSnapshot(w)
	} else {
		var b []byte
		b, err = n.machine.Snapshot()
		if err == nil {
			_, err = w.Write(b)
		}
	}
	if err != nil {
		return archive, nil, err
	}
	reader, err := stage.reader()
	if err != nil {
		return archive, nil, err
	}
	archive = Archive{Origin: n.image.RestoredArchive, Format: 1, Source: n.image.ID, Group: n.image.Group, Epoch: n.image.Epoch, Anchor: anchor, Checkpoint: Checkpoint{Index: cut, Epoch: epoch, Digest: digest, Streamed: true, Size: w.total, Checksum: hex.EncodeToString(w.hash.Sum(nil))}}
	success = true
	return archive, &stagedReader{Reader: reader, stage: stage}, nil
}

// validateArchive checks the public framing of an archive before any state or
// files are allocated for it.
func validateArchive(a Archive, o TransferOptions) error {
	if err := o.Validate(); err != nil {
		return err
	}
	c := a.Checkpoint
	if a.Origin != "" {
		if len(a.Origin) != 64 {
			return E(Invalid, "invalid archive origin")
		}
		if _, err := hex.DecodeString(a.Origin); err != nil {
			return err
		}
	}
	if a.Format != 1 || a.Source == "" || a.Group == "" || a.Epoch == 0 || !c.Streamed || c.State != nil || c.Size < 1 || c.Size == int64(^uint64(0)>>1) || len(c.Checksum) != 64 || c.Epoch > a.Epoch {
		return E(Invalid, "invalid recovery archive")
	}
	if _, err := hex.DecodeString(c.Checksum); err != nil {
		return err
	}
	if c.Index > 0 && (c.Epoch == 0 || len(c.Digest) != 64) {
		return E(Invalid, "invalid archive checkpoint boundary")
	}
	if c.Index == 0 && (c.Epoch != 0 || c.Digest != "") {
		return E(Invalid, "invalid empty archive boundary")
	}
	if o.MaxBytes > 0 && c.Size > o.MaxBytes {
		return ErrTransferBudget
	}
	return nil
}

// ValidateArchive validates public framing before allocating state or files.
func ValidateArchive(a Archive, o TransferOptions) error { return validateArchive(a, o) }

// InstallRecoveryArchive installs an archive on this recovering node after
// verifying its rejoin anchor and committed prefix.
func (n *Node) InstallRecoveryArchive(ctx context.Context, a Archive, reader io.Reader, o TransferOptions) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := validateArchive(a, o); err != nil {
		return err
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	anchor := a.Anchor
	if anchor == nil || n.image.Role != rivulet.Recovering || anchor.Node != n.image.ID || anchor.Group != n.image.Group || a.Group != n.image.Group || anchor.Operation != n.image.RejoinID || anchor.Epoch != n.image.Epoch || a.Epoch != n.image.Epoch || anchor.Committed != n.image.Commit || a.Source == n.image.ID || a.Checkpoint.Index < anchor.Committed {
		return E(Conflict, "recovery archive target/authority mismatch")
	}
	if d, ok := n.digestAt(anchor.Committed); !ok || d != anchor.Digest {
		return E(Conflict, "target committed prefix changed")
	}
	return n.installArchive(ctx, a, reader, o)
}

// restoreIdentity derives the idempotent identity of an archive, used to
// recognize a previously completed restore.
func restoreIdentity(a Archive) string {
	b := fmt.Sprintf("%s/%s/%d/%d/%s", a.Group, a.Source, a.Epoch, a.Checkpoint.Index, a.Checkpoint.Checksum)
	return StateChecksum([]byte(b))
}

// RestoreArchive requires an empty target in a strictly newer deployment epoch.
// It cannot overwrite a live or previously committed replica.
func (n *Node) RestoreArchive(ctx context.Context, a Archive, reader io.Reader, o TransferOptions) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := validateArchive(a, o); err != nil {
		return err
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	identity := restoreIdentity(a)
	if a.Group == n.image.Group && n.image.Epoch > a.Epoch && n.image.RestoredArchive == identity {
		return nil
	}
	if a.Group != n.image.Group || n.image.Epoch <= a.Epoch || n.image.Commit != 0 || n.last() != 0 || (n.image.Role != rivulet.Primary && n.image.Role != rivulet.Follower) {
		return E(Conflict, "restore needs an empty replica in a newer epoch")
	}
	a.Origin = identity
	return n.installArchive(ctx, a, reader, o)
}

// installArchive stages and verifies an archive payload, restores a new state
// machine from it, and installs the resulting log state.
func (n *Node) installArchive(ctx context.Context, a Archive, reader io.Reader, o TransferOptions) error {
	if n.election != nil {
		return E(Invalid, "consensus recovery requires consensus snapshots")
	}
	if n.options.LogStore == nil {
		return E(Invalid, "archive installation requires incremental log")
	}
	stage, err := stageArchive(persistent(n.options))
	if err != nil {
		return err
	}
	defer stage.Close()
	w := &budgetWriter{ctx: ctx, w: stage, hash: sha256.New(), max: a.Checkpoint.Size}
	if _, err = io.CopyBuffer(w, io.LimitReader(PaceReader(ctx, reader, o), a.Checkpoint.Size+1), make([]byte, 64<<10)); err != nil {
		return err
	}
	if w.total != a.Checkpoint.Size || hex.EncodeToString(w.hash.Sum(nil)) != a.Checkpoint.Checksum {
		return fmt.Errorf("%w: recovery archive checksum/size", ErrCorruptLog)
	}
	m := n.options.NewStateMachine()
	if m == nil {
		return E(Invalid, "nil state machine")
	}
	installed := false
	defer func() {
		if !installed {
			discardMachine(m)
		}
	}()
	input, err := stage.reader()
	if err != nil {
		return err
	}
	if err = restoreStream(m, input, a.Checkpoint); err != nil {
		return err
	}
	meta := n.image.metadata()
	meta.Commit = a.Checkpoint.Index
	meta.RestoredArchive = a.Origin
	state := LogState{Metadata: meta, Checkpoint: a.Checkpoint}
	if state.Checkpoint.Index == 0 {
		// Empty archives must match the selected factory's initial state, since
		// index zero cannot carry a recovery checkpoint in the log format.
		initial := n.options.NewStateMachine()
		if initial == nil {
			return E(Invalid, "nil initial state machine")
		}
		defer discardMachine(initial)
		initialHash := sha256.New()
		initialCount := &countWriter{w: initialHash}
		if sm, ok := initial.(StreamMachine); ok {
			err = sm.WriteSnapshot(initialCount)
		} else {
			var b []byte
			b, err = initial.Snapshot()
			if err == nil {
				_, err = initialCount.Write(b)
			}
		}
		if err != nil {
			return err
		}
		if initialCount.n != a.Checkpoint.Size || hex.EncodeToString(initialHash.Sum(nil)) != a.Checkpoint.Checksum {
			return E(Conflict, "empty archive differs from model initial state")
		}
		state.Checkpoint = Checkpoint{}
	}
	input, err = stage.reader()
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if log, ok := n.options.LogStore.(StreamLogStore); ok && state.Checkpoint.Index > 0 {
		err = log.InstallStream(state, input)
	} else {
		if state.Checkpoint.Index > 0 {
			state.Checkpoint.State, err = io.ReadAll(input)
			if err != nil {
				return err
			}
			state.Checkpoint.Streamed = false
			state.Checkpoint.Size = 0
		}
		err = n.options.LogStore.Install(state)
	}
	if err != nil {
		n.failed = err
		return err
	}
	discardMachine(n.machine)
	n.machine = m
	n.image = imageFromLog(state)
	n.tail = state.Checkpoint.Index
	n.clearCache()
	n.persisted = n.last()
	n.persistedMeta = state.Metadata
	installed = true
	return nil
}
