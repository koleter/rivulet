package replication_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/koleter/rivulet"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
)

func segmented(t *testing.T, path string) r.LogStore {
	t.Helper()
	s, err := r.OpenSegmentedLog(r.SegmentedLogOptions{Path: path, SegmentBytes: 1500})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Load is deliberately forbidden: replay, shipping, role changes and checkpoint
// must use indexed reads rather than accidentally reconstructing the history.
type boundedLog struct {
	r.IndexedLogStore
	maxRead uint64
}

func (s *boundedLog) Load() (r.LogState, error) {
	return r.LogState{}, errors.New("unbounded Load forbidden")
}
func (s *boundedLog) Read(first, end uint64) ([]r.Entry, error) {
	if end-first > s.maxRead {
		return nil, fmt.Errorf("read exceeds budget: %d", end-first)
	}
	return s.IndexedLogStore.Read(first, end)
}

func TestSegmentedBoundedReplicationRecoveryAndCheckpoint(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "p")
	store := segmented(t, path)
	bounded := &boundedLog{IndexedLogStore: store.(r.IndexedLogStore), maxRead: 16}
	f := walNode(t, r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower, LogStore: segmented(t, filepath.Join(t.TempDir(), "f")), CacheEntries: 3, CacheBytes: 1024})
	peer := &observedPeer{node: f}
	p := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: bounded, CacheEntries: 5, CacheBytes: 1500, BatchEntries: 4, BatchBytes: 60, Members: []string{"f"}, Downstream: []r.Peer{peer}})
	for i := 0; i < 120; i++ {
		if _, err := p.Execute(ctx, payload(fmt.Sprint(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if value(t, f) != 120 {
		t.Fatal("catchup lost data")
	}
	stats := p.Resources()
	if !stats.Indexed || stats.CachedEntries > 5 || stats.CachedBytes > 1500 {
		t.Fatal("unbounded node cache", stats)
	}
	files, err := filepath.Glob(filepath.Join(path, "segment-*.idx"))
	if err != nil || len(files) < 2 {
		t.Fatal("missing segment rotation", files, err)
	}
	_ = p.Close()
	store = segmented(t, path)
	p = walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: &boundedLog{IndexedLogStore: store.(r.IndexedLogStore), maxRead: 16}, CacheEntries: 5, CacheBytes: 1500, BatchEntries: 4, Members: []string{"f"}, Downstream: []r.Peer{peer}})
	if value(t, p) != 120 || p.Resources().ReplayEntries != 120 {
		t.Fatal("streamed replay failed", p.Resources())
	}
	peer.set(f, true)
	if err := p.Checkpoint(ctx); err == nil {
		t.Fatal("GC ignored offline member")
	}
	peer.set(f, false)
	if err := p.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if p.Status().Checkpoint != 120 {
		t.Fatal(p.Status())
	}
	files, _ = filepath.Glob(filepath.Join(path, "segment-*"))
	if len(files) != 0 {
		t.Fatal("checkpoint left obsolete segments", files)
	}
	_ = p.Close()
	p = walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: segmented(t, path)})
	if value(t, p) != 120 || p.Resources().ReplayEntries != 0 {
		t.Fatal("checkpoint replay was not bounded", p.Resources())
	}
	if _, err := p.Execute(ctx, payload("after-checkpoint", 2)); err != nil {
		t.Fatal(err)
	}
	if value(t, p) != 122 {
		t.Fatal("post-checkpoint append failed")
	}
}

func TestRecoveryBudgetPreservesLog(t *testing.T) {
	path := t.TempDir()
	n := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: segmented(t, path)})
	for i := 0; i < 8; i++ {
		if _, err := n.Execute(context.Background(), payload(fmt.Sprint(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	_ = n.Close()
	for _, budget := range []r.RecoveryBudget{{MaxEntries: 3}, {MaxBytes: 1}, {Timeout: time.Nanosecond}} {
		store := segmented(t, path)
		if _, err := r.OpenStorageForTest(r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: store, NewStateMachine: counter.New, Recovery: budget}); !errors.Is(err, r.ErrRecoveryBudget) {
			t.Fatal("ignored recovery budget", budget)
		}
		_ = store.Close()
	}
	n = walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: segmented(t, path)})
	if value(t, n) != 8 {
		t.Fatal("budget rejection changed recovery evidence")
	}
}

func TestSegmentedUnpublishedTailAndCorruption(t *testing.T) {
	path := t.TempDir()
	store := segmented(t, path)
	n := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: store})
	if _, err := n.Execute(context.Background(), payload("one", 2)); err != nil {
		t.Fatal(err)
	}
	state, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	e := state.Entries[0]
	e.LSN = 2
	e.Previous = e.Digest
	e.Digest = "bad"
	if err = store.Append([]r.Entry{e}); err == nil {
		t.Fatal("accepted corrupt append")
	}
	// A valid uncommitted suffix is copied from a donor and never Sync'ed.
	donor := walNode(t, r.Options{ID: "d", Group: "g", Epoch: 1, Role: rivulet.Primary})
	if _, err = donor.Execute(context.Background(), payload("one", 2)); err != nil {
		t.Fatal(err)
	}
	if _, err = donor.Execute(context.Background(), payload("two", 3)); err != nil {
		t.Fatal(err)
	}
	b, err := donor.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var image struct{ Entries []r.Entry }
	if err = json.Unmarshal(b, &image); err != nil {
		t.Fatal(err)
	}
	if err = store.Append(image.Entries[1:]); err != nil {
		t.Fatal(err)
	}
	_ = n.Close()
	store = segmented(t, path)
	h, err := store.(r.IndexedLogStore).Head()
	if err != nil || h.LastIndex != 1 || h.Metadata.Commit != 1 {
		t.Fatal("unpublished tail became recovery evidence", h, err)
	}
	_ = store.Close()
	files, _ := filepath.Glob(filepath.Join(path, "segment-*.idx"))
	if len(files) == 0 {
		t.Fatal("no index")
	}
	if err = os.WriteFile(files[0], make([]byte, 8), 0600); err != nil {
		t.Fatal(err)
	}
	// Index zero is valid for the first entry; corrupt its data instead.
	dataPath := files[0][:len(files[0])-4]
	b, err = os.ReadFile(dataPath)
	if err != nil {
		t.Fatal(err)
	}
	b[50] ^= 1
	if err = os.WriteFile(dataPath, b, 0600); err != nil {
		t.Fatal(err)
	}
	store = segmented(t, path)
	if _, err = r.OpenStorageForTest(r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: store, NewStateMachine: counter.New}); !errors.Is(err, r.ErrCorruptLog) {
		t.Fatal("data corruption not rejected", err)
	}
	_ = store.Close()
}

func TestThresholdCheckpointRespectsAllMembers(t *testing.T) {
	ctx := context.Background()
	f := walNode(t, r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower})
	peer := &observedPeer{node: f, offline: true}
	p := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, CheckpointEntries: 2, Members: []string{"f"}, Downstream: []r.Peer{peer}})
	for i := 0; i < 2; i++ {
		if _, err := p.Execute(ctx, payload(fmt.Sprint(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Maintain(ctx); err == nil || p.Status().Checkpoint != 0 {
		t.Fatal("threshold GC ignored offline member", err)
	}
	peer.set(f, false)
	if err := p.Maintain(ctx); err != nil {
		t.Fatal(err)
	}
	if p.Status().Checkpoint != 2 || value(t, f) != 2 {
		t.Fatal("threshold checkpoint failed", p.Status())
	}
}

func TestLogLimitAllowsSafeCheckpointAndRetry(t *testing.T) {
	ctx := context.Background()
	n := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: segmented(t, t.TempDir()), MaxLogEntries: 2, CheckpointEntries: 2})
	for i := 0; i < 2; i++ {
		if _, err := n.Execute(ctx, payload(fmt.Sprint(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := n.Execute(ctx, payload("three", 1)); err == nil || !n.Status().Available || n.Status().Last != 2 {
		t.Fatal("log limit did not reject before append", err, n.Status())
	}
	if err := n.Maintain(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Execute(ctx, payload("three", 1)); err != nil {
		t.Fatal(err)
	}
	if value(t, n) != 3 {
		t.Fatal("retry after checkpoint failed")
	}
}

type blockCommitLog struct{ r.IndexedLogStore }

func (s blockCommitLog) SaveMetadata(m r.LogMetadata) error {
	if m.Commit > 1 {
		fmt.Println("PRECOMMIT")
		for {
			time.Sleep(time.Hour)
		}
	}
	return s.IndexedLogStore.SaveMetadata(m)
}

func TestSegmentedCrashHelper(t *testing.T) {
	if os.Getenv("DBPLAN_SEGMENTED_CHILD") != "1" {
		return
	}
	store, err := r.OpenSegmentedLog(r.SegmentedLogOptions{Path: os.Getenv("DBPLAN_SEGMENTED_PATH"), SegmentBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	log := blockCommitLog{store.(r.IndexedLogStore)}
	n, err := r.OpenStorageForTest(r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: log, NewStateMachine: counter.New, AckCondition: r.Durable{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = n.Execute(context.Background(), payload("one", 1)); err != nil {
		t.Fatal(err)
	}
	_, _ = n.Execute(context.Background(), payload("pending", 9))
	t.Fatal("helper did not stop before commit publication")
}

func TestSegmentedKillBeforeCommitAndEpochTruncation(t *testing.T) {
	path := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSegmentedCrashHelper$")
	cmd.Env = append(os.Environ(), "DBPLAN_SEGMENTED_CHILD=1", "DBPLAN_SEGMENTED_PATH="+path)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "PRECOMMIT\n" {
		t.Fatal("helper did not reach durable pending tail", line, err)
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	n := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: segmented(t, path)})
	if value(t, n) != 1 || n.Status().Last != 2 || n.Status().Committed != 1 {
		t.Fatal("uncommitted tail became visible", n.Status())
	}
	if err = n.ChangeRole(2, rivulet.Primary, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = n.Execute(ctx, payload("replacement", 3)); err != nil {
		t.Fatal(err)
	}
	_ = n.Close()
	files, err := filepath.Glob(filepath.Join(path, "segment-*.idx"))
	if err != nil || len(files) != 2 {
		t.Fatal("truncated epoch left an obsolete segment", files, err)
	}
	n = walNode(t, r.Options{ID: "p", Group: "g", Epoch: 2, Role: rivulet.Primary, LogStore: segmented(t, path)})
	if value(t, n) != 4 || n.Status().Last != 2 {
		t.Fatal("epoch truncation lost the retained prefix or revived the old tail", n.Status())
	}
}

func TestSegmentedRejectsManifestAndIndexCorruption(t *testing.T) {
	for _, target := range []string{"manifest", "index"} {
		t.Run(target, func(t *testing.T) {
			path := t.TempDir()
			n := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: segmented(t, path)})
			if _, err := n.Execute(context.Background(), payload("one", 2)); err != nil {
				t.Fatal(err)
			}
			_ = n.Close()
			if target == "manifest" {
				file := filepath.Join(path, "MANIFEST")
				b, err := os.ReadFile(file)
				if err != nil {
					t.Fatal(err)
				}
				b[len(b)-1] ^= 1
				if err = os.WriteFile(file, b, 0600); err != nil {
					t.Fatal(err)
				}
				if _, err = r.OpenSegmentedLog(r.SegmentedLogOptions{Path: path}); !errors.Is(err, r.ErrCorruptLog) {
					t.Fatal("corrupt manifest accepted", err)
				}
			} else {
				files, _ := filepath.Glob(filepath.Join(path, "segment-*.idx"))
				if len(files) == 0 {
					t.Fatal("no index")
				}
				if err := os.WriteFile(files[0], bytes.Repeat([]byte{255}, 8), 0600); err != nil {
					t.Fatal(err)
				}
				store := segmented(t, path)
				defer store.Close()
				if _, err := r.OpenStorageForTest(r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: store, NewStateMachine: counter.New}); !errors.Is(err, r.ErrCorruptLog) {
					t.Fatal("corrupt index accepted", err)
				}
			}
		})
	}
}
