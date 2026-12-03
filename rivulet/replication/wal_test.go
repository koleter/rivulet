package replication_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/koleter/rivulet"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
)

func walNode(t *testing.T, o r.Options) *r.Node {
	t.Helper()
	if o.LogStore == nil {
		o.LogStore = r.NewMemoryLog()
	}
	o.NewStateMachine = counter.New
	n, err := r.OpenStorageForTest(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}
func openLog(t *testing.T, path string) r.LogStore {
	t.Helper()
	log, err := r.OpenFileLog(r.FileLogOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	return log
}

type observedPeer struct {
	mu        sync.Mutex
	node      *r.Node
	offline   bool
	frames    []int
	snapshots int
}

func (p *observedPeer) Sync(ctx context.Context, f r.Frame) ([]r.Receipt, error) {
	p.mu.Lock()
	n, offline := p.node, p.offline
	if !f.Probe {
		p.frames = append(p.frames, len(f.Entries))
	}
	if f.Snapshot != nil {
		p.snapshots++
	}
	p.mu.Unlock()
	if offline {
		return nil, errors.New("partitioned")
	}
	return n.Sync(ctx, f)
}
func (p *observedPeer) set(n *r.Node, offline bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.node = n
	p.offline = offline
}

func TestIncrementalBatchesAndRestartedReceiver(t *testing.T) {
	ctx := context.Background()
	f := walNode(t, r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower})
	peer := &observedPeer{node: f}
	p := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, Members: []string{"f"}, Downstream: []r.Peer{peer}, BatchEntries: 3})
	for i := 0; i < 20; i++ {
		if _, err := p.Execute(ctx, payload(fmt.Sprint(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if value(t, f) != 20 {
		t.Fatal("catch-up lost data")
	}
	peer.mu.Lock()
	for _, size := range peer.frames {
		if size > 3 {
			t.Fatal("unbounded delta", size)
		}
	}
	peer.frames = nil
	peer.mu.Unlock()
	if _, err := p.Execute(ctx, payload("next", 1)); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	peer.mu.Lock()
	sent := 0
	for _, size := range peer.frames {
		sent += size
	}
	peer.mu.Unlock()
	if sent != 1 {
		t.Fatalf("resent history instead of one missing entry: %d", sent)
	}
	if err := p.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if p.Status().Checkpoint != 21 {
		t.Fatal(p.Status())
	}
	_ = f.Close()
	f = walNode(t, r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower})
	peer.set(f, false)
	if _, err := p.Execute(ctx, payload("after-reset", 1)); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if value(t, f) != 22 || f.Status().Checkpoint != 21 {
		t.Fatal("snapshot fallback failed", f.Status())
	}
	peer.mu.Lock()
	snapshots := peer.snapshots
	peer.mu.Unlock()
	if snapshots != 1 {
		t.Fatal("missing snapshot transfer", snapshots)
	}
}

func TestCheckpointBlocksOfflineReplicaAndRejectsStaleBackup(t *testing.T) {
	ctx := context.Background()
	log := r.NewMemoryLog()
	f := walNode(t, r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower, LogStore: log})
	peer := &observedPeer{node: f}
	p := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, Members: []string{"f"}, Downstream: []r.Peer{peer}, AckPolicy: r.All{}, AckCondition: r.Applied{}})
	if _, err := p.Execute(ctx, payload("one", 1)); err != nil {
		t.Fatal(err)
	}
	old, err := log.Load()
	if err != nil {
		t.Fatal(err)
	}
	peer.set(f, true)
	if err = p.Checkpoint(ctx); err == nil || p.Status().Checkpoint != 0 {
		t.Fatal("collected with offline member", err)
	}
	peer.set(f, false)
	if _, err = p.Execute(ctx, payload("two", 1)); err != nil {
		t.Fatal(err)
	}
	if err = p.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	stale := r.NewMemoryLog()
	if err = stale.Install(old); err != nil {
		t.Fatal(err)
	}
	f = walNode(t, r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower, LogStore: stale})
	peer.set(f, false)
	if err = p.Flush(ctx); err == nil {
		t.Fatal("silently replaced unproven committed prefix")
	}
	if value(t, f) != 1 {
		t.Fatal("stale data mutated after refused recovery")
	}
}

func TestCascadingIncrementalCatchup(t *testing.T) {
	ctx := context.Background()
	f2 := walNode(t, r.Options{ID: "f2", Group: "g", Epoch: 1, Role: rivulet.Follower})
	leaf := &observedPeer{node: f2}
	f1 := walNode(t, r.Options{ID: "f1", Group: "g", Epoch: 1, Role: rivulet.Follower, Members: []string{"f2"}, Downstream: []r.Peer{leaf}, BatchEntries: 2})
	p := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, Members: []string{"f1", "f2"}, Downstream: []r.Peer{f1}, AckPolicy: r.All{}, AckCondition: r.Applied{}, BatchEntries: 2})
	for i := 0; i < 5; i++ {
		if _, err := p.Execute(ctx, payload(fmt.Sprint(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f1.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	f2 = walNode(t, r.Options{ID: "f2", Group: "g", Epoch: 1, Role: rivulet.Follower})
	leaf.set(f2, false)
	if _, err := p.Execute(ctx, payload("next", 1)); err != nil {
		t.Fatal(err)
	}
	if value(t, f2) != 6 {
		t.Fatal("cascade did not recover descendant independently")
	}
	leaf.mu.Lock()
	defer leaf.mu.Unlock()
	if leaf.snapshots != 1 {
		t.Fatal("descendant snapshot fallback missing")
	}
}

func TestFileLogGrowthRecoveryAndChecksums(t *testing.T) {
	path := filepath.Join(t.TempDir(), "g.wal")
	ctx := context.Background()
	p := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: openLog(t, path), AckCondition: r.Durable{}})
	for i := 0; i < 80; i++ {
		if _, err := p.Execute(ctx, payload(fmt.Sprint(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.Execute(ctx, payload("next", 1)); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if growth := after.Size() - before.Size(); growth > 4096 {
		t.Fatal("full image rewritten into WAL", growth)
	}
	if err = p.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	compacted, _ := os.Stat(path)
	if compacted.Size() >= after.Size() {
		t.Fatal("checkpoint did not reclaim WAL")
	}
	_ = p.Close()
	// A killed append may leave a physically incomplete final record.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write([]byte{0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	p = walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: openLog(t, path)})
	if value(t, p) != 81 || p.Status().Checkpoint != 81 {
		t.Fatal("checkpoint recovery lost committed state")
	}
	if _, err = p.Execute(ctx, payload("post-checkpoint", 2)); err != nil {
		t.Fatal(err)
	}
	_ = p.Close()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] ^= 1
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = r.OpenFileLog(r.FileLogOptions{Path: path}); !errors.Is(err, r.ErrCorruptLog) {
		t.Fatal("corruption not identified", err)
	}
}

type failingLog struct {
	r.LogStore
	fail bool
}

type writeFaultLog struct {
	r.LogStore
	phase string
}

func (s *writeFaultLog) Append(entries []r.Entry) error {
	if s.phase == "append" {
		return errors.New("injected append failure")
	}
	return s.LogStore.Append(entries)
}
func (s *writeFaultLog) SaveMetadata(m r.LogMetadata) error {
	if s.phase == "metadata" {
		return errors.New("injected commit write failure")
	}
	return s.LogStore.SaveMetadata(m)
}
func (s *writeFaultLog) Install(state r.LogState) error {
	if s.phase == "checkpoint" {
		return errors.New("injected checkpoint replacement failure")
	}
	return s.LogStore.Install(state)
}
func TestFailedWritesAndCheckpointPreserveRecoveryEvidence(t *testing.T) {
	for _, phase := range []string{"append", "metadata", "checkpoint"} {
		t.Run(phase, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "g.wal")
			log := &writeFaultLog{LogStore: openLog(t, path)}
			n := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: log, AckCondition: r.Durable{}})
			if _, err := n.Execute(context.Background(), payload("one", 2)); err != nil {
				t.Fatal(err)
			}
			log.phase = phase
			var err error
			if phase == "checkpoint" {
				err = n.Checkpoint(context.Background())
			} else {
				_, err = n.Execute(context.Background(), payload("two", 7))
			}
			if err == nil || n.Status().Available {
				t.Fatal("storage failure left node writable", err)
			}
			status := n.Status()
			wantDurable := uint64(1)
			if phase == "metadata" {
				wantDurable = 2
			}
			if status.Durable != wantDurable || status.Committed != 1 {
				t.Fatal("failed storage advertised unconfirmed durability/decision", status)
			}
			_ = n.Close()
			n = walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: openLog(t, path)})
			if value(t, n) != 2 || n.Status().Checkpoint != 0 {
				t.Fatal("failed write or checkpoint destroyed prior decision", n.Status())
			}
		})
	}
}

func (s *failingLog) Sync() error {
	if s.fail {
		return errors.New("injected disk sync failure")
	}
	return s.LogStore.Sync()
}
func TestStorageFailureNeverAcknowledgesDurableWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "g.wal")
	log := &failingLog{LogStore: openLog(t, path)}
	n := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: log, AckCondition: r.Durable{}})
	log.fail = true
	if _, err := n.Execute(context.Background(), payload("uncertain", 1)); err == nil || n.Status().Available {
		t.Fatal("disk failure acknowledged")
	}
	if status := n.Status(); status.Received != 1 || status.Durable != 0 || status.Committed != 0 {
		t.Fatal("failed sync advertised durable intent", status)
	}
	if _, err := n.Execute(context.Background(), payload("more", 1)); err == nil {
		t.Fatal("failed node accepted another write")
	}
	_ = n.Close()
	n = walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: openLog(t, path)})
	if value(t, n) != 0 || n.Status().Last != 1 {
		t.Fatal("uncommitted intent became visible")
	}
	if _, err := n.Execute(context.Background(), payload("uncertain", 1)); err != nil {
		t.Fatal(err)
	}
	if value(t, n) != 1 {
		t.Fatal("unknown retry was not deduplicated")
	}
}

// The child exits only through Process.Kill: no Node.Close or deferred flush.
func TestWALCrashHelper(t *testing.T) {
	if os.Getenv("DBPLAN_WAL_CHILD") != "1" {
		return
	}
	var log r.LogStore
	var err error
	if os.Getenv("DBPLAN_WAL_SEGMENTED") == "1" {
		log, err = r.OpenSegmentedLog(r.SegmentedLogOptions{Path: os.Getenv("DBPLAN_WAL_PATH")})
	} else {
		log, err = r.OpenFileLog(r.FileLogOptions{Path: os.Getenv("DBPLAN_WAL_PATH")})
	}
	if err != nil {
		t.Fatal(err)
	}
	n, err := r.OpenStorageForTest(r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: log, NewStateMachine: counter.New, AckCondition: r.Durable{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = n.Execute(context.Background(), payload("durable", 9)); err != nil {
		t.Fatal(err)
	}
	fmt.Println("DURABLE")
	for {
		time.Sleep(time.Hour)
	}
}
func testAcknowledgedWALSurvivesProcessKill(t *testing.T, useSegments bool) {
	path := filepath.Join(t.TempDir(), "g.wal")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWALCrashHelper$")
	cmd.Env = append(os.Environ(), "DBPLAN_WAL_CHILD=1", "DBPLAN_WAL_PATH="+path)
	if useSegments {
		cmd.Env = append(cmd.Env, "DBPLAN_WAL_SEGMENTED=1")
	}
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
	if err != nil || line != "DURABLE\n" {
		t.Fatal("child did not reach durability barrier", line, err)
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	log := openRecoveryLog(t, path, useSegments)
	n := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: log})
	if value(t, n) != 9 {
		t.Fatal("acknowledged write lost after SIGKILL")
	}
	result, err := n.Execute(context.Background(), payload("durable", 9))
	if err != nil {
		t.Fatal(err)
	}
	var out counter.Result
	if err = json.Unmarshal(result.Data, &out); err != nil || out.Value != 9 {
		t.Fatal("dedup evidence lost", out, err)
	}
}

func openRecoveryLog(t *testing.T, path string, useSegments bool) r.LogStore {
	if useSegments {
		return segmented(t, path)
	}
	return openLog(t, path)
}
func TestAcknowledgedWALSurvivesProcessKill(t *testing.T) {
	t.Run("file", func(t *testing.T) { testAcknowledgedWALSurvivesProcessKill(t, false) })
	t.Run("segmented", func(t *testing.T) { testAcknowledgedWALSurvivesProcessKill(t, true) })
}
