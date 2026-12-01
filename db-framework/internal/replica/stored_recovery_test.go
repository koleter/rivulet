package replica

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	core "dbplan/framework/api"
	"dbplan/framework/internal/transport"
	"dbplan/storage"
	r "github.com/koleter/rivulet/replication"
)

type commitFault struct {
	r.IndexedLogStore
	fail bool
}

func (s *commitFault) SaveMetadata(m r.LogMetadata) error {
	if s.fail && m.Commit > 1 {
		return errors.New("commit boundary publication failed")
	}
	return s.IndexedLogStore.SaveMetadata(m)
}

func TestApplicationCacheAheadOfCommitIsNeverTrusted(t *testing.T) {
	ctx := context.Background()
	engine := storage.NewMemory()
	defer engine.Close()
	path := t.TempDir()
	log, err := r.OpenSegmentedLog(r.SegmentedLogOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	fault := &commitFault{IndexedLogStore: log.(r.IndexedLogStore)}
	n, err := New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary, LogStore: fault}, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = core.Call(ctx, n, core.Command{Op: "rollback", ID: "one"}); err != nil {
		t.Fatal(err)
	}
	fault.fail = true
	if _, err = n.Execute(ctx, core.Command{Op: "rollback", ID: "two"}); err == nil || n.Status().Available {
		t.Fatal("failed commit boundary left node serving", err)
	}
	_ = n.Close()
	log, err = r.OpenSegmentedLog(r.SegmentedLogOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	n, err = New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary, LogStore: log}, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if _, err = core.Call(ctx, n, core.Command{Op: "branch_status", ID: "two"}); err == nil {
		t.Fatal("uncommitted application cache became visible after restart")
	}
	if _, err = core.Call(ctx, n, core.Command{Op: "branch_status", ID: "one"}); err != nil {
		t.Fatal(err)
	}
	if _, err = core.Call(ctx, n, core.Command{Op: "rollback", ID: "two"}); err != nil {
		t.Fatal("pending tail could not be completed idempotently", err)
	}
}

func TestLargeCheckpointStreamsOverHTTPAndRestarts(t *testing.T) {
	// This verifies a large durable archive, not a throughput target. Allow
	// race instrumentation and concurrent fsync integration tests on slower disks.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dir := t.TempDir()
	open := func(id string) storage.Engine {
		t.Helper()
		e, err := storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(dir, id+".db")})
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	engine := open("p")
	defer func() { _ = engine.Close() }()
	p, err := New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary}, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	payload := bytes.Repeat([]byte("x"), 128<<10)
	for i := 0; i < 48; i++ {
		b := core.Branch{Participant: "g", Mutations: []core.Mutation{{Key: fmt.Sprint(i), Value: payload}}}
		if _, err = core.Call(ctx, p, core.Command{Op: "prepare", ID: fmt.Sprint(i), Branch: &b}); err != nil {
			t.Fatal(err)
		}
		if _, err = core.Call(ctx, p, core.Command{Op: "commit", ID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err = p.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	log, err := openEngineLog(engine, "g")
	if err != nil {
		t.Fatal(err)
	}
	head, err := log.(r.IndexedLogStore).Head()
	_ = log.Close()
	if err != nil || !head.Checkpoint.Streamed || head.Checkpoint.State != nil || head.Checkpoint.Size <= 16<<20 {
		t.Fatal("checkpoint body still resident or too small to exercise streaming", head.Checkpoint.Size, err)
	}
	// Restart with no full-state restore buffer. Reopening the engine log above
	// is read-only with respect to the active checkpoint and owns no engine close.
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
	if err = engine.Close(); err != nil {
		t.Fatal(err)
	}
	engine = open("p")
	p, err = New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary}, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	fEngine := open("f")
	defer fEngine.Close()
	f, err := New(Options{Options: r.Options{ID: "f", Group: "g", Epoch: 1, Role: Follower}, Engine: fEngine})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// Align this large-archive fixture's HTTP deadlines with its existing
	// end-to-end budget. Canonical validation and durable installation can take
	// longer than the transport's ordinary 30s RPC deadline under the race detector.
	deadline, _ := ctx.Deadline()
	server, err := transport.Start(transport.ServerOptions{Address: "127.0.0.1:0", Shards: map[string]transport.Replica{"g": f}, Middleware: func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			control := http.NewResponseController(w)
			if err := control.SetReadDeadline(deadline); err != nil {
				t.Errorf("set archive read deadline: %v", err)
				http.Error(w, "deadline unavailable", 500)
				return
			}
			if err := control.SetWriteDeadline(deadline); err != nil {
				t.Errorf("set archive write deadline: %v", err)
				http.Error(w, "deadline unavailable", 500)
				return
			}
			next.ServeHTTP(w, request)
		})
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(context.Background())
	peer := transport.NewClient(transport.ClientOptions{URLs: []string{server.URL()}, Shard: "g", HTTP: &http.Client{Timeout: 3 * time.Minute}})
	reader, err := pLogCheckpointReader(engine, head.Checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err = peer.SyncCheckpoint(ctx, r.CheckpointFrame{Group: "g", Epoch: 1, Checkpoint: head.Checkpoint}, reader); err != nil {
		t.Fatal(err)
	}
	result, err := f.Read(ctx, core.Command{Op: "get", Key: "47"}, 96)
	if err != nil || result.Error != nil || !bytes.Equal(result.Cell.Value, payload) {
		t.Fatal("streaming bootstrap lost data", err, result.Error)
	}
	if f.Status().Checkpoint != 96 {
		t.Fatal(f.Status())
	}
}

func pLogCheckpointReader(engine storage.Engine, c r.Checkpoint) (io.ReadCloser, error) {
	log, err := openEngineLog(engine, "g")
	if err != nil {
		return nil, err
	}
	reader, err := log.(r.StreamLogStore).OpenCheckpoint(c)
	if err != nil {
		_ = log.Close()
		return nil, err
	}
	return &ownedCheckpointReader{ReadCloser: reader, log: log}, nil
}

type ownedCheckpointReader struct {
	io.ReadCloser
	log r.LogStore
}

type swappedPeer struct {
	target  *Node
	streams int
}

func (s *swappedPeer) Sync(ctx context.Context, f r.Frame) ([]r.Receipt, error) {
	return s.target.Sync(ctx, f)
}
func (s *swappedPeer) SyncCheckpoint(ctx context.Context, f r.CheckpointFrame, reader io.Reader) ([]r.Receipt, error) {
	s.streams++
	return s.target.SyncCheckpoint(ctx, f, reader)
}

func TestIncrementalShippingBootstrapsEmptyReplicaWithStream(t *testing.T) {
	ctx := context.Background()
	pEngine := storage.NewMemory()
	defer pEngine.Close()
	fEngine := storage.NewMemory()
	defer fEngine.Close()
	f, err := New(Options{Options: r.Options{ID: "f", Group: "g", Epoch: 1, Role: Follower}, Engine: fEngine})
	if err != nil {
		t.Fatal(err)
	}
	peer := &swappedPeer{target: f}
	p, err := New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary, Members: []string{"f"}, Downstream: []r.Peer{peer}}, Engine: pEngine})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	b := core.Branch{Participant: "g", Mutations: []core.Mutation{{Key: "k", Value: []byte("v")}}}
	for _, c := range []core.Command{{Op: "prepare", ID: "one", Branch: &b}, {Op: "commit", ID: "one"}} {
		if _, err = core.Call(ctx, p, c); err != nil {
			t.Fatal(err)
		}
	}
	if err = p.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	empty := storage.NewMemory()
	defer empty.Close()
	f, err = New(Options{Options: r.Options{ID: "f", Group: "g", Epoch: 1, Role: Follower}, Engine: empty})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	peer.target = f
	if _, err = core.Call(ctx, p, core.Command{Op: "rollback", ID: "after"}); err != nil {
		t.Fatal(err)
	}
	if err = p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if peer.streams != 1 || f.Status().Checkpoint != 2 || f.Status().Committed != 3 {
		t.Fatal("stream bootstrap/catchup was not used", peer.streams, f.Status())
	}
	result, err := f.Read(ctx, core.Command{Op: "get", Key: "k"}, 3)
	if err != nil || result.Error != nil || string(result.Cell.Value) != "v" {
		t.Fatal(result, err)
	}
}

func TestCorruptExecutionCacheStopsServingAndRebuilds(t *testing.T) {
	ctx := context.Background()
	engine := storage.NewMemory()
	defer engine.Close()
	n, err := New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary}, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	b := core.Branch{Participant: "g", Mutations: []core.Mutation{{Key: "k", Value: []byte("v")}}}
	for _, c := range []core.Command{{Op: "prepare", ID: "tx", Branch: &b}, {Op: "commit", ID: "tx"}} {
		if _, err = core.Call(ctx, n, c); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := engine.Scan([]byte("execution/v2/"))
	if err != nil {
		t.Fatal(err)
	}
	changed := false
	for _, row := range rows {
		if bytes.HasSuffix(row.Key, []byte("/c/6b")) {
			value := bytes.Replace(row.Value, []byte(`"dg=="`), []byte(`"dw=="`), 1)
			if bytes.Equal(value, row.Value) {
				t.Fatal("test did not alter a valid JSON value")
			}
			if err = engine.Write([]storage.Update{{Key: row.Key, Value: value}}); err != nil {
				t.Fatal(err)
			}
			changed = true
		}
	}
	if !changed {
		t.Fatal("no materialized cell record")
	}
	if _, err = n.Execute(ctx, core.Command{Op: "get", Key: "k"}); err == nil || n.Status().Available {
		t.Fatal("corrupt cache was served", err)
	}
	_ = n.Close()
	n, err = New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary}, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	r, err := core.Call(ctx, n, core.Command{Op: "get", Key: "k"})
	if err != nil || string(r.Cell.Value) != "v" {
		t.Fatal("cache rebuild did not use authoritative committed log", r, err)
	}
}

func (r *ownedCheckpointReader) Close() error {
	err := r.ReadCloser.Close()
	_ = r.log.Close()
	return err
}
