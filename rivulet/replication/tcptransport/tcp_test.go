package tcptransport_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/internal/tcpwire"
	"github.com/koleter/rivulet/internal/testcert"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
	"github.com/koleter/rivulet/replication/example/kv"
	"github.com/koleter/rivulet/replication/tcptransport"
)

// This test adapter converts streams to the memory log's inline checkpoint
// format, allowing transport/core tests without platform directory fsync.
type memoryStreamLog struct {
	r.LogStore
	data []byte
}

func (s *memoryStreamLog) InstallStream(state r.LogState, reader io.Reader) error {
	b, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	if int64(len(b)) != state.Checkpoint.Size || r.StateChecksum(b) != state.Checkpoint.Checksum {
		return fmt.Errorf("invalid test stream")
	}
	state.Checkpoint.Streamed = false
	state.Checkpoint.Size = 0
	state.Checkpoint.State = b
	if err = s.LogStore.Install(state); err != nil {
		return err
	}
	s.data = b
	return nil
}
func (s *memoryStreamLog) OpenCheckpoint(r.Checkpoint) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(s.data)), nil
}

func TestStreamedCheckpointOverMTLS(t *testing.T) {
	ctx := context.Background()
	sourceLog := r.NewMemoryLog()
	p := newNode(t, r.Options{ID: "p", Role: rivulet.Primary, LogStore: sourceLog})
	command, _ := json.Marshal(counter.Command{ID: "one", Delta: 17})
	if _, err := p.Execute(ctx, command); err != nil {
		t.Fatal(err)
	}
	if err := p.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	state, err := sourceLog.Load()
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := state.Checkpoint
	image := bytes.Clone(checkpoint.State)
	checkpoint.State = nil
	checkpoint.Streamed = true
	checkpoint.Size = int64(len(image))
	f := newNode(t, r.Options{ID: "f", Role: rivulet.Follower, LogStore: &memoryStreamLog{LogStore: r.NewMemoryLog()}})
	a := testcert.New(t)
	c := client(t, start(t, f, a.Server(t, true), false), a.Client(t, true))
	acks, err := c.SyncCheckpoint(ctx, r.CheckpointFrame{Group: "g", Epoch: 1, Checkpoint: checkpoint}, bytes.NewReader(image))
	if err != nil || len(acks) != 1 || acks[0].Committed != 1 || !acks[0].Streaming {
		t.Fatal(acks, err)
	}
	result, err := c.Read(ctx, []byte("value"), 1)
	if err != nil {
		t.Fatal(err)
	}
	var value counter.Result
	if err = json.Unmarshal(result.Data, &value); err != nil || value.Value != 17 {
		t.Fatal(value, err)
	}
	corrupt := bytes.Clone(image)
	corrupt[len(corrupt)-1] ^= 1
	if _, err = c.SyncCheckpoint(ctx, r.CheckpointFrame{Group: "g", Epoch: 1, Checkpoint: checkpoint}, bytes.NewReader(corrupt)); err == nil {
		t.Fatal("corrupt checkpoint accepted")
	}
	if _, err = c.Status(ctx); err != nil {
		t.Fatal("failed stream poisoned connection", err)
	}
}

func newNode(t *testing.T, o r.Options) *r.Node {
	t.Helper()
	if o.Group == "" {
		o.Group = "g"
	}
	if o.Epoch == 0 {
		o.Epoch = 1
	}
	if o.LogStore == nil {
		o.LogStore = r.NewMemoryLog()
	}
	if o.NewStateMachine == nil {
		o.NewStateMachine = counter.New
	}
	n, err := r.New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}
func start(t *testing.T, n *r.Node, secure *tls.Config, recovery bool) *tcptransport.Server {
	t.Helper()
	s, err := tcptransport.Start(tcptransport.ServerOptions{Groups: map[string]*r.Node{"g": n}, TLSConfig: secure, AllowRejoin: recovery})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return s
}
func client(t *testing.T, s *tcptransport.Server, config *tls.Config) *tcptransport.Client {
	t.Helper()
	c := tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{s.URL()}, Group: "g", TLSConfig: config})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestIndependentTCPAndMTLSReplication(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "TCP"
		if encrypted {
			name = "mTLS"
		}
		t.Run(name, func(t *testing.T) {
			var serverConfig, clientConfig *tls.Config
			if encrypted {
				a := testcert.New(t)
				serverConfig = a.Server(t, true)
				clientConfig = a.Client(t, true)
			}
			f := newNode(t, r.Options{ID: "f", Role: rivulet.Follower})
			fc := client(t, start(t, f, serverConfig, false), clientConfig)
			p := newNode(t, r.Options{ID: "p", Role: rivulet.Primary, Members: []string{"f"}, Downstream: []r.Peer{fc}, AckPolicy: r.All{}, AckCondition: r.Applied{}})
			pc := client(t, start(t, p, serverConfig, false), clientConfig)
			ctx := context.Background()
			command, _ := json.Marshal(counter.Command{ID: "one", Delta: 11})
			if _, err := pc.Execute(ctx, command); err != nil {
				t.Fatal(err)
			}
			status, err := pc.Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range []*tcptransport.Client{pc, fc} {
				result, err := c.Read(ctx, []byte("value"), status.Committed)
				if err != nil {
					t.Fatal(err)
				}
				var out counter.Result
				if err = json.Unmarshal(result.Data, &out); err != nil || out.Value != 11 {
					t.Fatal(string(result.Data), err)
				}
			}
			if _, err := fc.Execute(ctx, command); err == nil {
				t.Fatal("follower accepted primary write")
			}
			if _, err := pc.Query(ctx, []byte("value")); err != nil {
				t.Fatal(err)
			}
			if err := pc.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if err := pc.Checkpoint(ctx); err != nil {
				t.Fatal(err)
			}
			image, err := pc.Snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			empty := newNode(t, r.Options{ID: "empty", Role: rivulet.Follower})
			ec := client(t, start(t, empty, serverConfig, false), clientConfig)
			if err = ec.Install(ctx, image); err != nil {
				t.Fatal(err)
			}
			if s, err := ec.Status(ctx); err != nil || s.Committed != status.Committed {
				t.Fatal(s, err)
			}
		})
	}
}

func TestExecuteDoesNotRetryUnknownOutcome(t *testing.T) {
	for _, code := range []string{string(r.InDoubt), "lost-reply", string(r.NotPrimary)} {
		t.Run(code, func(t *testing.T) {
			var first, second atomic.Int32
			fake := func(count *atomic.Int32, failure string) *tcpwire.Server {
				s, err := tcpwire.Start(tcpwire.ServerOptions{Handler: func(context.Context, tcpwire.Request) (tcpwire.Operation, error) {
					return func(io.Reader) (tcpwire.Reply, error) {
						count.Add(1)
						if failure == "lost-reply" {
							return tcpwire.Reply{Value: make(chan int)}, nil
						}
						if failure != "" {
							return tcpwire.Reply{}, &tcpwire.Error{Code: failure, Message: "outcome"}
						}
						return tcpwire.Reply{Value: r.Result{Data: []byte("ok")}}, nil
					}, nil
				}})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.Close(context.Background()) })
				return s
			}
			a, b := fake(&first, code), fake(&second, "")
			c := tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{a.URL(), b.URL()}, Group: "g"})
			defer c.Close()
			_, err := c.Execute(context.Background(), []byte("write"))
			if first.Load() != 1 {
				t.Fatal("first endpoint replayed", first.Load())
			}
			if code == string(r.NotPrimary) {
				if err != nil || second.Load() != 1 {
					t.Fatal("explicit primary routing failed", err, second.Load())
				}
			} else if err == nil || second.Load() != 0 {
				t.Fatal("ambiguous write retried", err, second.Load())
			}
			if code == string(r.InDoubt) {
				var coded *r.Error
				if !errors.As(err, &coded) || coded.Code != r.InDoubt {
					t.Fatal("lost error code", err)
				}
			}
		})
	}
}

func TestRecoveryArchiveOverMTLSBeyondFrameLimit(t *testing.T) {
	ctx := context.Background()
	a := testcert.New(t)
	p := newNode(t, r.Options{ID: "p", Role: rivulet.Primary, Epoch: 2, NewStateMachine: kv.New})
	q := newNode(t, r.Options{ID: "q", Role: rivulet.Recovering, Epoch: 2, RejoinID: "op", NewStateMachine: kv.New})
	command, _ := json.Marshal(kv.Command{ID: "large", Op: "put", Key: "key", Value: strings.Repeat("x", 256<<10)})
	if _, err := p.Execute(ctx, command); err != nil {
		t.Fatal(err)
	}
	ps, qs := start(t, p, a.Server(t, true), true), start(t, q, a.Server(t, true), true)
	pc := tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{ps.URL()}, Group: "g", TLSConfig: a.Client(t, true), MaxFrameBytes: 4096})
	defer pc.Close()
	qc := client(t, qs, a.Client(t, true))
	anchor, err := qc.RejoinAnchor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	archive, reader, err := pc.OpenRecoveryArchive(ctx, &anchor, r.TransferOptions{MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if archive.Checkpoint.Size <= 4096 {
		t.Fatal("archive does not exceed frame limit")
	}
	if err = qc.InstallRecoveryArchive(ctx, archive, reader, r.TransferOptions{MaxBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	if q.Status().Available {
		t.Fatal("installation bypassed quarantine")
	}
	anchor, err = qc.RejoinAnchor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = qc.ActivateRejoin(ctx, "op", 2, anchor.Committed, anchor.Digest); err != nil {
		t.Fatal(err)
	}
	query, _ := json.Marshal(kv.Command{Op: "get", Key: "key"})
	result, err := qc.Read(ctx, query, 1)
	if err != nil {
		t.Fatal(err)
	}
	var value kv.Result
	if err = json.Unmarshal(result.Data, &value); err != nil || len(value.Value) != 256<<10 {
		t.Fatal("recovery lost data", err)
	}
	if _, err = pc.Status(ctx); err != nil {
		t.Fatal("archive connection not reusable", err)
	}
}

func TestRecoveryArchiveHonorsServerStreamBudget(t *testing.T) {
	ctx := context.Background()
	p := newNode(t, r.Options{ID: "p", Role: rivulet.Primary, NewStateMachine: kv.New})
	command, _ := json.Marshal(kv.Command{ID: "large", Op: "put", Key: "key", Value: strings.Repeat("x", 128<<10)})
	if _, err := p.Execute(ctx, command); err != nil {
		t.Fatal(err)
	}
	s, err := tcptransport.Start(tcptransport.ServerOptions{Groups: map[string]*r.Node{"g": p}, AllowRejoin: true, MaxStreamBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(ctx)
	c := client(t, s, nil)
	if _, reader, err := c.OpenRecoveryArchive(ctx, nil, r.TransferOptions{}); err == nil {
		reader.Close()
		t.Fatal("server archive generation budget ignored")
	}
	if _, err := c.Status(ctx); err != nil {
		t.Fatal("budget rejection poisoned connection", err)
	}
}
