package framework_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	core "dbplan/framework/api"
	r "dbplan/framework/internal/replica"
	"dbplan/storage"
)

type dead struct{}

func (dead) Sync(context.Context, r.Frame) ([]r.Receipt, error) { return nil, errors.New("offline") }
func engine(t *testing.T, disk bool) storage.Engine {
	t.Helper()
	if !disk {
		e := storage.NewMemory()
		t.Cleanup(func() { _ = e.Close() })
		return e
	}
	e, err := storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(t.TempDir(), "replica.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e
}
func makeNode(t *testing.T, o r.Options) *r.Node {
	t.Helper()
	n, err := r.New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}
func TestPoliciesMemoryDiskAndCascading(t *testing.T) {
	cases := []struct {
		name          string
		policy        r.AckPolicy
		condition     r.Condition
		disk, cascade bool
	}{
		{"async", r.Count(0), r.Received{}, false, false}, {"any-memory", r.Count(1), r.Received{}, false, false}, {"all-applied-memory", r.All{}, r.Applied{}, false, false}, {"count-durable", r.Count(1), r.Durable{}, true, false}, {"all-durable", r.All{}, r.Durable{}, true, false}, {"priority", r.Priority{Candidates: []string{"f2", "f1"}, Required: 1}, r.Durable{}, true, false}, {"cascade", r.All{}, r.Applied{}, true, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f2 := makeNode(t, r.Options{ID: "f2", Shard: "s", Epoch: 1, Role: r.Follower, Engine: engine(t, c.disk)})
			var children []r.Peer
			if c.cascade {
				children = []r.Peer{f2}
			}
			f1 := makeNode(t, r.Options{ID: "f1", Shard: "s", Epoch: 1, Role: r.Follower, Engine: engine(t, c.disk), Downstream: children})
			peers := []r.Peer{f1, f2}
			if c.cascade {
				peers = []r.Peer{f1}
			}
			p := makeNode(t, r.Options{ID: "p", Shard: "s", Epoch: 1, Role: r.Primary, Engine: engine(t, c.disk), Members: []string{"f1", "f2"}, Downstream: peers, AckPolicy: c.policy, AckCondition: c.condition})
			ctx := context.Background()
			branch := core.Branch{Participant: "s", Mutations: []core.Mutation{{Key: "k", Value: []byte("v")}}}
			if _, err := core.Call(ctx, p, core.Command{Op: "prepare", ID: "tx", Branch: &branch}); err != nil {
				t.Fatal(err)
			}
			if _, err := core.Call(ctx, p, core.Command{Op: "commit", ID: "tx"}); err != nil {
				t.Fatal(err)
			}
			if err := p.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			result, err := f2.Read(ctx, core.Command{Op: "get", Key: "k"}, p.Status().Committed)
			if err != nil || result.Error != nil || string(result.Cell.Value) != "v" {
				t.Fatalf("replication failed: %+v %v", result, err)
			}
		})
	}
}
func TestNoImplicitDegradeAndExplicitDegrade(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		timeout := r.TimeoutPolicy(r.ReturnUnknown{})
		if fallback {
			timeout = r.Degrade{To: r.Count(0)}
		}
		p := makeNode(t, r.Options{ID: "p", Shard: "s", Epoch: 1, Role: r.Primary, Engine: engine(t, false), Members: []string{"f"}, Downstream: []r.Peer{dead{}}, AckPolicy: r.All{}, AckCondition: r.Received{}, Timeout: time.Millisecond, TimeoutPolicy: timeout})
		branch := core.Branch{Participant: "s", Mutations: []core.Mutation{{Key: "k", Value: []byte("v")}}}
		result, err := p.Execute(context.Background(), core.Command{Op: "prepare", ID: "t", Branch: &branch})
		if fallback {
			if err != nil || !result.Degraded {
				t.Fatalf("fallback result not explicit: %+v %v", result, err)
			}
		} else {
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.InDoubt || p.Status().Committed != 0 {
				t.Fatal("silent downgrade")
			}
		}
	}
	p := makeNode(t, r.Options{ID: "p", Shard: "s", Epoch: 1, Role: r.Primary, Engine: engine(t, false), Members: []string{"f"}, Downstream: []r.Peer{dead{}}, AckPolicy: r.All{}, TimeoutPolicy: r.Wait{}, Timeout: time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := p.Execute(ctx, core.Command{Op: "rollback", ID: "wait"})
	if err == nil {
		t.Fatal("wait ignored cancellation")
	}
	if _, err := r.New(r.Options{ID: "p", Shard: "s", Epoch: 1, Role: r.Primary, Engine: engine(t, false), AckCondition: r.Durable{}}); err == nil {
		t.Fatal("memory pretended to be durable")
	}
}
func TestSnapshotRestartAndEpochFence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "p.db")
	e, err := storage.OpenBolt(storage.BoltOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	o := r.Options{ID: "p", Shard: "s", Epoch: 1, Role: r.Primary, Engine: e}
	p, err := r.New(o)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	b := core.Branch{Participant: "s", Mutations: []core.Mutation{{Key: "k", Value: []byte("v")}}}
	if _, err = core.Call(ctx, p, core.Command{Op: "prepare", ID: "t", Branch: &b}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := p.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	f := makeNode(t, r.Options{ID: "f", Shard: "s", Epoch: 1, Role: r.Follower, Engine: engine(t, true)})
	if err = f.Install(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Read(ctx, core.Command{Op: "get", Key: "k"}, 1); err != nil {
		t.Fatal(err)
	}
	_ = p.Close()
	_ = e.Close()
	e, err = storage.OpenBolt(storage.BoltOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	o.Engine = e
	p, err = r.New(o)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err = core.Call(ctx, p, core.Command{Op: "get", Key: "k"}); err == nil {
		t.Fatal("prepared lock lost on restart")
	}
	if _, err = core.Call(ctx, p, core.Command{Op: "commit", ID: "t"}); err != nil {
		t.Fatal(err)
	}
	if err = f.ChangeRole(2, r.Follower, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Sync(ctx, r.Frame{Group: "s", Epoch: 1}); err == nil {
		t.Fatal("old epoch accepted")
	}
}
