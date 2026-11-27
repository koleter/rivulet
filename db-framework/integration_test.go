package framework_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	"dbplan/framework/transaction"
	"dbplan/storage"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

func options(t *testing.T) framework.Options {
	t.Helper()
	dir := t.TempDir()
	router, err := routing.New([]string{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	o := framework.Options{JournalShard: "a", Model: kv.Model{}, Router: router, Transactions: txn.Options{Local: true, CrossShard: true}}
	for _, id := range []string{"n1", "n2", "n3"} {
		id := id
		o.Nodes = append(o.Nodes, framework.NodeOptions{ID: id, OpenEngine: func(shard string) (storage.Engine, error) {
			return storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(dir, id, shard+".db")})
		}})
	}
	for i, id := range []string{"a", "b", "c"} {
		primary := []string{"n1", "n2", "n3"}[i]
		var followers []string
		for _, n := range o.Nodes {
			if n.ID != primary {
				followers = append(followers, n.ID)
			}
		}
		o.Shards = append(o.Shards, framework.ShardOptions{ID: id, Primary: primary, Followers: followers, Epoch: 1, AckPolicy: replication.Count(1), AckCondition: replication.Durable{}, Timeout: time.Second})
	}
	return o
}
func start(t *testing.T, ctx context.Context, o framework.Options) *framework.Framework {
	t.Helper()
	f, err := framework.New(o)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return f
}
func request(id string) core.Request {
	return core.Request{ID: id, Branches: []core.Branch{{Participant: "a", Mutations: []core.Mutation{{Key: "alice", Value: []byte("90")}}}, {Participant: "b", Mutations: []core.Mutation{{Key: "bob", Value: []byte("110")}}}, {Participant: "c", Mutations: []core.Mutation{{Key: "edge", Value: []byte("linked")}}}}}
}
func TestInterleavedPrimaryReplicaTransactionsRecoveryAndFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	o := options(t)
	f := start(t, ctx, o)
	defer func() { _ = f.Close() }()
	for _, n := range o.Nodes {
		for _, s := range o.Shards {
			if f.Replica(s.ID, n.ID) == nil {
				t.Fatal("physical node does not host multiple shards")
			}
		}
	}
	r := request("normal")
	record, err := f.Execute(ctx, r)
	if err != nil || !record.Done {
		t.Fatal(record, err)
	}
	initial, err := f.Read(ctx, "a", "alice", 0)
	if err != nil || initial.Error != nil || string(initial.Cell.Value) != "90" {
		t.Fatal(initial, err)
	}
	if _, err = f.Execute(ctx, r); err != nil {
		t.Fatal(err)
	}
	again, err := f.Read(ctx, "a", "alice", 0)
	if err != nil || again.Cell.Revision != initial.Cell.Revision {
		t.Fatal("duplicate commit")
	}
	bad := request("abort")
	bad.Branches[1].Checks = []core.Check{{Key: "bob", Revision: 999}}
	if record, err = f.Execute(ctx, bad); err == nil || record.State != core.RolledBack || !record.Done {
		t.Fatal("conflict did not abort")
	}
	// Simulate coordinator exit after durable decision but before finalization.
	pending := request("pending")
	if _, err = core.Call(ctx, f.Backend("a"), core.Command{Op: "begin", Request: &pending}); err != nil {
		t.Fatal(err)
	}
	for _, b := range pending.Branches {
		if _, err = core.Call(ctx, f.Backend(b.Participant), core.Command{Op: "prepare", ID: core.BranchID(pending.ID, b.Participant), Branch: &b}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = core.Call(ctx, f.Backend("a"), core.Command{Op: "decide", ID: pending.ID, Decision: core.Committed}); err != nil {
		t.Fatal(err)
	}
	undecided := core.Request{ID: "undecided", Branches: []core.Branch{{Participant: "c", Mutations: []core.Mutation{{Key: "other", Value: []byte("hidden")}}}}}
	if _, err = core.Call(ctx, f.Backend("a"), core.Command{Op: "begin", Request: &undecided}); err != nil {
		t.Fatal(err)
	}
	if _, err = core.Call(ctx, f.Backend("c"), core.Command{Op: "prepare", ID: core.BranchID(undecided.ID, "c"), Branch: &undecided.Branches[0]}); err != nil {
		t.Fatal(err)
	}
	for _, s := range o.Shards {
		if err = f.Replica(s.ID, s.Primary).Flush(ctx); err != nil {
			t.Fatal(err)
		}
	}
	_ = f.Close()
	f = start(t, ctx, o)
	locked, err := f.Read(ctx, "a", "alice", 0)
	if err != nil || locked.Error == nil || locked.Error.Code != core.Locked {
		t.Fatal("prepared lock lost on restart")
	}
	recovered, err := f.Recover(ctx)
	if err != nil || len(recovered) != 2 {
		t.Fatalf("recovery: %+v %v", recovered, err)
	}
	hidden, err := f.Read(ctx, "c", "other", 0)
	if err != nil || hidden.Cell.Exists {
		t.Fatal("undecided branch became visible")
	}
	for _, s := range o.Shards {
		if err = f.Replica(s.ID, s.Primary).Flush(ctx); err != nil {
			t.Fatal(err)
		}
	}
	targets := map[string]rivulet.Target{}
	var candidates []rivulet.Candidate
	sources := map[string]func(context.Context) (rivulet.Status, error){}
	for _, id := range []string{"n1", "n2", "n3"} {
		id := id
		n := f.Replica("a", id)
		targets[id] = framework.ClusterTarget(n)
		if id != "n1" {
			status := n.Status()
			candidates = append(candidates, rivulet.Candidate{ID: id, Committed: status.Committed, Healthy: true})
			sources[id] = func(context.Context) (rivulet.Status, error) { return framework.ClusterTarget(n).Status(), nil }
		}
	}
	controller := rivulet.ManualFenced{Fencer: rivulet.FenceFunc(func(context.Context, string, uint64) error { return f.Replica("a", "n1").Close() }), Authority: &rivulet.MemoryAuthority{}, Promotion: rivulet.CommittedPrefix{}, Evidence: rivulet.AllSurvivors{Followers: sources}}
	promoted, err := controller.Switch(ctx, rivulet.Switch{Group: "a", OldPrimary: "n1", Epoch: 1, Candidates: candidates, Targets: targets})
	if err != nil || promoted == "n1" {
		t.Fatal("failover", promoted, err)
	}
	if _, err = f.Execute(ctx, request("after-failover")); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Replica("a", "n1").Execute(ctx, core.Command{Op: "rollback", ID: "old-writer"}); err == nil {
		t.Fatal("fenced writer accepted request")
	}
}

type unsupported struct{ calls atomic.Int32 }

func (*unsupported) ID() string { return "zz-external" }
func (p *unsupported) Prepare(context.Context, string, core.Branch) error {
	p.calls.Add(1)
	return core.E(core.Unsupported, "database rejected PREPARE")
}
func (*unsupported) Finalize(context.Context, string, core.State) error { return nil }
func TestHeterogeneousIsOptionalAndOnlyExecutedOnDemand(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "disabled", true: "enabled"}[enabled], func(t *testing.T) {
			o := options(t)
			remote := &unsupported{}
			o.Transactions.Heterogeneous = txn.HeterogeneousOptions{Enabled: enabled, Protocol: txn.XA{}, Participants: []txn.Participant{remote}}
			f := start(t, ctx, o)
			defer f.Close()
			if remote.calls.Load() != 0 {
				t.Fatal("startup probed external database")
			}
			r := request("external")
			r.Branches = append(r.Branches, core.Branch{Participant: remote.ID(), Mutations: []core.Mutation{{Key: "x", Value: []byte("v")}}})
			record, err := f.Execute(ctx, r)
			var ce *core.Error
			if !errors.As(err, &ce) {
				t.Fatal(err)
			}
			if enabled {
				if ce.Code != core.Unsupported || remote.calls.Load() != 1 || !record.Done {
					t.Fatal(record, err)
				}
				result, err := f.Read(ctx, "a", "alice", 0)
				if err != nil || result.Cell.Exists {
					t.Fatal("earlier branches not aborted")
				}
			} else if ce.Code != core.Disabled || remote.calls.Load() != 0 {
				t.Fatal("disabled feature contacted database")
			}
		})
	}
}
