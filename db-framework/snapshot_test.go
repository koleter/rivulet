package framework_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
)

func pairRequest(id, value string) core.Request {
	return core.Request{ID: id, Branches: []core.Branch{{Participant: "a", Mutations: []core.Mutation{{Key: "x", Value: []byte(value)}}}, {Participant: "b", Mutations: []core.Mutation{{Key: "y", Value: []byte(value)}}}}}
}
func TestCrossShardSnapshotsSurviveWritesGCCheckpointAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	o := options(t)
	f := start(t, ctx, o)
	defer func() { _ = f.Close() }()
	if _, err := f.Execute(ctx, pairRequest("seed", "0")); err != nil {
		t.Fatal(err)
	}
	v, err := f.OpenSnapshot(ctx, "stable")
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < 6; i++ {
		if _, err = f.Execute(ctx, pairRequest(fmt.Sprint(i), fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	for _, shard := range []string{"a", "b"} {
		for i := 0; i < 30; i++ {
			r, err := f.CollectVersions(ctx, shard, 3)
			if err != nil {
				t.Fatal(err)
			}
			if !r.More {
				break
			}
		}
	}
	for shard, key := range map[string]string{"a": "x", "b": "y"} {
		r, err := v.Read(ctx, shard, key)
		if err != nil || string(r.Cell.Value) != "0" {
			t.Fatal("snapshot changed after writes/GC", r, err)
		}
	}
	for _, shard := range o.Shards {
		if err = f.Replica(shard.ID, shard.Primary).Checkpoint(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	f = start(t, ctx, o)
	v, err = f.OpenSnapshot(ctx, "stable")
	if err != nil {
		t.Fatal(err)
	}
	for shard, key := range map[string]string{"a": "x", "b": "y"} {
		r, err := v.Read(ctx, shard, key)
		if err != nil || string(r.Cell.Value) != "0" {
			t.Fatal("snapshot pin/history lost on restart", r, err)
		}
	}
	if _, err = v.Execute(ctx, pairRequest("stale", "bad")); err == nil {
		t.Fatal("stale snapshot write succeeded")
	}
	if err = v.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = v.Read(ctx, "a", "x"); err == nil {
		t.Fatal("closed snapshot read succeeded")
	}
	fresh, err := f.OpenSnapshot(ctx, "fresh")
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close(ctx)
	if _, err = fresh.Read(ctx, "a", "x"); err != nil {
		t.Fatal(err)
	}
	if _, err = fresh.Execute(ctx, core.Request{ID: "certified", Branches: []core.Branch{{Participant: "b", Mutations: []core.Mutation{{Key: "y", Value: []byte("6")}}}}}); err != nil {
		t.Fatal("point-read certification failed", err)
	}
}
func TestSnapshotsNeverSeeHalfOfConcurrentCrossShardCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	f := start(t, ctx, options(t))
	defer f.Close()
	if _, err := f.Execute(ctx, pairRequest("seed", "0")); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 10; i++ {
			if _, err := f.Execute(ctx, pairRequest(fmt.Sprint(i), fmt.Sprint(i))); err != nil {
				errs <- err
				return
			}
		}
	}()
	for i := 0; i < 10; i++ {
		v, err := f.OpenSnapshot(ctx, fmt.Sprintf("snapshot-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		x, err := v.Read(ctx, "a", "x")
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
		y, err := v.Read(ctx, "b", "y")
		if err != nil {
			t.Fatal(err)
		}
		if string(x.Cell.Value) != string(y.Cell.Value) {
			t.Fatal("fractured snapshot", string(x.Cell.Value), string(y.Cell.Value))
		}
		if err = v.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
}

var _ framework.SnapshotService = (*framework.Framework)(nil)

func TestSnapshotRefusesPartiallyFinalizedDecision(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := start(t, ctx, options(t))
	defer f.Close()
	r := pairRequest("pending-decision", "new")
	if _, err := core.Call(ctx, f.Backend("a"), core.Command{Op: "begin", Request: &r}); err != nil {
		t.Fatal(err)
	}
	for _, b := range r.Branches {
		branch := b
		if _, err := core.Call(ctx, f.Backend(b.Participant), core.Command{Op: "prepare", ID: core.BranchID(r.ID, b.Participant), Branch: &branch}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := core.Call(ctx, f.Backend("a"), core.Command{Op: "decide", ID: r.ID, Decision: core.Committed}); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Call(ctx, f.Backend("a"), core.Command{Op: "commit", ID: core.BranchID(r.ID, "a")}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.OpenSnapshot(ctx, "must-wait"); err == nil {
		t.Fatal("opened snapshot with a partially finalized commit")
	}
	if _, err := f.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	v, err := f.OpenSnapshot(ctx, "must-wait")
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close(ctx)
	for shard, key := range map[string]string{"a": "x", "b": "y"} {
		r, err := v.Read(ctx, shard, key)
		if err != nil || string(r.Cell.Value) != "new" {
			t.Fatal(r, err)
		}
	}
}

func TestBuildingSnapshotSurvivesRestartAndBlocksNewTransactions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	o := options(t)
	f := start(t, ctx, o)
	defer func() { _ = f.Close() }()
	if _, err := core.Call(ctx, f.Backend("a"), core.Command{Op: "snapshot_start", ID: "resume"}); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Call(ctx, f.Backend("a"), core.Command{Op: "pin", ID: "resume"}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = start(t, ctx, o)
	if _, err := f.Execute(ctx, pairRequest("blocked", "bad")); err == nil {
		t.Fatal("writer passed an unfinished snapshot barrier")
	}
	v, err := f.OpenSnapshot(ctx, "resume")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Execute(ctx, pairRequest("allowed", "new")); err != nil {
		t.Fatal(err)
	}
	for shard, key := range map[string]string{"a": "x", "b": "y"} {
		r, err := v.Read(ctx, shard, key)
		if err != nil || r.Cell.Exists {
			t.Fatal("resumed snapshot cut fractured", r, err)
		}
	}
	if err = v.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
