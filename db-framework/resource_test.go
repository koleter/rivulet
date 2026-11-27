package framework_test

import (
	"context"
	"testing"
	"time"

	"github.com/koleter/rivulet/replication"
)

func TestMaintenanceCheckpointAcrossAllReplicasPreservesTransactions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	o := options(t)
	o.ReplicationInterval = 5 * time.Millisecond
	for i := range o.Shards {
		o.Shards[i].CheckpointEntries = 2
		o.Shards[i].MaxLogEntries = 128
		o.Shards[i].CacheEntries = 2
		o.Shards[i].CacheBytes = 1024
		o.Shards[i].Recovery = replication.RecoveryBudget{MaxEntries: 128}
	}
	f := start(t, ctx, o)
	defer func() { _ = f.Close() }()
	r := request("automatic-checkpoint")
	record, err := f.Execute(ctx, r)
	if err != nil || !record.Done {
		t.Fatal(record, err)
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		all := true
		for _, shard := range o.Shards {
			for _, node := range o.Nodes {
				replica := f.Replica(shard.ID, node.ID)
				if replica.Status().Checkpoint == 0 {
					all = false
				}
				stats := replica.(interface {
					Resources() replication.ResourceStats
				}).Resources()
				if !stats.Indexed || stats.CachedEntries > 2 || stats.CachedBytes > 1024 {
					t.Fatal("resource options not forwarded", stats)
				}
			}
		}
		if all {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("maintenance did not checkpoint all primary/follower replicas")
		case <-ticker.C:
		}
	}
	before, err := f.Read(ctx, "a", "alice", 0)
	if err != nil || before.Error != nil {
		t.Fatal(before, err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	f = start(t, ctx, o)
	after, err := f.Read(ctx, "a", "alice", 0)
	if err != nil || after.Error != nil || string(after.Cell.Value) != "90" || after.Cell.Revision != before.Cell.Revision {
		t.Fatal("automatic checkpoint lost transaction state", after, err)
	}
	if record, err = f.Execute(ctx, r); err != nil || !record.Done {
		t.Fatal("idempotency lost after automatic checkpoint", record, err)
	}
	for shard, key := range map[string]string{"b": "bob", "c": "edge"} {
		result, err := f.Read(ctx, shard, key, 0)
		if err != nil || result.Error != nil || !result.Cell.Exists {
			t.Fatal("partial transaction after recovery", shard, result, err)
		}
	}
}
