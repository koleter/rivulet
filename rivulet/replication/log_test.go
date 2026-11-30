package replication_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
)

func TestLogStoreRangeOwnershipAndCommittedTruncation(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(map[bool]string{false: "memory", true: "file"}[disk], func(t *testing.T) {
			log := r.NewMemoryLog()
			if disk {
				log = openLog(t, filepath.Join(t.TempDir(), "g.wal"))
			}
			n := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: log})
			if _, err := n.Execute(context.Background(), payload("one", 3)); err != nil {
				t.Fatal(err)
			}
			entries, err := log.Read(1, 2)
			if err != nil || len(entries) != 1 {
				t.Fatal(entries, err)
			}
			entries[0].Data[0] ^= 1
			again, err := log.Read(1, 2)
			if err != nil || entries[0].Data[0] == again[0].Data[0] {
				t.Fatal("borrowed data escaped log")
			}
			before, err := log.Load()
			if err != nil {
				t.Fatal(err)
			}
			if err = log.TruncateSuffix(0); err == nil {
				t.Fatal("committed prefix truncated")
			}
			bad := again[0]
			bad.LSN = 2
			bad.Digest = "wrong"
			if err = log.Append([]r.Entry{bad}); err == nil {
				t.Fatal("corrupt suffix appended")
			}
			after, err := log.Load()
			if err != nil || len(after.Entries) != len(before.Entries) {
				t.Fatal("failed batch mutated log", err)
			}
			if err = n.Checkpoint(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err = log.Read(1, 2); !errors.Is(err, r.ErrCompacted) {
				t.Fatal("missing compaction signal", err)
			}
		})
	}
}

func TestWALCheckpointFailoverAndNewPrimaryRestart(t *testing.T) {
	for _, followers := range []int{1, 2} {
		t.Run(map[int]string{1: "one-replica", 2: "two-replicas"}[followers], func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			old := &deferredPeer{}
			var f2 *r.Node
			if followers == 2 {
				f2 = walNode(t, r.Options{ID: "f2", Group: "g", Epoch: 1, Role: rivulet.Follower, LogStore: openLog(t, filepath.Join(dir, "f2.wal"))})
			}
			members := []string{"p"}
			futurePeers := []r.Peer{old}
			if f2 != nil {
				members = append(members, "f2")
				futurePeers = append(futurePeers, f2)
			}
			// With one replica, the old primary is fenced, so a new primary can only
			// resume writes under an EXPLICIT Count(0) post-failover policy.
			ack := r.Count(0)
			if followers == 2 {
				ack = 1
			}
			promotion := &r.PrimaryOptions{Members: members, Downstream: futurePeers, AckPolicy: ack, AckCondition: r.Durable{}}
			f1 := walNode(t, r.Options{ID: "f1", Group: "g", Epoch: 1, Role: rivulet.Follower, LogStore: openLog(t, filepath.Join(dir, "f1.wal")), Promotion: promotion})
			ids := []string{"f1"}
			peers := []r.Peer{f1}
			if f2 != nil {
				ids = append(ids, "f2")
				peers = append(peers, f2)
			}
			p := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: openLog(t, filepath.Join(dir, "p.wal")), Members: ids, Downstream: peers, AckPolicy: r.All{}, AckCondition: r.Durable{}})
			old.node = p
			if _, err := p.Execute(ctx, payload("one", 6)); err != nil {
				t.Fatal(err)
			}
			if err := p.Checkpoint(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f1.Checkpoint(ctx); err != nil {
				t.Fatal(err)
			}
			targets := map[string]rivulet.Target{"p": p, "f1": f1}
			sources := map[string]func(context.Context) (rivulet.Status, error){"f1": func(context.Context) (rivulet.Status, error) { return f1.Status(), nil }}
			if f2 != nil {
				targets["f2"] = f2
				sources["f2"] = func(context.Context) (rivulet.Status, error) { return f2.Status(), nil }
			}
			controller := rivulet.ManualFenced{Fencer: rivulet.FenceFunc(func(context.Context, string, uint64) error { return p.Close() }), Authority: &rivulet.MemoryAuthority{}, Promotion: rivulet.CommittedPrefix{}, Evidence: rivulet.AllSurvivors{Followers: sources}}
			promoted, err := controller.Switch(ctx, rivulet.Switch{Group: "g", OldPrimary: "p", Epoch: 1, Candidates: []rivulet.Candidate{{ID: "f1", Committed: 1, Healthy: true}}, Targets: targets})
			if err != nil || promoted != "f1" {
				t.Fatal(promoted, err)
			}
			if _, err = f1.Execute(ctx, payload("two", 4)); err != nil {
				t.Fatal(err)
			}
			_ = f1.Close()
			f1 = walNode(t, r.Options{ID: "f1", Group: "g", Epoch: 2, Role: rivulet.Primary, LogStore: openLog(t, filepath.Join(dir, "f1.wal")), Members: members, Downstream: futurePeers, AckPolicy: ack, AckCondition: r.Durable{}})
			if value(t, f1) != 10 {
				t.Fatal("promoted WAL lost state on restart")
			}
			if _, err = p.Execute(ctx, payload("stale", 99)); err == nil {
				t.Fatal("old primary not fenced")
			}
			if f2 != nil && value(t, f2) != 10 {
				t.Fatal("new primary stopped replication")
			}
		})
	}
}
