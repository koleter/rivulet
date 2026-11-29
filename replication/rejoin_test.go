package replication_test

import (
	"context"
	"github.com/koleter/rivulet"
	"path/filepath"
	"testing"
	"time"

	r "github.com/koleter/rivulet/replication"
)

func TestFencedRejoinPreservesCommittedStateAndRestoresStrictACK(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	old := &observedPeer{}
	f := walNode(t, r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower, LogStore: openLog(t, filepath.Join(dir, "f.wal")), Promotion: &r.PrimaryOptions{Members: []string{"p"}, Downstream: []r.Peer{old}, AckPolicy: r.Count(1), AckCondition: r.Durable{}}})
	link := &observedPeer{node: f}
	p := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: openLog(t, filepath.Join(dir, "p.wal")), Members: []string{"f"}, Downstream: []r.Peer{link}, AckPolicy: r.Count(1), AckCondition: r.Durable{}})
	old.set(p, false)
	if _, err := p.Execute(ctx, payload("durable", 7)); err != nil {
		t.Fatal(err)
	}
	link.set(f, true)
	if _, err := p.Execute(ctx, payload("uncommitted-old-tail", 100)); err == nil {
		t.Fatal("partition weakened ACK")
	}
	_ = p.Close()
	if err := f.ChangeRole(2, rivulet.Primary, 1); err != nil {
		t.Fatal(err)
	}
	q := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 2, Role: rivulet.Recovering, RejoinID: "join-p", LogStore: openLog(t, filepath.Join(dir, "p.wal"))})
	old.set(q, false)
	if q.Status().Available || q.Status().Role != rivulet.Recovering {
		t.Fatal(q.Status())
	}
	if _, err := q.Read(ctx, []byte("value"), 0); err == nil {
		t.Fatal("quarantine served reads")
	}
	if _, err := q.Sync(ctx, r.Frame{Group: "g", Epoch: 2, Probe: true}); err == nil {
		t.Fatal("quarantine supplied ACK")
	}
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	_, err := f.Execute(short, payload("after", 4))
	cancel()
	if err == nil {
		t.Fatal("new primary automatically lowered ACK")
	}
	a, err := q.RejoinAnchor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := f.RecoverySnapshot(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	if err = q.InstallRejoin(ctx, a, "f", image); err != nil {
		t.Fatal(err)
	}
	proof, err := q.RejoinAnchor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = q.ActivateRejoin(ctx, "wrong", 2, proof.Committed, proof.Digest); err == nil {
		t.Fatal("wrong operation activated")
	}
	if err = q.ActivateRejoin(ctx, "join-p", 2, proof.Committed, proof.Digest); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Execute(ctx, payload("after", 4)); err != nil {
		t.Fatal(err)
	}
	if value(t, f) != 11 || value(t, q) != 11 {
		t.Fatal("rejoin lost data or replayed discarded uncommitted tail")
	}
	if err = q.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	_ = q.Close()
	q = walNode(t, r.Options{ID: "p", Group: "g", Epoch: 2, Role: rivulet.Recovering, RejoinID: "join-p", LogStore: openLog(t, filepath.Join(dir, "p.wal"))})
	old.set(q, false)
	if !q.Status().Available || q.Status().Role != rivulet.Follower {
		t.Fatal("restart lost activation authorization", q.Status())
	}
	if err = q.ActivateRejoin(ctx, "join-p", 2, proof.Committed, proof.Digest); err != nil {
		t.Fatal("compaction broke activation retry", err)
	}
}
func TestRejoinNeverErasesDivergentOrUnprovableCommittedPrefix(t *testing.T) {
	for _, compact := range []bool{false, true} {
		t.Run(map[bool]string{false: "divergent", true: "compacted"}[compact], func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "old.wal")
			old := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: openLog(t, path)})
			if _, err := old.Execute(ctx, payload("one", 3)); err != nil {
				t.Fatal(err)
			}
			_ = old.Close()
			q := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 2, Role: rivulet.Recovering, RejoinID: "op", LogStore: openLog(t, path)})
			source := walNode(t, r.Options{ID: "f", Group: "g", Epoch: 2, Role: rivulet.Primary})
			first := payload("other", 9)
			if compact {
				first = payload("one", 3)
			}
			if _, err := source.Execute(ctx, first); err != nil {
				t.Fatal(err)
			}
			if compact {
				if _, err := source.Execute(ctx, payload("two", 4)); err != nil {
					t.Fatal(err)
				}
				if err := source.Checkpoint(ctx); err != nil {
					t.Fatal(err)
				}
			}
			a, err := q.RejoinAnchor(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = source.RecoverySnapshot(ctx, a); err == nil {
				t.Fatal("unprovable prefix authorized")
			}
			image, err := source.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if err = q.InstallRejoin(ctx, a, "f", image); err == nil {
				t.Fatal("target independently failed to reject bad prefix")
			}
			after, err := q.RejoinAnchor(ctx)
			if err != nil || after != a {
				t.Fatal("committed anchor changed on rejection", after, err)
			}
		})
	}
}
