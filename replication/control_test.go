package replication_test

import (
	"context"
	"testing"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
)

type deferredPeer struct{ node *r.Node }

func (p *deferredPeer) Sync(ctx context.Context, f r.Frame) ([]r.Receipt, error) {
	return p.node.Sync(ctx, f)
}

// A replica now satisfies the cluster role-control contract directly. This
// verifies the merged module works without framework adapters or database code.
func TestClusterControllerPromotesReplicaDirectly(t *testing.T) {
	ctx := context.Background()
	old := &deferredPeer{}
	f2 := makeNode(t, r.Options{ID: "f2", Group: "g", Epoch: 1, Role: rivulet.Follower})
	f1 := makeNode(t, r.Options{ID: "f1", Group: "g", Epoch: 1, Role: rivulet.Follower, Promotion: &r.PrimaryOptions{Members: []string{"p", "f2"}, Downstream: []r.Peer{old, f2}, AckPolicy: r.Count(1), AckCondition: r.Applied{}}})
	p := makeNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, Members: []string{"f1", "f2"}, Downstream: []r.Peer{f1, f2}, AckPolicy: r.All{}, AckCondition: r.Applied{}})
	old.node = p
	if _, err := p.Execute(ctx, payload("one", 11)); err != nil {
		t.Fatal(err)
	}
	controller := rivulet.ManualFenced{Fencer: rivulet.FenceFunc(func(context.Context, string, uint64) error { return p.Close() }), Authority: &rivulet.MemoryAuthority{}, Promotion: rivulet.CommittedPrefix{}, Evidence: rivulet.AllSurvivors{Followers: map[string]func(context.Context) (rivulet.Status, error){"f1": func(context.Context) (rivulet.Status, error) { return f1.Status(), nil }, "f2": func(context.Context) (rivulet.Status, error) { return f2.Status(), nil }}}}
	promoted, err := controller.Switch(ctx, rivulet.Switch{Group: "g", OldPrimary: "p", Epoch: 1, Candidates: []rivulet.Candidate{{ID: "f1", Committed: f1.Status().Committed, Healthy: true}, {ID: "f2", Committed: f2.Status().Committed, Healthy: true}}, Targets: map[string]rivulet.Target{"p": p, "f1": f1, "f2": f2}})
	if err != nil || promoted != "f1" {
		t.Fatal(promoted, err)
	}
	if _, err = f1.Execute(ctx, payload("two", 4)); err != nil {
		t.Fatal(err)
	}
	if value(t, f2) != 15 {
		t.Fatal("new primary did not replicate")
	}
	if _, err = p.Execute(ctx, payload("stale", 100)); err == nil {
		t.Fatal("fenced primary accepted write")
	}
}
