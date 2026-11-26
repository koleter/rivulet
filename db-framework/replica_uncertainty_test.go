package framework_test

import (
	"context"
	"sync/atomic"
	"testing"

	core "dbplan/framework/api"
	r "dbplan/framework/internal/replica"
)

type dropCommit struct {
	node *r.Node
	drop atomic.Bool
}

func (p *dropCommit) Sync(ctx context.Context, f r.Frame) ([]r.Receipt, error) {
	if p.drop.Load() && f.Commit > 0 {
		return nil, core.E(core.Unavailable, "commit packet lost")
	}
	return p.node.Sync(ctx, f)
}
func TestDecisionReadsWaitForConfiguredConfirmation(t *testing.T) {
	f := makeNode(t, r.Options{ID: "f", Shard: "s", Epoch: 1, Role: r.Follower, Engine: engine(t, true)})
	peer := &dropCommit{node: f}
	peer.drop.Store(true)
	p := makeNode(t, r.Options{ID: "p", Shard: "s", Epoch: 1, Role: r.Primary, Engine: engine(t, true), Members: []string{"f"}, Downstream: []r.Peer{peer}, AckPolicy: r.Count(1), AckCondition: r.Durable{}})
	ctx := context.Background()
	if _, err := p.Execute(ctx, core.Command{Op: "rollback", ID: "t"}); err == nil {
		t.Fatal("missing commit ACK treated as success")
	}
	if _, err := p.Execute(ctx, core.Command{Op: "branch_status", ID: "t"}); err == nil {
		t.Fatal("unconfirmed decision visible to recovery")
	}
	peer.drop.Store(false)
	result, err := core.Call(ctx, p, core.Command{Op: "branch_status", ID: "t"})
	if err != nil || result.State != core.RolledBack {
		t.Fatal(result, err)
	}
}
