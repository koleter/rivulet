package replication_test

import (
	"context"
	"github.com/koleter/rivulet"
	"testing"

	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
	"github.com/koleter/rivulet/replication/tcptransport"
)

func TestIndependentTCPRejoinAndOptIn(t *testing.T) {
	ctx := context.Background()
	p, err := r.OpenStorageForTest(r.Options{ID: "p", Group: "g", Epoch: 2, Role: rivulet.Primary, LogStore: r.NewMemoryLog(), NewStateMachine: counter.New})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	q, err := r.OpenStorageForTest(r.Options{ID: "q", Group: "g", Epoch: 2, Role: rivulet.Recovering, RejoinID: "op", LogStore: r.NewMemoryLog(), NewStateMachine: counter.New})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	source, err := tcptransport.Start(tcptransport.ServerOptions{Groups: map[string]*r.Node{"g": p}, AllowRejoin: true})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close(ctx)
	target, err := tcptransport.Start(tcptransport.ServerOptions{Groups: map[string]*r.Node{"g": q}, AllowRejoin: true})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close(ctx)
	s := tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{source.URL()}, Group: "g"})
	defer s.Close()
	f := tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{target.URL()}, Group: "g"})
	defer f.Close()
	a, err := f.RejoinAnchor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := s.RecoverySnapshot(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.InstallRejoin(ctx, a, "p", snapshot); err != nil {
		t.Fatal(err)
	}
	if err = f.ActivateRejoin(ctx, "op", 2, 0, ""); err != nil {
		t.Fatal(err)
	}
	status, err := f.Status(ctx)
	if err != nil || !status.Available || status.Role != rivulet.Follower {
		t.Fatal(status, err)
	}
	disabled, err := tcptransport.Start(tcptransport.ServerOptions{Groups: map[string]*r.Node{"g": q}})
	if err != nil {
		t.Fatal(err)
	}
	defer disabled.Close(ctx)
	disabledClient := tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{disabled.URL()}, Group: "g"})
	defer disabledClient.Close()
	if _, err = disabledClient.RejoinAnchor(ctx); err == nil {
		t.Fatal("rejoin RPC enabled implicitly")
	}
}
