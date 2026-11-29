package httptransport_test

import (
	"context"
	"github.com/koleter/rivulet"
	"testing"

	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
	"github.com/koleter/rivulet/replication/httptransport"
)

func TestIndependentHTTPRejoinAndOptIn(t *testing.T) {
	ctx := context.Background()
	p, err := r.New(r.Options{ID: "p", Group: "g", Epoch: 2, Role: rivulet.Primary, LogStore: r.NewMemoryLog(), NewStateMachine: counter.New})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	q, err := r.New(r.Options{ID: "q", Group: "g", Epoch: 2, Role: rivulet.Recovering, RejoinID: "op", LogStore: r.NewMemoryLog(), NewStateMachine: counter.New})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	source, err := httptransport.Start(httptransport.ServerOptions{Groups: map[string]*r.Node{"g": p}, AllowRejoin: true})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close(ctx)
	target, err := httptransport.Start(httptransport.ServerOptions{Groups: map[string]*r.Node{"g": q}, AllowRejoin: true})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close(ctx)
	s := httptransport.NewClient(httptransport.ClientOptions{URLs: []string{source.URL()}, Group: "g"})
	f := httptransport.NewClient(httptransport.ClientOptions{URLs: []string{target.URL()}, Group: "g"})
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
	disabled, err := httptransport.Start(httptransport.ServerOptions{Groups: map[string]*r.Node{"g": q}})
	if err != nil {
		t.Fatal(err)
	}
	defer disabled.Close(ctx)
	if _, err = httptransport.NewClient(httptransport.ClientOptions{URLs: []string{disabled.URL()}, Group: "g"}).RejoinAnchor(ctx); err == nil {
		t.Fatal("rejoin RPC enabled implicitly")
	}
}
