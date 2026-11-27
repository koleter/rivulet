package rivulet_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/koleter/rivulet"
)

func TestMembershipIncarnationsAndRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "members.state")
	clock := time.Unix(100, 0)
	store, err := rivulet.OpenFileStore(rivulet.FileStoreOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	o := rivulet.MembershipOptions{Store: store, HeartbeatTimeout: time.Second, Now: func() time.Time { return clock }}
	m, err := rivulet.NewMembership(o)
	if err != nil {
		t.Fatal(err)
	}
	labels := map[string]string{"role": "worker"}
	first, err := m.Register(ctx, rivulet.Registration{ID: "w", Address: "worker:1", Session: "process-1", Labels: labels})
	if err != nil {
		t.Fatal(err)
	}
	labels["role"] = "changed"
	again, err := m.Register(ctx, rivulet.Registration{ID: "w", Address: "worker:1", Session: "process-1"})
	if err != nil || again.Generation != first.Generation || again.Labels["role"] != "worker" {
		t.Fatal(again, err)
	}
	clock = clock.Add(2 * time.Second)
	expired, err := m.Expire(ctx)
	if err != nil || len(expired) != 1 || expired[0].State != rivulet.Suspect {
		t.Fatal(expired, err)
	}
	if err = m.Heartbeat(ctx, "w", "process-1", first.Generation); err != nil {
		t.Fatal(err)
	}
	if err = m.Drain(ctx, "w", first.Generation); err != nil {
		t.Fatal(err)
	}
	if err = m.Heartbeat(ctx, "w", "process-1", first.Generation); err != nil {
		t.Fatal(err)
	}
	list, _ := m.List(ctx)
	if list[0].State != rivulet.Draining {
		t.Fatal("heartbeat cleared maintenance")
	}
	m, err = rivulet.NewMembership(o)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := m.Register(ctx, rivulet.Registration{ID: "w", Address: "worker:2", Session: "process-2"})
	if err != nil || replacement.Generation <= first.Generation {
		t.Fatal(replacement, err)
	}
	if err = m.Heartbeat(ctx, "w", "process-1", first.Generation); err == nil {
		t.Fatal("old incarnation heartbeat accepted")
	}
	if err = m.Leave(ctx, "w", replacement.Generation); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Register(ctx, rivulet.Registration{ID: "w", Address: "worker:2", Session: "process-2"}); err == nil {
		t.Fatal("departed session revived")
	}
}
