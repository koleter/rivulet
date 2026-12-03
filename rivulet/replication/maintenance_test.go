package replication_test

import (
	"context"
	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
	"path/filepath"
	"testing"
)

func TestMaintenanceSurvivesRoleAndPublicationCrashes(t *testing.T) {
	ctx := context.Background()
	for _, stage := range []string{"before-role", "after-role", "published"} {
		t.Run(stage, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "f.wal")
			f := walNode(t, r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower, LogStore: openLog(t, path)})
			p := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, Members: []string{"f"}, Downstream: []r.Peer{f}, AckPolicy: r.Count(1)})
			if _, err := p.Execute(ctx, payload("keep", 9)); err != nil {
				t.Fatal(err)
			}
			_ = f.Close()
			ticket := rivulet.SwitchTicket{Group: "g", Node: "f", OldPrimary: "p", NewPrimary: "f", PreviousEpoch: 1, Epoch: 2, RequiredCommit: 1, Role: rivulet.Primary}
			makeOptions := func(role rivulet.Role) r.Options {
				return r.Options{ID: "f", Group: "g", Epoch: 2, Role: role, SwitchRecovery: &ticket, LogStore: openLog(t, path), NewStateMachine: counter.New, Promotion: &r.PrimaryOptions{AckPolicy: r.Count(0), AckCondition: r.Received{}}}
			}
			n := walNode(t, makeOptions(rivulet.Maintenance))
			if stage != "before-role" {
				if err := n.ChangeRole(2, rivulet.Primary, 1); err != nil {
					t.Fatal(err)
				}
			}
			_ = n.Close()
			role := rivulet.Maintenance
			if stage == "published" {
				role = rivulet.Primary
			}
			n = walNode(t, makeOptions(role))
			if n.Status().Available || !n.Status().ControlReady || n.Status().Role != rivulet.Maintenance {
				t.Fatal(n.Status())
			}
			if _, err := n.Execute(ctx, payload("forbidden", 100)); err == nil {
				t.Fatal("maintenance served writes")
			}
			if _, err := n.Read(ctx, []byte("value"), 0); err == nil {
				t.Fatal("maintenance served reads")
			}
			if _, err := n.Sync(ctx, r.Frame{Group: "g", Epoch: 2, Probe: true}); err == nil {
				t.Fatal("maintenance supplied ACK")
			}
			if stage == "before-role" {
				if err := n.ReleaseSwitch(ctx, ticket); err == nil {
					t.Fatal("released before role persisted")
				}
				if err := n.ChangeRole(3, rivulet.Primary, 1); err == nil {
					t.Fatal("wrong epoch accepted")
				}
				if n.Status().Role != rivulet.Maintenance {
					t.Fatal("rejected role change enabled traffic")
				}
				if err := n.ChangeRole(2, rivulet.Primary, 1); err != nil {
					t.Fatal(err)
				}
			}
			bad := ticket
			bad.RequiredCommit++
			if err := n.ReleaseSwitch(ctx, bad); err == nil {
				t.Fatal("wrong ticket released")
			}
			if err := n.ReleaseSwitch(ctx, ticket); err != nil {
				t.Fatal(err)
			}
			if err := n.ReleaseSwitch(ctx, ticket); err != nil {
				t.Fatal("release retry", err)
			}
			if value(t, n) != 9 {
				t.Fatal("state lost")
			}
			_ = n.Close()
			n = walNode(t, makeOptions(rivulet.Primary))
			if n.Status().Epoch != 2 || !n.Status().Available || value(t, n) != 9 {
				t.Fatal(n.Status())
			}
		})
	}
}

func TestMaintenanceRejectsMissingOrConflictingLocalProof(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.wal")
	n := walNode(t, r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower, LogStore: openLog(t, path)})
	_ = n.Close()
	ticket := rivulet.SwitchTicket{Group: "g", Node: "f", OldPrimary: "p", NewPrimary: "f", PreviousEpoch: 1, Epoch: 2, RequiredCommit: 5, Role: rivulet.Primary}
	log := openLog(t, path)
	_, err := r.OpenStorageForTest(r.Options{ID: "f", Group: "g", Epoch: 2, Role: rivulet.Maintenance, SwitchRecovery: &ticket, LogStore: log, NewStateMachine: counter.New})
	_ = log.Close()
	if err == nil {
		t.Fatal("insufficient committed prefix accepted")
	}
	log = openLog(t, filepath.Join(t.TempDir(), "missing.wal"))
	_, err = r.OpenStorageForTest(r.Options{ID: "f", Group: "g", Epoch: 2, Role: rivulet.Maintenance, SwitchRecovery: &ticket, LogStore: log, NewStateMachine: counter.New})
	_ = log.Close()
	if err == nil {
		t.Fatal("fresh empty store treated as survivor")
	}
}
