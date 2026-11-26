package cluster_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"dbplan/cluster"
)

type target struct{ state cluster.Status }

func (t *target) Status() cluster.Status { return t.state }
func (t *target) ChangeRole(e uint64, r cluster.Role, _ uint64) error {
	t.state.Epoch = e
	t.state.Role = r
	return nil
}
func TestPromotionRequiresFenceEvidenceAndEpoch(t *testing.T) {
	ctx := context.Background()
	p := &target{cluster.Status{ID: "f", Group: "s", Role: cluster.Follower, Epoch: 1, Committed: 10, Available: true}}
	s := cluster.Switch{Group: "s", OldPrimary: "p", Epoch: 1, Candidates: []cluster.Candidate{{ID: "f", Committed: 10, Healthy: true}}, Targets: map[string]cluster.Target{"f": p}}
	fenced := false
	c := cluster.ManualFenced{Fencer: cluster.FenceFunc(func(context.Context, string, uint64) error { fenced = true; return nil }), Authority: &cluster.MemoryAuthority{}, Promotion: cluster.CommittedPrefix{}, Evidence: cluster.EvidenceFunc(func(context.Context, string, uint64) (uint64, error) {
		if !fenced {
			t.Fatal("evidence read before old primary fenced")
		}
		return 11, nil
	})}
	if _, err := c.Switch(ctx, s); err == nil || p.state.Role != cluster.Follower {
		t.Fatal("promoted without complete committed prefix")
	}
	c.Evidence = cluster.EvidenceFunc(func(context.Context, string, uint64) (uint64, error) { return 10, nil })
	id, err := c.Switch(ctx, s)
	if err != nil || id != "f" || p.state.Epoch != 2 {
		t.Fatal(id, err)
	}
	if _, err = c.Switch(ctx, s); err == nil {
		t.Fatal("stale switch accepted")
	}
}
func TestAuthorityRestartAndHeartbeat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epoch.db")
	e, err := cluster.OpenFileStore(cluster.FileStoreOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	a := &cluster.DurableAuthority{Store: e}
	if n, err := a.Acquire(context.Background(), "s", 1); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	e, err = cluster.OpenFileStore(cluster.FileStoreOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	a = &cluster.DurableAuthority{Store: e}
	if _, err = a.Acquire(context.Background(), "s", 1); err == nil {
		t.Fatal("epoch lost after restart")
	}
	h := cluster.Heartbeat{Attempts: 2, Timeout: time.Second, Probe: func(context.Context, string) error { return errors.New("offline") }}
	if failed, err := h.Failed(context.Background(), "p"); err != nil || !failed {
		t.Fatal(failed, err)
	}
}

func TestPlannedAndAutomaticControllers(t *testing.T) {
	for _, automatic := range []bool{false, true} {
		t.Run(map[bool]string{false: "planned", true: "automatic"}[automatic], func(t *testing.T) {
			p := &target{cluster.Status{ID: "f", Group: "s", Role: cluster.Follower, Epoch: 1, Committed: 1, Available: true}}
			request := cluster.Switch{Group: "s", OldPrimary: "p", Epoch: 1, Candidates: []cluster.Candidate{{ID: "f", Committed: 1, Healthy: true}}, Targets: map[string]cluster.Target{"f": p}}
			fenced, drained := false, false
			manual := cluster.ManualFenced{Fencer: cluster.FenceFunc(func(context.Context, string, uint64) error { fenced = true; return nil }), Authority: &cluster.MemoryAuthority{}, Promotion: cluster.Priority{}, Evidence: cluster.EvidenceFunc(func(context.Context, string, uint64) (uint64, error) { return 1, nil })}
			var controller cluster.FailoverController
			if automatic {
				controller = cluster.AutomaticFenced{ManualFenced: manual, Detector: cluster.Heartbeat{Attempts: 1, Timeout: time.Second, Probe: func(context.Context, string) error { return errors.New("offline") }}}
			} else {
				controller = cluster.Planned{ManualFenced: manual, Drain: func(context.Context, string) error { drained = true; return nil }, CatchUp: func(_ context.Context, s cluster.Switch) (cluster.Switch, error) { return s, nil }}
			}
			if _, err := controller.Switch(context.Background(), request); err != nil || !fenced || (!automatic && !drained) {
				t.Fatal(err, fenced, drained)
			}
		})
	}
}
