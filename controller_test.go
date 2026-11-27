package rivulet_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/koleter/rivulet"
)

type target struct{ state rivulet.Status }

func (t *target) Status() rivulet.Status { return t.state }
func (t *target) ChangeRole(e uint64, r rivulet.Role, _ uint64) error {
	t.state.Epoch = e
	t.state.Role = r
	return nil
}
func TestPromotionRequiresFenceEvidenceAndEpoch(t *testing.T) {
	ctx := context.Background()
	p := &target{rivulet.Status{ID: "f", Group: "s", Role: rivulet.Follower, Epoch: 1, Committed: 10, Available: true}}
	s := rivulet.Switch{Group: "s", OldPrimary: "p", Epoch: 1, Candidates: []rivulet.Candidate{{ID: "f", Committed: 10, Healthy: true}}, Targets: map[string]rivulet.Target{"f": p}}
	fenced := false
	c := rivulet.ManualFenced{Fencer: rivulet.FenceFunc(func(context.Context, string, uint64) error { fenced = true; return nil }), Authority: &rivulet.MemoryAuthority{}, Promotion: rivulet.CommittedPrefix{}, Evidence: rivulet.EvidenceFunc(func(context.Context, string, uint64) (uint64, error) {
		if !fenced {
			t.Fatal("evidence read before old primary fenced")
		}
		return 11, nil
	})}
	if _, err := c.Switch(ctx, s); err == nil || p.state.Role != rivulet.Follower {
		t.Fatal("promoted without complete committed prefix")
	}
	c.Evidence = rivulet.EvidenceFunc(func(context.Context, string, uint64) (uint64, error) { return 10, nil })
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
	e, err := rivulet.OpenFileStore(rivulet.FileStoreOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	a := &rivulet.DurableAuthority{Store: e}
	if n, err := a.Acquire(context.Background(), "s", 1); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	e, err = rivulet.OpenFileStore(rivulet.FileStoreOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	a = &rivulet.DurableAuthority{Store: e}
	if _, err = a.Acquire(context.Background(), "s", 1); err == nil {
		t.Fatal("epoch lost after restart")
	}
	h := rivulet.Heartbeat{Attempts: 2, Timeout: time.Second, Probe: func(context.Context, string) error { return errors.New("offline") }}
	if failed, err := h.Failed(context.Background(), "p"); err != nil || !failed {
		t.Fatal(failed, err)
	}
}

func TestPlannedAndAutomaticControllers(t *testing.T) {
	for _, automatic := range []bool{false, true} {
		t.Run(map[bool]string{false: "planned", true: "automatic"}[automatic], func(t *testing.T) {
			p := &target{rivulet.Status{ID: "f", Group: "s", Role: rivulet.Follower, Epoch: 1, Committed: 1, Available: true}}
			request := rivulet.Switch{Group: "s", OldPrimary: "p", Epoch: 1, Candidates: []rivulet.Candidate{{ID: "f", Committed: 1, Healthy: true}}, Targets: map[string]rivulet.Target{"f": p}}
			fenced, drained := false, false
			manual := rivulet.ManualFenced{Fencer: rivulet.FenceFunc(func(context.Context, string, uint64) error { fenced = true; return nil }), Authority: &rivulet.MemoryAuthority{}, Promotion: rivulet.Priority{}, Evidence: rivulet.EvidenceFunc(func(context.Context, string, uint64) (uint64, error) { return 1, nil })}
			var controller rivulet.FailoverController
			if automatic {
				controller = rivulet.AutomaticFenced{ManualFenced: manual, Detector: rivulet.Heartbeat{Attempts: 1, Timeout: time.Second, Probe: func(context.Context, string) error { return errors.New("offline") }}}
			} else {
				controller = rivulet.Planned{ManualFenced: manual, Drain: func(context.Context, string) error { drained = true; return nil }, CatchUp: func(_ context.Context, s rivulet.Switch) (rivulet.Switch, error) { return s, nil }}
			}
			if _, err := controller.Switch(context.Background(), request); err != nil || !fenced || (!automatic && !drained) {
				t.Fatal(err, fenced, drained)
			}
		})
	}
}
