package rivulet_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	c "github.com/koleter/rivulet"
)

func topology() c.Topology {
	return c.Topology{Format: 1, Revision: 1, Nodes: map[string]c.NodeInfo{"a": {ID: "a", Endpoint: "http://a"}, "b": {ID: "b", Endpoint: "http://b"}}, Groups: map[string]c.GroupInfo{"g": {ID: "g", Primary: "a", Followers: []string{"b"}, Epoch: 1}}, Rejoins: map[string]c.RejoinOperation{}}
}
func TestTopologyStaticDurableCASAndOwnership(t *testing.T) {
	ctx := context.Background()
	initial := topology()
	static, err := c.NewStaticTopology(initial)
	if err != nil {
		t.Fatal(err)
	}
	initial.Groups["g"] = c.GroupInfo{}
	snapshot, err := static.Snapshot(ctx)
	if err != nil || snapshot.Groups["g"].Primary != "a" {
		t.Fatal("caller owns static provider state", snapshot, err)
	}
	path := filepath.Join(t.TempDir(), "topology.state")
	file, err := c.OpenFileStore(c.FileStoreOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	store, err := c.NewStoredTopology(c.TopologyOptions{Store: file})
	if err != nil {
		t.Fatal(err)
	}
	if err = store.CompareAndSwap(ctx, 0, topology()); err != nil {
		t.Fatal(err)
	}
	if err = store.CompareAndSwap(ctx, 0, topology()); !errors.Is(err, c.ErrTopologyConflict) {
		t.Fatal("stale revision accepted", err)
	}
	next := topology()
	next.Revision = 2
	g := next.Groups["g"]
	g.Primary = "b"
	g.Followers = []string{"a"}
	next.Groups["g"] = g
	if err = store.CompareAndSwap(ctx, 1, next); err == nil {
		t.Fatal("changed membership without new epoch")
	}
	g.Epoch = 2
	next.Groups["g"] = g
	if err = store.CompareAndSwap(ctx, 1, next); err != nil {
		t.Fatal(err)
	}
	reader, _ := c.NewStoredTopology(c.TopologyOptions{Store: file, ReadOnly: true})
	loaded, err := reader.Snapshot(ctx)
	if err != nil || loaded.Groups["g"].Primary != "b" || loaded.Revision != 2 {
		t.Fatal("restart lost topology", loaded, err)
	}
	loaded.Revision++
	if err = reader.CompareAndSwap(ctx, 2, loaded); err == nil {
		t.Fatal("read-only provider wrote metadata")
	}
}

type topologyTarget struct {
	status c.Status
	fail   bool
}

func (t *topologyTarget) Status() c.Status { return t.status }
func (t *topologyTarget) ChangeRole(epoch uint64, role c.Role, _ uint64) error {
	t.status.Epoch = epoch
	t.status.Role = role
	if t.fail {
		t.fail = false
		return errors.New("reply lost after role persisted")
	}
	return nil
}
func TestManagedSwitchResumesAfterPersistedRoleReplyLoss(t *testing.T) {
	ctx := context.Background()
	file, err := c.OpenFileStore(c.FileStoreOptions{Path: filepath.Join(t.TempDir(), "metadata.state")})
	if err != nil {
		t.Fatal(err)
	}
	store, _ := c.NewStoredTopology(c.TopologyOptions{Store: file})
	if err = store.CompareAndSwap(ctx, 0, topology()); err != nil {
		t.Fatal(err)
	}
	targetB := &topologyTarget{status: c.Status{ID: "b", Group: "g", Epoch: 1, Role: c.Follower, Committed: 5, Available: true}, fail: true}
	controller := c.ManagedFailover{Store: store, Fencer: c.FenceFunc(func(context.Context, string, uint64) error { return nil }), Promotion: c.CommittedPrefix{}, Evidence: c.EvidenceFunc(func(context.Context, string, uint64) (uint64, error) { return 5, nil })}
	targets := map[string]c.Target{"b": targetB}
	if _, err = controller.Switch(ctx, c.Switch{Group: "g", OldPrimary: "a", Epoch: 1, Candidates: []c.Candidate{{ID: "b", Committed: 5, Healthy: true}}, Targets: targets}); err == nil {
		t.Fatal("injected reply loss ignored")
	}
	reopened, _ := c.NewStoredTopology(c.TopologyOptions{Store: file})
	controller.Store = reopened
	if primary, err := controller.Resume(ctx, "g", targets); err != nil || primary != "b" {
		t.Fatal(primary, err)
	}
	if primary, err := controller.Resume(ctx, "g", targets); err != nil || primary != "b" {
		t.Fatal("completed switch retry", primary, err)
	}
	state, err := reopened.Snapshot(ctx)
	if err != nil || state.Groups["g"].Switch != nil || state.Groups["g"].Epoch != 2 || state.Groups["g"].Recovering["a"] != 1 {
		t.Fatal(state, err)
	}
}
