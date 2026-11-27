package profile

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"dbplan/framework"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

func TestConfiguredClusterExpandsMovesRemovesAndRestartsWithoutChangingKeyRoute(t *testing.T) {
	configs := clusterConfigs(t, true)
	path := filepath.Join(t.TempDir(), "topology.state")
	for i := range configs {
		configs[i].Cluster.TopologyPath = path
	}
	control, err := OpenControl(configs[0], nil)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	ctx, cancel := context.WithTimeout(context.Background(), testControlTimeout(60*time.Second))
	defer cancel()
	if err = control.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var runtimes []*Runtime
	for _, c := range configs {
		runtimes = append(runtimes, start(t, c))
	}
	awaitReady(t, runtimes...)
	db := connect(t, runtimes[1])
	router, _ := routing.New([]string{"a", "b", "c"})
	key := ""
	for i := 0; key == ""; i++ {
		candidate := fmt.Sprint("placement-", i)
		if router.Route(kv.Key("app", candidate)) == "a" {
			key = candidate
		}
	}
	exec(t, db, "INSERT INTO kv (`key`,value) VALUES (?,?)", key, "survives")
	manager, err := control.PlacementManager(nil, replication.TransferOptions{MaxBytes: 10 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for i, test := range []struct {
		primary   string
		followers []string
	}{{"n1", []string{"n2", "n3"}}, {"n3", []string{"n1", "n2"}}, {"n3", []string{"n2"}}} {
		topology, err := control.Store.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		g := topology.Groups["a"]
		op, err := manager.Place(ctx, rivulet.PlacementPlan{ID: fmt.Sprintf("change-%d", i), Group: "a", Primary: test.primary, Followers: test.followers, ExpectedEpoch: g.Epoch, Policy: *g.Policy})
		if err != nil {
			t.Fatalf("stage %d (%s): %+v %v", i, op.Stage, op, err)
		}
		if op.Stage != rivulet.PlacementDone {
			t.Fatal(op)
		}
		want(t, db, key, []byte("survives"))
		exec(t, db, "UPDATE kv SET value='survives' WHERE `key`=?", key)
		updated, err := control.Store.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if updated.Groups["a"].Epoch != g.Epoch+1 || updated.Groups["a"].Primary != test.primary {
			t.Fatal("placement not published", updated.Groups["a"])
		}
		if i == 1 {
			closeRuntime(t, runtimes[2])
			runtimes[2] = start(t, configs[2])
			awaitReady(t, runtimes[2])
			want(t, db, key, []byte("survives"))
		}
	}
	if replica := runtimes[0].kernel.Replica("a", "n1"); replica != nil && replica.Status().Available {
		t.Fatal("removed replica still serves data")
	}
}

type placementReplyLoss struct {
	rivulet.PlacementBackend
	phase string
	lost  bool
}

func (b *placementReplyLoss) fail(phase string, err error) error {
	if err == nil && b.phase == phase && !b.lost {
		b.lost = true
		return fmt.Errorf("reply lost after %s persisted", phase)
	}
	return err
}
func (b *placementReplyLoss) Prepare(ctx context.Context, o rivulet.PlacementOperation) error {
	return b.fail("copy", b.PlacementBackend.Prepare(ctx, o))
}
func (b *placementReplyLoss) Quiesce(ctx context.Context, id string) error {
	return b.fail("barrier", b.PlacementBackend.Quiesce(ctx, id))
}
func (b *placementReplyLoss) Freeze(ctx context.Context, o rivulet.PlacementOperation) (uint64, error) {
	cut, err := b.PlacementBackend.Freeze(ctx, o)
	return cut, b.fail("freeze", err)
}
func (b *placementReplyLoss) Configure(ctx context.Context, o rivulet.PlacementOperation) error {
	return b.fail("configure", b.PlacementBackend.Configure(ctx, o))
}
func (b *placementReplyLoss) Publish(ctx context.Context, o rivulet.PlacementOperation) error {
	return b.fail("publish", b.PlacementBackend.Publish(ctx, o))
}
func (b *placementReplyLoss) Finish(ctx context.Context, o rivulet.PlacementOperation) error {
	return b.fail("finish", b.PlacementBackend.Finish(ctx, o))
}

func TestPlacementRestartsEveryPhaseAfterLostReply(t *testing.T) {
	for _, phase := range []string{"copy", "barrier", "freeze", "configure", "publish", "finish"} {
		t.Run(phase, func(t *testing.T) {
			configs := clusterConfigs(t, true)
			path := filepath.Join(t.TempDir(), "topology.state")
			for i := range configs {
				configs[i].Cluster.TopologyPath = path
			}
			ctx, cancel := context.WithTimeout(context.Background(), testControlTimeout(60*time.Second))
			defer cancel()
			control, err := OpenControl(configs[0], nil)
			if err != nil {
				t.Fatal(err)
			}
			defer control.Close()
			if err = control.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			var nodes []*Runtime
			for _, c := range configs {
				nodes = append(nodes, start(t, c))
			}
			awaitReady(t, nodes...)
			db := connect(t, nodes[1])
			exec(t, db, "INSERT INTO kv (`key`,value) VALUES ('saved','before')")
			_ = db.Close()
			backend, err := framework.NewPlacementBackend(framework.PlacementBackendOptions{Client: control.Client})
			if err != nil {
				t.Fatal(err)
			}
			loss := &placementReplyLoss{PlacementBackend: backend, phase: phase}
			manager, err := framework.NewManager(framework.ManagerOptions{Store: control.Store, Ownership: control.Ownership, Transport: control.transport, Placement: loss})
			if err != nil {
				t.Fatal(err)
			}
			topology, err := control.Store.Snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			g := topology.Groups["a"]
			// Moving to a new learner also removes the original primary. Restart every
			// process with its old config while the durable operation is incomplete.
			if _, err = manager.Place(ctx, rivulet.PlacementPlan{ID: "resume-test", Group: "a", Primary: "n3", Followers: []string{"n2"}, ExpectedEpoch: g.Epoch, Policy: *g.Policy}); err == nil || !loss.lost {
				t.Fatal("fault not exercised", err)
			}
			for _, node := range nodes {
				closeRuntime(t, node)
			}
			for i, c := range configs {
				nodes[i] = start(t, c)
			}
			resumed, err := control.PlacementManager(nil, replication.TransferOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = resumed.ResumePlacement(ctx, "resume-test"); err != nil {
				t.Fatal("resume after restart", err)
			}
			awaitReady(t, nodes...)
			db = connect(t, nodes[0])
			want(t, db, "saved", []byte("before"))
			exec(t, db, "UPDATE kv SET value='after' WHERE `key`='saved'")
		})
	}
}

func TestNewlyRegisteredNodePlacementSurvivesOldConfigRestart(t *testing.T) {
	configs := clusterConfigs(t, true)
	path := filepath.Join(t.TempDir(), "topology")
	for i := range configs {
		configs[i].Cluster.TopologyPath = path
	}
	control, err := OpenControl(configs[0], nil)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	ctx, cancel := context.WithTimeout(context.Background(), testControlTimeout(60*time.Second))
	defer cancel()
	if err = control.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var nodes []*Runtime
	for _, c := range configs {
		nodes = append(nodes, start(t, c))
	}
	awaitReady(t, nodes...)
	// n4 did not exist in any original config. Its own config declares the full
	// domain, while original gateways keep their old node seed lists on disk.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	raw, err := json.Marshal(configs[0])
	if err != nil {
		t.Fatal(err)
	}
	var extra Config
	if err = json.Unmarshal(raw, &extra); err != nil {
		t.Fatal(err)
	}
	extra.Storage.Path = filepath.Join(t.TempDir(), "n4")
	extra.Cluster.Node = "n4"
	extra.Cluster.Address = address
	extra.Cluster.Nodes = append(extra.Cluster.Nodes, ClusterNode{ID: "n4", Endpoint: "http://" + address})
	if err = control.RegisterNode(ctx, rivulet.NodeInfo{ID: "n4", Endpoint: "http://" + address}); err != nil {
		t.Fatal(err)
	}
	spare := start(t, extra)
	awaitReady(t, spare)
	db := connect(t, nodes[1])
	exec(t, db, "INSERT INTO kv (`key`,value) VALUES ('registered','saved')")
	manager, err := control.PlacementManager(nil, replication.TransferOptions{})
	if err != nil {
		t.Fatal(err)
	}
	topology, err := control.Store.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	g := topology.Groups["a"]
	if _, err = manager.Place(ctx, rivulet.PlacementPlan{ID: "registered-move", Group: "a", Primary: "n4", Followers: []string{"n2"}, ExpectedEpoch: g.Epoch, Policy: *g.Policy}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		closeRuntime(t, nodes[i])
		nodes[i] = start(t, configs[i])
		awaitReady(t, nodes[i])
	}
	restarted := connect(t, nodes[0])
	want(t, restarted, "registered", []byte("saved"))
}
