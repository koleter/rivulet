package framework_test

import (
	"context"
	"testing"
	"time"

	"dbplan/framework"
	"dbplan/framework/model"
	"dbplan/framework/policy/placement"
	"dbplan/framework/policy/routing"
)

func TestAutomaticPlacementWithOneFollower(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	o := options(t)
	o.Nodes = o.Nodes[:2]
	for i := range o.Nodes {
		o.Nodes[i].Host = o.Nodes[i].ID
		o.Nodes[i].Zone = o.Nodes[i].ID
	}
	o.Shards = o.Shards[:1]
	o.Shards[0].Primary = ""
	o.Shards[0].Followers = nil
	o.Shards[0].FollowerCount = 1
	o.Shards[0].ReadPolicy = routing.ReplicaRead{}
	o.Placement = placement.FailureDomain{}
	router, err := routing.New([]string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	o.Router = router
	f, err := framework.New(o)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err = f.Write(ctx, "one-follower", []model.Write{{Namespace: "ns", Key: "k", Value: []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	result, err := f.Get(ctx, "ns", "k")
	if err != nil || result.Cell == nil || string(result.Cell.Value) != "v" {
		t.Fatal(result, err)
	}
}
