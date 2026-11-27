package framework_test

import (
	"context"
	"testing"

	"dbplan/framework"
	"github.com/koleter/rivulet"
)

func TestMetadataClientDoesNotAcceptAnOldEpochPrimary(t *testing.T) {
	o := options(t)
	f := start(t, context.Background(), o)
	defer f.Close()
	for i := range o.Nodes {
		o.Nodes[i].Endpoint = f.NodeURL(o.Nodes[i].ID)
	}
	meta, err := framework.TopologyFromOptions(o)
	if err != nil {
		t.Fatal(err)
	}
	g := meta.Groups["a"]
	g.Epoch = 2
	meta.Groups["a"] = g
	provider, err := rivulet.NewStaticTopology(meta)
	if err != nil {
		t.Fatal(err)
	}
	co := clientOptions(f, o)
	co.Topology = provider
	c, err := framework.NewClient(co)
	if err != nil {
		t.Fatal(err)
	}
	before := f.Replica("a", "n1").Status().Last
	if _, err = c.Execute(context.Background(), request("stale-epoch")); err == nil {
		t.Fatal("metadata epoch ignored")
	}
	if f.Replica("a", "n1").Status().Last != before {
		t.Fatal("stale primary received business mutation")
	}
}
