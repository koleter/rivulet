package routing_test

import (
	"dbplan/framework/policy/routing"
	"testing"
)

func TestRoutingAndReadPositions(t *testing.T) {
	r, err := routing.NewRange([]routing.Partition{{Start: "", End: "m", Shard: "a"}, {Start: "m", Shard: "b"}})
	if err != nil || r.Route("l") != "a" || r.Route("m") != "b" {
		t.Fatal("range boundary")
	}
	e, err := routing.NewExplicit(map[string]string{"x": "override"}, r)
	if err != nil || e.Route("x") != "override" || e.Route("z") != "b" {
		t.Fatal("explicit fallback")
	}
	replicas := []routing.Replica{{ID: "p", Primary: true, Healthy: true, Applied: 10, LatencyNanos: 20}, {ID: "f", Healthy: true, Applied: 9, LatencyNanos: 1}}
	selected, err := (routing.SessionRead{Prefer: routing.ReplicaRead{AllowPrimary: true}}).Select(replicas, 10)
	if err != nil || selected.ID != "p" {
		t.Fatal("session read ignored commit position")
	}
	if _, err = (routing.ReplicaRead{}).Select(replicas, 10); err == nil {
		t.Fatal("stale follower selected")
	}
}
