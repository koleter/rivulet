package placement_test

import (
	"dbplan/framework/policy/placement"
	"testing"
)

func TestPlacementPoliciesRespectHostsAndZones(t *testing.T) {
	nodes := []placement.Node{{ID: "a", Host: "h1", Zone: "z1", Capacity: 1, Load: 5}, {ID: "b", Host: "h2", Zone: "z2", Capacity: 4, Load: 0}, {ID: "c", Host: "h3", Zone: "z3", Capacity: 2, Load: 1}}
	for _, p := range []placement.Policy{placement.RoundRobin{}, placement.Weighted{}, placement.LoadAware{}, placement.FailureDomain{}} {
		a, err := p.Place(placement.Options{Shard: "s", Followers: 2, Nodes: nodes})
		if err != nil || len(a.Followers) != 2 {
			t.Fatal(a, err)
		}
	}
	nodes[2].Host = "h1"
	if _, err := (placement.RoundRobin{}).Place(placement.Options{Shard: "s", Followers: 2, Nodes: nodes}); err == nil {
		t.Fatal("same host used twice")
	}
}
