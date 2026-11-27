package rivulet_test

import (
	"reflect"
	"testing"

	c "github.com/koleter/rivulet"
)

func TestBalancePreservesReplicaCountsPolicyAndInput(t *testing.T) {
	topology := topology()
	topology.Nodes["c"] = c.NodeInfo{ID: "c", Endpoint: "http://c"}
	policy := c.ReplicationPolicy{Kind: "count", Count: 1, Condition: "durable"}
	topology.Groups = map[string]c.GroupInfo{}
	for _, id := range []string{"g1", "g2", "g3"} {
		topology.Groups[id] = c.GroupInfo{ID: id, Primary: "a", Followers: []string{"b"}, Epoch: 1, Policy: &policy, RequireDurable: true}
	}
	before := c.CloneTopology(topology)
	plans, err := c.PlanBalance(topology, c.BalanceOptions{MaxMoves: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(plans) == 0 || len(plans) > 2 {
		t.Fatal(plans)
	}
	if !reflect.DeepEqual(before, topology) {
		t.Fatal("planner mutated input")
	}
	for _, plan := range plans {
		if len(plan.Followers) != 1 || plan.Policy != policy || plan.AllowWeaken {
			t.Fatal("balance changed replication contract", plan)
		}
	}
	other, err := c.PlanBalance(topology, c.BalanceOptions{MaxMoves: 2})
	if err != nil || !reflect.DeepEqual(plans, other) {
		t.Fatal("balance plan is nondeterministic")
	}
	plans, err = c.PlanBalance(topology, c.BalanceOptions{Eligible: map[string]bool{"a": true}})
	if err != nil {
		t.Fatal(err)
	}
	if len(plans) != 0 {
		t.Fatal("planner selected unhealthy destination", plans)
	}
}
