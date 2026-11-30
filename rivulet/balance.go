package rivulet

import (
	"fmt"
	"math"
	"sort"
)

// BalanceOptions tunes PlanBalance.
type BalanceOptions struct {
	MaxMoves int                // maximum relocation steps, clamped to 1..64
	Weights  map[string]float64 // relative capacity weight per node, default 1
	Eligible map[string]bool    // nil uses all registered nodes; controllers should probe first
}

// PlanBalance is a deterministic pure planner. It relocates whole replication
// groups, preserving shard IDs, replica count, durability and ACK requirements.
// Each step moves one group to a strictly better weighted load score and
// returns the sequence of resulting PlacementPlans.
func PlanBalance(topology Topology, o BalanceOptions) ([]PlacementPlan, error) {
	if err := ValidateTopology(topology); err != nil {
		return nil, err
	}
	if o.MaxMoves == 0 {
		o.MaxMoves = 1
	}
	if o.MaxMoves < 0 || o.MaxMoves > 64 {
		return nil, fmt.Errorf("balance max moves must be 1..64")
	}
	weights := map[string]float64{}
	var nodes, groups []string
	for id := range topology.Nodes {
		weight := o.Weights[id]
		if weight == 0 {
			weight = 1
		}
		if math.IsNaN(weight) || math.IsInf(weight, 0) || weight <= 0 {
			return nil, fmt.Errorf("invalid node capacity weight")
		}
		weights[id] = weight
		if o.Eligible == nil || o.Eligible[id] {
			nodes = append(nodes, id)
		}
	}
	for id, g := range topology.Groups {
		if g.Switch == nil && g.ChangeID == "" && len(g.Recovering) == 0 && g.Policy != nil && (o.Eligible == nil || o.Eligible[g.Primary]) {
			groups = append(groups, id)
		}
	}
	sort.Strings(nodes)
	sort.Strings(groups)
	current := CloneTopology(topology)
	// score sums squared replica and (double-weighted) primary counts per
	// node, divided by node capacity; lower is better balanced.
	score := func(t Topology) float64 {
		replicas, primaries := map[string]int{}, map[string]int{}
		for _, g := range t.Groups {
			primaries[g.Primary]++
			replicas[g.Primary]++
			for _, id := range g.Followers {
				replicas[id]++
			}
		}
		total := 0.0
		for id, weight := range weights {
			total += (float64(replicas[id]*replicas[id]) + 2*float64(primaries[id]*primaries[id])) / weight
		}
		return total
	}
	var plans []PlacementPlan
	for step := 0; step < o.MaxMoves; step++ {
		bestScore := score(current) - 1e-9
		var best *PlacementPlan
		for _, group := range groups {
			g := current.Groups[group]
			for _, node := range nodes {
				if node != g.Primary {
					followers := append([]string(nil), g.Followers...)
					if Contains(followers, node) {
						for i, id := range followers {
							if id == node {
								followers[i] = g.Primary
							}
						}
					}
					candidate := PlacementPlan{Group: group, Primary: node, Followers: followers, ExpectedEpoch: g.Epoch, Policy: *g.Policy}
					copy := CloneTopology(current)
					copy.Groups[group] = GroupInfo{ID: group, Primary: node, Followers: followers, Epoch: g.Epoch + 1, Policy: g.Policy, RequireDurable: g.RequireDurable}
					value := score(copy)
					if value < bestScore {
						bestScore = value
						best = &candidate
					}
				}
				if !Contains(append([]string{g.Primary}, g.Followers...), node) {
					for index := range g.Followers {
						followers := append([]string(nil), g.Followers...)
						followers[index] = node
						candidate := PlacementPlan{Group: group, Primary: g.Primary, Followers: followers, ExpectedEpoch: g.Epoch, Policy: *g.Policy}
						copy := CloneTopology(current)
						newGroup := g
						newGroup.Followers = followers
						newGroup.Epoch++
						copy.Groups[group] = newGroup
						value := score(copy)
						if value < bestScore {
							bestScore = value
							best = &candidate
						}
					}
				}
			}
		}
		if best == nil {
			break
		}
		best.ID = fmt.Sprintf("balance-%d-%d-%s", topology.Revision, step, best.Group)
		if len(best.ID) > 96 {
			return nil, fmt.Errorf("group ID too long for balance operation")
		}
		plans = append(plans, *best)
		g := current.Groups[best.Group]
		g.Primary = best.Primary
		g.Followers = append([]string(nil), best.Followers...)
		g.Epoch++
		current.Groups[best.Group] = g
	}
	return plans, nil
}
