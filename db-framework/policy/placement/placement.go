package placement

import (
	"fmt"
	"sort"
)

type Node struct {
	ID, Host, Zone              string
	Capacity, Load, PrimaryLoad float64
}
type Assignment struct {
	Shard, Primary string
	Followers      []string
}
type Options struct {
	Shard     string
	Followers int
	Nodes     []Node
	Seed      int
}
type Policy interface {
	Place(Options) (Assignment, error)
}

func validate(o Options) error {
	if o.Shard == "" || o.Followers < 0 || len(o.Nodes) < o.Followers+1 {
		return fmt.Errorf("insufficient nodes or invalid placement")
	}
	seen := map[string]bool{}
	for _, n := range o.Nodes {
		if n.ID == "" || n.Host == "" || seen[n.ID] {
			return fmt.Errorf("node identity and host required")
		}
		seen[n.ID] = true
	}
	return nil
}
func assign(o Options, nodes []Node, distinctZone bool) (Assignment, error) {
	out := Assignment{Shard: o.Shard}
	hosts, zones := map[string]bool{}, map[string]bool{}
	for _, n := range nodes {
		if hosts[n.Host] || (distinctZone && (n.Zone == "" || zones[n.Zone])) {
			continue
		}
		hosts[n.Host] = true
		zones[n.Zone] = true
		if out.Primary == "" {
			out.Primary = n.ID
		} else {
			out.Followers = append(out.Followers, n.ID)
		}
		if len(out.Followers) == o.Followers {
			return out, nil
		}
	}
	return Assignment{}, fmt.Errorf("not enough distinct failure domains")
}

type RoundRobin struct{}

func (RoundRobin) Place(o Options) (Assignment, error) {
	if err := validate(o); err != nil {
		return Assignment{}, err
	}
	nodes := make([]Node, len(o.Nodes))
	offset := ((o.Seed % len(o.Nodes)) + len(o.Nodes)) % len(o.Nodes)
	for i := range nodes {
		nodes[i] = o.Nodes[(i+offset)%len(o.Nodes)]
	}
	return assign(o, nodes, false)
}

type Weighted struct{}

func (Weighted) Place(o Options) (Assignment, error) {
	if err := validate(o); err != nil {
		return Assignment{}, err
	}
	nodes := append([]Node(nil), o.Nodes...)
	for _, n := range nodes {
		if n.Capacity <= 0 {
			return Assignment{}, fmt.Errorf("positive capacity required")
		}
	}
	sort.SliceStable(nodes, func(i, j int) bool { return (nodes[i].Load+1)/nodes[i].Capacity < (nodes[j].Load+1)/nodes[j].Capacity })
	return assign(o, nodes, false)
}

type LoadAware struct{}

func (LoadAware) Place(o Options) (Assignment, error) {
	if err := validate(o); err != nil {
		return Assignment{}, err
	}
	nodes := append([]Node(nil), o.Nodes...)
	sort.SliceStable(nodes, func(i, j int) bool { a, b := nodes[i], nodes[j]; return a.Load+a.PrimaryLoad < b.Load+b.PrimaryLoad })
	return assign(o, nodes, false)
}

type FailureDomain struct{ Prefer Policy }

func (p FailureDomain) Place(o Options) (Assignment, error) {
	if err := validate(o); err != nil {
		return Assignment{}, err
	}
	if p.Prefer == nil {
		p.Prefer = LoadAware{}
	}
	base, err := p.Prefer.Place(o)
	if err != nil {
		return Assignment{}, err
	}
	nodes := append([]Node(nil), o.Nodes...)
	for i, n := range nodes {
		if n.ID == base.Primary {
			nodes[0], nodes[i] = nodes[i], nodes[0]
			break
		}
	}
	return assign(o, nodes, true)
}
