package routing

import (
	"fmt"
	"sort"
)

type Router interface{ Route(string) string }
type Partition struct{ Start, End, Shard string }
type Range struct{ partitions []Partition }

func NewRange(parts []Partition) (*Range, error) {
	p := append([]Partition(nil), parts...)
	sort.Slice(p, func(i, j int) bool { return p[i].Start < p[j].Start })
	for i, v := range p {
		if v.Shard == "" || (v.End != "" && v.Start >= v.End) || (i > 0 && (p[i-1].End == "" || p[i-1].End > v.Start)) {
			return nil, fmt.Errorf("invalid or overlapping range")
		}
	}
	return &Range{p}, nil
}
func (r *Range) Route(key string) string {
	i := sort.Search(len(r.partitions), func(i int) bool { return r.partitions[i].Start > key }) - 1
	if i < 0 {
		return ""
	}
	p := r.partitions[i]
	if p.End != "" && key >= p.End {
		return ""
	}
	return p.Shard
}

type Explicit struct {
	routes   map[string]string
	fallback Router
}

func NewExplicit(routes map[string]string, fallback Router) (*Explicit, error) {
	copy := map[string]string{}
	for k, v := range routes {
		if v == "" {
			return nil, fmt.Errorf("empty shard")
		}
		copy[k] = v
	}
	return &Explicit{copy, fallback}, nil
}
func (e *Explicit) Route(key string) string {
	if s, ok := e.routes[key]; ok {
		return s
	}
	if e.fallback != nil {
		return e.fallback.Route(key)
	}
	return ""
}

type Replica struct {
	ID               string
	Primary, Healthy bool
	Applied          uint64
	LatencyNanos     int64
}
type ReadPolicy interface {
	Select([]Replica, uint64) (Replica, error)
}
type PrimaryRead struct{}

func (PrimaryRead) Select(replicas []Replica, min uint64) (Replica, error) {
	for _, r := range replicas {
		if r.Primary && r.Healthy && r.Applied >= min {
			return r, nil
		}
	}
	return Replica{}, fmt.Errorf("primary not ready")
}

type ReplicaRead struct{ AllowPrimary bool }

func (p ReplicaRead) Select(replicas []Replica, min uint64) (Replica, error) {
	for _, r := range replicas {
		if !r.Primary && r.Healthy && r.Applied >= min {
			return r, nil
		}
	}
	if p.AllowPrimary {
		return (PrimaryRead{}).Select(replicas, min)
	}
	return Replica{}, fmt.Errorf("no eligible follower")
}

type LowestLatency struct{}

func (LowestLatency) Select(replicas []Replica, min uint64) (Replica, error) {
	var best Replica
	found := false
	for _, r := range replicas {
		if r.Healthy && r.Applied >= min && (!found || r.LatencyNanos < best.LatencyNanos) {
			best = r
			found = true
		}
	}
	if !found {
		return best, fmt.Errorf("no eligible replica")
	}
	return best, nil
}

// SessionRead enforces a caller-provided commit position; callers can retry
// after replicas catch up. It does not promise a global multi-shard snapshot.
type SessionRead struct{ Prefer ReadPolicy }

func (s SessionRead) Select(r []Replica, min uint64) (Replica, error) {
	if s.Prefer == nil {
		return Replica{}, fmt.Errorf("read preference required")
	}
	return s.Prefer.Select(r, min)
}
