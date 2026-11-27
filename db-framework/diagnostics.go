package framework

import (
	"github.com/koleter/rivulet/replication"
	"sort"
)

// ReplicaDiagnostic is a bounded snapshot of local replica state. No remote
// request or election is triggered by a metrics scrape.
type ReplicaDiagnostic struct {
	Status    replication.Status
	Resources replication.ResourceStats
}

func (f *Framework) Diagnostics() []ReplicaDiagnostic {
	f.mu.Lock()
	var nodes []Replica
	for _, group := range f.replicas {
		for _, node := range group {
			nodes = append(nodes, node)
		}
	}
	f.mu.Unlock()
	out := make([]ReplicaDiagnostic, 0, len(nodes))
	for _, node := range nodes {
		d := ReplicaDiagnostic{Status: node.Status()}
		if resource, ok := node.(interface {
			Resources() replication.ResourceStats
		}); ok {
			d.Resources = resource.Resources()
		}
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Status.Group != out[j].Status.Group {
			return out[i].Status.Group < out[j].Status.Group
		}
		return out[i].Status.ID < out[j].Status.ID
	})
	return out
}
