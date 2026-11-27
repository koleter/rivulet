package profile

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

type Diagnostics struct {
	Node                        string
	Initialized, Healthy, Ready bool
	Reason                      string
	Replicas                    []framework.ReplicaDiagnostic
}

func (r *Runtime) Diagnostics(ctx context.Context, probe bool) Diagnostics {
	r.mu.Lock()
	kernel, topology, closed := r.kernel, r.topology, r.closed
	r.mu.Unlock()
	node := "local"
	if r.config.Cluster != nil {
		node = r.config.Cluster.Node
	}
	d := Diagnostics{Node: node, Initialized: r.ready.Load(), Healthy: kernel != nil && !closed}
	if !d.Healthy {
		d.Reason = "runtime stopped"
		return d
	}
	d.Replicas = kernel.Diagnostics()
	for _, replica := range d.Replicas {
		if !replica.Status.ControlReady {
			d.Healthy = false
			d.Reason = "local storage unavailable"
		}
	}
	d.Ready = d.Healthy && d.Initialized
	if !d.Ready || !probe || topology == nil {
		return d
	}
	t, err := topology.Snapshot(ctx)
	if err != nil {
		d.Ready = false
		d.Reason = "topology unavailable"
		return d
	}
	client, err := kernel.Client()
	if err != nil {
		d.Ready = false
		d.Reason = err.Error()
		return d
	}
	for _, g := range t.Groups {
		if g.Switch != nil || (g.ChangeID != "" && t.Placements[g.ChangeID].Stage != rivulet.PlacementCopying) {
			d.Ready = false
			d.Reason = "ownership transition"
			return d
		}
		remote, err := client.Replica(g.ID, g.Primary)
		if err != nil {
			d.Ready = false
			d.Reason = err.Error()
			return d
		}
		s, err := remote.Status(ctx)
		if err != nil || !s.Available || s.Role != replication.Primary || s.Epoch != g.Epoch {
			d.Ready = false
			d.Reason = "primary unavailable"
			return d
		}
		count := 0
		for _, id := range g.Followers {
			if g.Recovering[id] != 0 {
				continue
			}
			n, e := client.Replica(g.ID, id)
			if e != nil {
				continue
			}
			s, e := n.Status(ctx)
			if e == nil && s.Available && s.Role == replication.Follower && s.Epoch == g.Epoch && (!g.RequireDurable || s.Persistent) {
				count++
			}
		}
		required := len(g.Followers)
		if g.Policy != nil && g.Policy.Kind == "count" {
			required = g.Policy.Count
		}
		if count < required {
			d.Ready = false
			d.Reason = "required ACK members unavailable"
			return d
		}
	}
	state, err := core.Call(ctx, client.Backend(r.config.Cluster.JournalShard), core.Command{Op: "snapshot_building"})
	if err != nil {
		d.Ready = false
		d.Reason = err.Error()
	} else if state.Snapshot != nil && state.Snapshot.State == "maintenance" {
		d.Ready = false
		d.Reason = "maintenance: " + state.Snapshot.ID
	}
	return d
}
func (r *Runtime) serveDiagnostics(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
	defer cancel()
	d := r.Diagnostics(ctx, req.URL.Path == "/ready")
	if req.URL.Path == "/metrics" {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		bit := func(b bool) int {
			if b {
				return 1
			}
			return 0
		}
		fmt.Fprintf(w, "dbplan_initialized{node=%s} %d\ndbplan_healthy{node=%s} %d\n", strconv.Quote(d.Node), bit(d.Initialized), strconv.Quote(d.Node), bit(d.Healthy))
		for _, replica := range d.Replicas {
			s := replica.Status
			labels := fmt.Sprintf("node=%s,shard=%s", strconv.Quote(s.ID), strconv.Quote(s.Group))
			metrics := map[string]uint64{"epoch": s.Epoch, "committed": s.Committed, "applied": s.Applied, "durable": s.Durable, "checkpoint": s.Checkpoint, "log_retained_entries": replica.Resources.RetainedEntries, "log_cached_bytes": uint64(replica.Resources.CachedBytes), "replay_bytes": replica.Resources.ReplayBytes, "available": uint64(bit(s.Available)), "recovering": uint64(bit(s.Role == replication.Recovering)), "configuration_pending": uint64(bit(s.PendingConfiguration != "")), "retention_active": uint64(bit(s.RetentionID != ""))}
			for name, value := range metrics {
				fmt.Fprintf(w, "dbplan_replica_%s{%s} %d\n", name, labels, value)
			}
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if (req.URL.Path == "/ready" && !d.Ready) || (req.URL.Path == "/health" && !d.Healthy) {
		w.WriteHeader(503)
	}
	_ = json.NewEncoder(w).Encode(d)
}
