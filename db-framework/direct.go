package framework

import (
	"context"

	core "dbplan/framework/api"
	"dbplan/framework/model"
)

// WriteDirect submits exactly one shard batch without a transaction journal or
// prepare phase. Atomic engine application and replication still apply. The ID
// is an idempotency key; a batch must not be split across shards.
func (f *Framework) WriteDirect(ctx context.Context, id string, writes []model.Write) (core.Result, error) {
	if err := f.running(); err != nil {
		return core.Result{}, err
	}
	r, err := f.options.Model.Plan(id, writes, f.options.Router)
	if err != nil {
		return core.Result{}, err
	}
	if len(r.Branches) != 1 {
		return core.Result{}, core.E(core.Unsupported, "direct writes require exactly one shard")
	}
	leave, err := f.options.CoordinatorGate.EnterExecution(ctx)
	if err != nil {
		return core.Result{}, err
	}
	defer leave()
	journal, err := f.journalOwner(ctx)
	if err != nil {
		return core.Result{}, err
	}
	building, err := core.Call(ctx, journal, core.Command{Op: "snapshot_building"})
	if err != nil {
		return core.Result{}, err
	}
	if building.Snapshot != nil && building.Snapshot.ID != "" {
		return core.Result{}, core.E(core.InDoubt, "snapshot is building")
	}
	b := r.Branches[0]
	backend := f.clients[b.Participant]
	if backend == nil {
		return core.Result{}, core.E(core.Invalid, "unknown direct shard")
	}
	return core.Call(ctx, backend, core.Command{Op: "direct", ID: r.ID, Branch: &b})
}
