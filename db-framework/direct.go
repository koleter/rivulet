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
	return f.ExecuteDirect(ctx, r)
}

// DirectService is an optional coordinator extension. Direct batches share the
// journal owner's admission gate with distributed snapshots and transactions.
type DirectService interface {
	ExecuteDirect(context.Context, core.Request) (core.Result, error)
}

func (f *Framework) ExecuteDirect(ctx context.Context, request core.Request) (core.Result, error) {
	if err := f.running(); err != nil {
		return core.Result{}, err
	}
	r, err := core.Normalize(request)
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

func (c *Client) WriteDirect(ctx context.Context, id string, writes []model.Write) (core.Result, error) {
	if c.options.Topology != nil {
		view, err := c.Refresh(ctx)
		if err != nil {
			return core.Result{}, err
		}
		return view.WriteDirect(ctx, id, writes)
	}
	r, err := c.options.Model.Plan(id, writes, c.options.Router)
	if err != nil {
		return core.Result{}, err
	}
	if len(r.Branches) != 1 {
		return core.Result{}, core.E(core.Unsupported, "direct writes require exactly one shard")
	}
	owner, err := c.owner(ctx)
	if err != nil {
		return core.Result{}, err
	}
	service, ok := owner.(DirectService)
	if !ok {
		return core.Result{}, core.E(core.Unsupported, "transport has no direct service")
	}
	out, err := service.ExecuteDirect(ctx, r)
	return out, mutationOutcome(err)
}
