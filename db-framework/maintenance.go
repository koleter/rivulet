package framework

import (
	"context"
	core "dbplan/framework/api"
	"github.com/koleter/rivulet"
)

// MaintenanceService holds a durable transaction-domain write barrier. The
// caller must finish or explicitly resume/end the SAME operation after a crash;
// no timeout silently reopens writes in the middle of a topology transition.
type MaintenanceService interface {
	BeginMaintenance(context.Context, string) error
	EndMaintenance(context.Context, string) error
}

func (f *Framework) BeginMaintenance(ctx context.Context, id string) error {
	if err := rivulet.CheckOwnership(ctx); err != nil {
		return err
	}
	if err := f.running(); err != nil {
		return err
	}
	leave, err := f.options.CoordinatorGate.EnterRecovery(ctx)
	if err != nil {
		return err
	}
	defer leave()
	journal, err := f.journalOwner(ctx)
	if err != nil {
		return err
	}
	if _, err = f.coordinator(false, journal).Recover(ctx); err != nil {
		return err
	}
	_, err = core.Call(ctx, journal, core.Command{Op: "maintenance_start", ID: id})
	return err
}
func (f *Framework) EndMaintenance(ctx context.Context, id string) error {
	if err := rivulet.CheckOwnership(ctx); err != nil {
		return err
	}
	if err := f.running(); err != nil {
		return err
	}
	leave, err := f.options.CoordinatorGate.EnterRecovery(ctx)
	if err != nil {
		return err
	}
	defer leave()
	journal, err := f.journalOwner(ctx)
	if err != nil {
		return err
	}
	_, err = core.Call(ctx, journal, core.Command{Op: "maintenance_end", ID: id})
	return err
}
func (c *Client) maintenance(ctx context.Context, id string, start bool) error {
	view, err := c.Refresh(ctx)
	if err != nil {
		return err
	}
	owner, err := view.owner(ctx)
	if err != nil {
		return err
	}
	service, ok := owner.(MaintenanceService)
	if !ok {
		return core.E(core.Unsupported, "maintenance service unavailable")
	}
	if start {
		return service.BeginMaintenance(ctx, id)
	}
	return service.EndMaintenance(ctx, id)
}
func (c *Client) BeginMaintenance(ctx context.Context, id string) error {
	return c.maintenance(ctx, id, true)
}
func (c *Client) EndMaintenance(ctx context.Context, id string) error {
	return c.maintenance(ctx, id, false)
}
