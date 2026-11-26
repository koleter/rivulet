package native

import (
	"context"
	core "dbplan/framework/api"
)

// Participant wraps an independently replicated keyspace. Two logical
// participants sharing an Executor must still have disjoint application keys.
type Participant struct {
	Name    string
	Backend core.Executor
}

func (p *Participant) ID() string { return p.Name }
func (p *Participant) Prepare(ctx context.Context, id string, b core.Branch) error {
	if b.Participant != p.Name {
		return core.E(core.Invalid, "participant mismatch")
	}
	result, err := core.Call(ctx, p.Backend, core.Command{Op: "prepare", ID: core.BranchID(id, p.Name), Branch: &b})
	if err == nil && result.State != core.Prepared && result.State != core.Committed {
		return core.E(core.InDoubt, "participant returned no valid PREPARE evidence")
	}
	return err
}
func (p *Participant) Finalize(ctx context.Context, id string, state core.State) error {
	op := "commit"
	if state == core.RolledBack {
		op = "rollback"
	} else if state != core.Committed {
		return core.E(core.Invalid, "invalid terminal state")
	}
	result, err := core.Call(ctx, p.Backend, core.Command{Op: op, ID: core.BranchID(id, p.Name)})
	if err == nil && result.State != state {
		return core.E(core.InDoubt, "participant did not confirm the requested final state")
	}
	return err
}
