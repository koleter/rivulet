package txn

import (
	"context"

	core "dbplan/framework/api"
)

// Protocol executes real participant operations. No protocol probes databases
// or infers support from a version number before use.
type Participant interface {
	ID() string
	Prepare(context.Context, string, core.Branch) error
	Finalize(context.Context, string, core.State) error
}

// Coordinator is the protocol extension boundary; the built-in runtime stays internal.
type Coordinator interface {
	Execute(context.Context, core.Request) (core.Record, error)
	Recover(context.Context) ([]core.Record, error)
}
type Protocol interface {
	Execute(context.Context, Coordinator, core.Request) (core.Record, error)
	Name() string
}
type TwoPhaseCommit struct{}

func (TwoPhaseCommit) Name() string { return "2pc" }
func (TwoPhaseCommit) Execute(ctx context.Context, c Coordinator, r core.Request) (core.Record, error) {
	return c.Execute(ctx, r)
}

// XA uses XA resource adapters; TCC uses business Try/Confirm/Cancel adapters.
// Their shared decision mechanism is 2PC, while participant semantics differ.
type XA struct{}

func (XA) Name() string { return "xa" }
func (XA) Execute(ctx context.Context, c Coordinator, r core.Request) (core.Record, error) {
	return c.Execute(ctx, r)
}

type TCC struct{}

func (TCC) Name() string { return "tcc" }
func (TCC) Execute(ctx context.Context, c Coordinator, r core.Request) (core.Record, error) {
	return c.Execute(ctx, r)
}

// HeterogeneousOptions is an optional bridge to resources outside this kernel.
// Native models registered in model.Catalog do not need this feature enabled.
type HeterogeneousOptions struct {
	Enabled      bool
	Protocol     Protocol
	Participants []Participant
}
type Options struct {
	Local, CrossShard bool
	Heterogeneous     HeterogeneousOptions
}

// Resource is the adapter boundary for real database operations. PostgreSQL,
// MySQL and business TCC implementations provide these operations directly.
type Resource interface {
	Prepare(context.Context, string, core.Branch) error
	Commit(context.Context, string) error
	Rollback(context.Context, string) error
}
type Adapter struct {
	Name     string
	Resource Resource
}

func (a Adapter) ID() string { return a.Name }
func (a Adapter) Prepare(ctx context.Context, id string, b core.Branch) error {
	if a.Resource == nil {
		return core.E(core.Invalid, "resource required")
	}
	return a.Resource.Prepare(ctx, core.BranchID(id, a.Name), b)
}
func (a Adapter) Finalize(ctx context.Context, id string, s core.State) error {
	if a.Resource == nil {
		return core.E(core.Invalid, "resource required")
	}
	switch s {
	case core.Committed:
		return a.Resource.Commit(ctx, core.BranchID(id, a.Name))
	case core.RolledBack:
		return a.Resource.Rollback(ctx, core.BranchID(id, a.Name))
	default:
		return core.E(core.Invalid, "invalid outcome")
	}
}
