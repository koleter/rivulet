package execution

import (
	"context"
	"sync"

	core "dbplan/framework/api"
	"dbplan/storage"
)

type LocalOptions struct {
	Engine storage.Engine
	Key    string
}

// Local persists the complete reference state in one atomic engine batch. It
// provides no replication; memory and disk behavior follow the injected engine.
type Local struct {
	mu      sync.Mutex
	options LocalOptions
	machine *Machine
	failed  error
}

func NewLocal(o LocalOptions) (*Local, error) {
	if o.Engine == nil {
		return nil, core.E(core.Invalid, "engine required")
	}
	if o.Key == "" {
		o.Key = "local/state"
	}
	l := &Local{options: o, machine: NewMachine()}
	b, err := o.Engine.Get([]byte(o.Key))
	if err != nil {
		return nil, err
	}
	if b != nil {
		if err = l.machine.Restore(b); err != nil {
			return nil, err
		}
	}
	return l, nil
}
func (l *Local) Execute(ctx context.Context, c core.Command) (core.Result, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return core.Result{}, err
	}
	if l.failed != nil {
		return core.Result{}, l.failed
	}
	r := l.machine.Apply(c)
	b, err := l.machine.Snapshot()
	if err == nil {
		err = l.options.Engine.Write([]storage.Update{{Key: []byte(l.options.Key), Value: b}})
	}
	if err != nil {
		l.failed = err
	}
	return r, err
}
