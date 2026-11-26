package txn

import (
	"context"
	"sync"
)

// Gate shares foreground execution and excludes recovery. One gate belongs to
// the coordinator serving the journal primary, not to individual RPC clients.
type Gate interface {
	EnterExecution(context.Context) (func(), error)
	EnterRecovery(context.Context) (func(), error)
}

// RecoveryGate gives waiting recovery priority over new executions. It is a
// process-local gate; journal-primary authority supplies the cross-process owner.
type RecoveryGate struct {
	mu               sync.Mutex
	readers, waiting int
	writer           bool
	changed          chan struct{}
}

func (g *RecoveryGate) notify() {
	if g.changed != nil {
		close(g.changed)
	}
	g.changed = make(chan struct{})
}
func (g *RecoveryGate) EnterExecution(ctx context.Context) (func(), error) {
	return g.enter(ctx, false)
}
func (g *RecoveryGate) EnterRecovery(ctx context.Context) (func(), error) { return g.enter(ctx, true) }
func (g *RecoveryGate) enter(ctx context.Context, exclusive bool) (func(), error) {
	g.mu.Lock()
	if g.changed == nil {
		g.changed = make(chan struct{})
	}
	if exclusive {
		g.waiting++
	}
	for {
		if err := ctx.Err(); err != nil {
			if exclusive {
				g.waiting--
				g.notify()
			}
			g.mu.Unlock()
			return nil, err
		}
		if !g.writer && ((exclusive && g.readers == 0) || (!exclusive && g.waiting == 0)) {
			if exclusive {
				g.waiting--
				g.writer = true
			} else {
				g.readers++
			}
			g.mu.Unlock()
			var once sync.Once
			return func() {
				once.Do(func() {
					g.mu.Lock()
					defer g.mu.Unlock()
					if exclusive {
						g.writer = false
					} else {
						g.readers--
					}
					g.notify()
				})
			}, nil
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		g.mu.Lock()
	}
}
