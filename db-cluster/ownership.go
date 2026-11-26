package cluster

import (
	"context"
	"sync"
)

// ManagementOwnership serializes whole management operations, including effects
// outside the metadata store. Release must be called after every successful Acquire.
type ManagementOwnership interface {
	Acquire(context.Context) (release func() error, err error)
}

// MemoryOwnership coordinates goroutines in one process only.
type MemoryOwnership struct{ token chan struct{} }

func NewMemoryOwnership() *MemoryOwnership { return &MemoryOwnership{token: make(chan struct{}, 1)} }
func (o *MemoryOwnership) Acquire(ctx context.Context) (func() error, error) {
	select {
	case o.token <- struct{}{}:
		var once sync.Once
		return func() error { once.Do(func() { <-o.token }); return nil }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// FileOwnership uses an OS advisory lock. All writers must use the same path on
// one host/local filesystem. It is not a multi-host lease or a fencing service.
type FileOwnership struct{ Path string }
