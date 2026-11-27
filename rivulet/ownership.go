package rivulet

import (
	"context"
	"sync"
)

// ManagementOwnership serializes whole management operations, including effects
// outside the metadata store. Release must be called after every successful Acquire.
type ManagementOwnership interface {
	Acquire(context.Context) (release func() error, err error)
}

// ScopedOwnership can cancel an operation when distributed ownership is lost.
type ScopedOwnership interface {
	AcquireScoped(context.Context) (context.Context, func() error, error)
}
type ManagementToken struct {
	Domain              string
	Generation, Session uint64
}
type ownershipScope struct {
	token ManagementToken
	check func(context.Context) error
}
type ownershipKey struct{}

func WithManagementToken(ctx context.Context, token ManagementToken, check func(context.Context) error) context.Context {
	return context.WithValue(ctx, ownershipKey{}, ownershipScope{token, check})
}
func Token(ctx context.Context) ManagementToken {
	scope, _ := ctx.Value(ownershipKey{}).(ownershipScope)
	return scope.token
}
func CheckOwnership(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	scope, ok := ctx.Value(ownershipKey{}).(ownershipScope)
	if ok && scope.check != nil {
		return scope.check(ctx)
	}
	return nil
}
func AcquireManagement(ctx context.Context, o ManagementOwnership) (context.Context, func() error, error) {
	if scoped, ok := o.(ScopedOwnership); ok {
		return scoped.AcquireScoped(ctx)
	}
	release, err := o.Acquire(ctx)
	return ctx, release, err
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
