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
// It returns a derived context that fails when ownership is revoked.
type ScopedOwnership interface {
	AcquireScoped(context.Context) (context.Context, func() error, error)
}

// ManagementToken identifies the current ownership scope carried in a context.
type ManagementToken struct {
	Domain              string
	Generation, Session uint64
}

// ownershipScope is the value stored in contexts holding a token and its
// revocation check.
type ownershipScope struct {
	token ManagementToken
	check func(context.Context) error
}

// ownershipKey is the unexported context key for ownership scopes.
type ownershipKey struct{}

// WithManagementToken attaches an ownership token and revocation check to a
// context so library operations can verify they still hold ownership.
func WithManagementToken(ctx context.Context, token ManagementToken, check func(context.Context) error) context.Context {
	return context.WithValue(ctx, ownershipKey{}, ownershipScope{token, check})
}

// Token returns the management token carried by ctx, if any.
func Token(ctx context.Context) ManagementToken {
	scope, _ := ctx.Value(ownershipKey{}).(ownershipScope)
	return scope.token
}

// CheckOwnership reports whether the context's ownership scope is still valid;
// contexts without a scope are considered owned by the caller.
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

// AcquireManagement acquires ownership and returns a derived context that
// carries the ownership scope when the implementation supports it.
func AcquireManagement(ctx context.Context, o ManagementOwnership) (context.Context, func() error, error) {
	if scoped, ok := o.(ScopedOwnership); ok {
		return scoped.AcquireScoped(ctx)
	}
	release, err := o.Acquire(ctx)
	return ctx, release, err
}

// MemoryOwnership coordinates goroutines in one process only.
type MemoryOwnership struct{ token chan struct{} }

// NewMemoryOwnership creates a single-process ownership lock.
func NewMemoryOwnership() *MemoryOwnership { return &MemoryOwnership{token: make(chan struct{}, 1)} }

// Acquire takes the process-local lock, honoring context cancellation. The
// returned release is safe to call once.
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
