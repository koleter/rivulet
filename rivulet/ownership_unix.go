//go:build darwin || linux || freebsd || openbsd || netbsd || dragonfly

package rivulet

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"syscall"
	"time"
)

// Acquire takes an exclusive non-blocking flock on the lock path, retrying
// every 25ms until the lock is granted or the context is cancelled. The lock
// is released by closing the file, so a forcibly killed process frees it.
func (o FileOwnership) Acquire(ctx context.Context) (func() error, error) {
	if o.Path == "" {
		return nil, fmt.Errorf("ownership lock path required")
	}
	f, err := os.OpenFile(o.Path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	for {
		if err = ctx.Err(); err != nil {
			_ = f.Close()
			return nil, err
		}
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			var once sync.Once
			var closeErr error
			return func() error { once.Do(func() { closeErr = f.Close() }); return closeErr }, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			_ = f.Close()
			return nil, err
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = f.Close()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}
