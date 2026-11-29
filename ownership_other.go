//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd && !dragonfly

package rivulet

import (
	"context"
	"fmt"
)

// Acquire reports that OS-level file ownership is unavailable on this platform;
// inject a custom ManagementOwnership instead.
func (FileOwnership) Acquire(context.Context) (func() error, error) {
	return nil, fmt.Errorf("file ownership unavailable on this platform; inject ManagementOwnership")
}
