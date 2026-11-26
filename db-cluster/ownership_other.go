//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd && !dragonfly

package cluster

import (
	"context"
	"fmt"
)

func (FileOwnership) Acquire(context.Context) (func() error, error) {
	return nil, fmt.Errorf("file ownership unavailable on this platform; inject ManagementOwnership")
}
