// Command workers demonstrates membership maintenance without replication.
//
// It builds a Membership registry on an in-memory StateStore with a 5-second
// heartbeat timeout and an injected clock, then:
//
//  1. registers two workers (worker-1 carries a "pool" label),
//  2. drains worker-1 so it stops receiving new work,
//  3. advances the clock past the timeout and calls Expire.
//
// The final listing shows the two core membership guarantees: the drained
// worker stays draining (draining is never cleared by heartbeat or expiry),
// and the worker that simply missed heartbeats is only marked suspect —
// timeout observation alone grants no authority to replace it.
//
// Run from the module root:
//
//	GOWORK=off go run ./examples/workers
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/koleter/rivulet"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run drives the register/drain/expire sequence and prints member states.
func run() error {
	ctx := context.Background()
	now := time.Unix(100, 0)
	registry, err := rivulet.NewMembership(rivulet.MembershipOptions{Store: rivulet.NewMemoryStore(), HeartbeatTimeout: 5 * time.Second, Now: func() time.Time { return now }})
	if err != nil {
		return err
	}
	worker, err := registry.Register(ctx, rivulet.Registration{ID: "worker-1", Address: "127.0.0.1:9001", Session: "incarnation-1", Labels: map[string]string{"pool": "jobs"}})
	if err != nil {
		return err
	}
	if _, err = registry.Register(ctx, rivulet.Registration{ID: "worker-2", Address: "127.0.0.1:9002", Session: "incarnation-2"}); err != nil {
		return err
	}
	if err = registry.Drain(ctx, worker.ID, worker.Generation); err != nil {
		return err
	}
	now = now.Add(6 * time.Second)
	if _, err = registry.Expire(ctx); err != nil {
		return err
	}
	members, err := registry.List(ctx)
	if err != nil {
		return err
	}
	for _, member := range members {
		fmt.Printf("%s: %s (generation=%d)\n", member.ID, member.State, member.Generation)
	}
	return nil
}
