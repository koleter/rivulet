// Command workers demonstrates membership maintenance without replication.
//
// It builds a Membership registry on a durable StateStore with a 5-second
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
	"path/filepath"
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
	dir, err := os.MkdirTemp("", "rivulet-workers-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	store, err := rivulet.OpenFileStore(rivulet.FileStoreOptions{Path: filepath.Join(dir, "membership.state")})
	if err != nil {
		return err
	}
	options := rivulet.MembershipOptions{Store: store, HeartbeatTimeout: 5 * time.Second, Now: func() time.Time { return now }}
	registry, err := rivulet.NewMembership(options)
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
	if err = registry.Heartbeat(ctx, worker.ID, worker.Session, worker.Generation); err != nil {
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
	if len(members) != 2 || members[0].State != rivulet.Draining || members[1].State != rivulet.Suspect {
		return fmt.Errorf("drain/expiry guarantees failed")
	}
	// Reopening preserves incarnation generations. A replacement session fences
	// old heartbeats, and a departed session cannot register again.
	registry, err = rivulet.NewMembership(options)
	if err != nil {
		return err
	}
	replacement, err := registry.Register(ctx, rivulet.Registration{ID: worker.ID, Address: worker.Address, Session: "incarnation-2"})
	if err != nil {
		return err
	}
	if replacement.Generation != worker.Generation+1 {
		return fmt.Errorf("generation lost after restart")
	}
	if err = registry.Heartbeat(ctx, worker.ID, worker.Session, worker.Generation); err == nil {
		return fmt.Errorf("stale heartbeat accepted")
	}
	if err = registry.Leave(ctx, replacement.ID, replacement.Generation); err != nil {
		return err
	}
	if _, err = registry.Register(ctx, rivulet.Registration{ID: replacement.ID, Address: replacement.Address, Session: replacement.Session}); err == nil {
		return fmt.Errorf("departed session registered")
	}
	fmt.Printf("restart-generation=%d stale-heartbeat=rejected leave=done\n", replacement.Generation)
	return nil
}
