package framework

import (
	"context"
	"sort"
	"sync"

	core "dbplan/framework/api"
	"dbplan/framework/model"
)

// SnapshotService is an optional coordinator extension. Existing transports
// remain source compatible; they must expose it to support snapshot clients.
type SnapshotService interface {
	OpenReadSnapshot(context.Context, string) (core.Snapshot, error)
	ReadSnapshot(context.Context, string, string, string) (core.Result, error)
	CloseReadSnapshot(context.Context, string) error
}

func (f *Framework) OpenReadSnapshot(ctx context.Context, id string) (core.Snapshot, error) {
	if id == "" || len(id) > 128 {
		return core.Snapshot{}, core.E(core.Invalid, "snapshot id must be 1..128 bytes")
	}
	if err := f.running(); err != nil {
		return core.Snapshot{}, err
	}
	leave, err := f.options.CoordinatorGate.EnterRecovery(ctx)
	if err != nil {
		return core.Snapshot{}, err
	}
	defer leave()
	journal, err := f.journalOwner(ctx)
	if err != nil {
		return core.Snapshot{}, err
	}
	old, statusErr := core.Call(ctx, journal, core.Command{Op: "snapshot_status", ID: id})
	if statusErr == nil && old.Snapshot != nil {
		if old.Snapshot.State == "ready" {
			return *old.Snapshot, nil
		}
		if old.Snapshot.State == "closed" {
			return core.Snapshot{}, core.E(core.Aborted, "snapshot is closed")
		}
	} else if statusErr != nil && !isCode(statusErr, core.NotFound) {
		return core.Snapshot{}, statusErr
	}
	pending, err := core.Call(ctx, journal, core.Command{Op: "pending"})
	if err != nil {
		return core.Snapshot{}, err
	}
	if len(pending.Records) > 0 {
		return core.Snapshot{}, core.E(core.InDoubt, "finish/recover pending transactions before opening a snapshot")
	}
	start, err := core.Call(ctx, journal, core.Command{Op: "snapshot_start", ID: id})
	if err != nil {
		return core.Snapshot{}, err
	}
	if start.Snapshot == nil {
		return core.Snapshot{}, core.E(core.Unsupported, "snapshot coordinator unavailable")
	}
	if start.Snapshot.State == "ready" {
		return *start.Snapshot, nil
	}
	if start.Snapshot.State == "closed" {
		return core.Snapshot{}, core.E(core.Aborted, "snapshot is closed")
	}
	ids := make([]string, 0, len(f.clients))
	for id := range f.clients {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	cuts := map[string]uint64{}
	for _, shard := range ids {
		pin, err := core.Call(ctx, f.clients[shard], core.Command{Op: "pin", ID: id})
		if err != nil {
			return core.Snapshot{}, core.E(core.InDoubt, "snapshot %s needs resume or close: %v", id, err)
		}
		cuts[shard] = pin.Version
	}
	ready, err := core.Call(ctx, journal, core.Command{Op: "snapshot_ready", ID: id, Cuts: cuts})
	if err != nil {
		return core.Snapshot{}, core.E(core.InDoubt, "snapshot %s publication unknown: %v", id, err)
	}
	if ready.Snapshot == nil || ready.Snapshot.State != "ready" {
		return core.Snapshot{}, core.E(core.InDoubt, "snapshot publication incomplete")
	}
	return *ready.Snapshot, nil
}
func (f *Framework) ReadSnapshot(ctx context.Context, id, shard, key string) (core.Result, error) {
	journal, err := f.journalOwner(ctx)
	if err != nil {
		return core.Result{}, err
	}
	status, err := core.Call(ctx, journal, core.Command{Op: "snapshot_status", ID: id})
	if err != nil {
		return core.Result{}, err
	}
	if status.Snapshot == nil || status.Snapshot.State != "ready" {
		return core.Result{}, core.E(core.Aborted, "snapshot is not ready or is closed")
	}
	cut, ok := status.Snapshot.Cuts[shard]
	if !ok || f.clients[shard] == nil {
		return core.Result{}, core.E(core.NotFound, "shard is outside snapshot")
	}
	return core.Call(ctx, f.clients[shard], core.Command{Op: "get_at", ID: id, Version: cut, Key: key})
}
func (f *Framework) CloseReadSnapshot(ctx context.Context, id string) error {
	leave, err := f.options.CoordinatorGate.EnterRecovery(ctx)
	if err != nil {
		return err
	}
	defer leave()
	journal, err := f.journalOwner(ctx)
	if err != nil {
		return err
	}
	if _, err = core.Call(ctx, journal, core.Command{Op: "snapshot_close", ID: id}); err != nil {
		return err
	}
	ids := make([]string, 0, len(f.clients))
	for id := range f.clients {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, shard := range ids {
		if _, err = core.Call(ctx, f.clients[shard], core.Command{Op: "unpin", ID: id}); err != nil {
			return err
		}
	}
	return nil
}

// ReadView owns durable pins until Close succeeds. No time-based expiry silently
// invalidates a reader. A failed Open can be resumed/closed with the same ID.
type ReadView struct {
	client *Client
	token  core.Snapshot
	mu     sync.Mutex
	reads  map[string]map[string]uint64
	closed bool
}

func (c *Client) snapshotOwner(ctx context.Context) (SnapshotService, error) {
	view := c
	if c.options.Topology != nil {
		var err error
		view, err = c.Refresh(ctx)
		if err != nil {
			return nil, err
		}
	}
	owner, err := view.owner(ctx)
	if err != nil {
		return nil, err
	}
	service, ok := owner.(SnapshotService)
	if !ok {
		return nil, core.E(core.Unsupported, "transport has no snapshot service")
	}
	return service, nil
}
func (c *Client) OpenSnapshot(ctx context.Context, id string) (*ReadView, error) {
	owner, err := c.snapshotOwner(ctx)
	if err != nil {
		return nil, err
	}
	token, err := owner.OpenReadSnapshot(ctx, id)
	if err != nil {
		return nil, err
	}
	if token.ID != id || token.State != "ready" || len(token.Cuts) != len(c.shards) {
		return nil, core.E(core.InDoubt, "invalid snapshot response")
	}
	for shard := range c.shards {
		if _, ok := token.Cuts[shard]; !ok {
			return nil, core.E(core.InDoubt, "snapshot response omitted a shard")
		}
	}
	return &ReadView{client: c, token: token, reads: map[string]map[string]uint64{}}, nil
}
func (f *Framework) OpenSnapshot(ctx context.Context, id string) (*ReadView, error) {
	c, err := f.remoteClient()
	if err != nil {
		return nil, err
	}
	return c.OpenSnapshot(ctx, id)
}
func (c *Client) CloseSnapshot(ctx context.Context, id string) error {
	owner, err := c.snapshotOwner(ctx)
	if err != nil {
		return err
	}
	return owner.CloseReadSnapshot(ctx, id)
}
func (v *ReadView) Read(ctx context.Context, shard, key string) (core.Result, error) {
	cut, ok := v.token.Cuts[shard]
	if !ok {
		return core.Result{}, core.E(core.NotFound, "shard is outside snapshot")
	}
	v.mu.Lock()
	closed := v.closed
	v.mu.Unlock()
	if closed {
		return core.Result{}, core.E(core.Aborted, "snapshot handle is closed")
	}
	owner, err := v.client.snapshotOwner(ctx)
	if err != nil {
		return core.Result{}, err
	}
	r, err := owner.ReadSnapshot(ctx, v.token.ID, shard, key)
	if err != nil {
		return r, err
	}
	if r.Error != nil {
		return r, r.Error
	}
	if r.Cell == nil || r.Cell.Revision > cut {
		return r, core.E(core.Unavailable, "missing snapshot cell")
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.reads[shard] == nil {
		v.reads[shard] = map[string]uint64{}
	}
	v.reads[shard][key] = r.Cell.Revision
	return r, nil
}
func (v *ReadView) Get(ctx context.Context, namespace, key string) (core.Result, error) {
	return v.GetModel(ctx, "", namespace, key)
}
func (v *ReadView) GetModel(ctx context.Context, name, namespace, key string) (core.Result, error) {
	encoded, err := model.ResolveKey(v.client.options.Model, name, namespace, key)
	if err != nil {
		return core.Result{}, err
	}
	return v.Read(ctx, v.client.options.Router.Route(encoded), encoded)
}
func (v *ReadView) Write(ctx context.Context, id string, writes []model.Write) (core.Record, error) {
	r, err := v.client.options.Model.Plan(id, writes, v.client.options.Router)
	if err != nil {
		return core.Record{}, err
	}
	return v.Execute(ctx, r)
}
func (v *ReadView) Close(ctx context.Context) error {
	if err := v.client.CloseSnapshot(ctx, v.token.ID); err != nil {
		return err
	}
	v.mu.Lock()
	v.closed = true
	v.mu.Unlock()
	return nil
}

// Execute certifies every observed point read, plus blind write keys, using the
// native 2PC revision checks. Range/predicate serializability is not claimed.
func (v *ReadView) Execute(ctx context.Context, request core.Request) (core.Record, error) {
	r, err := core.Normalize(request)
	if err != nil {
		return core.Record{}, err
	}
	for _, b := range r.Branches {
		if _, ok := v.token.Cuts[b.Participant]; !ok {
			return core.Record{}, core.E(core.Unsupported, "snapshot writes require native participants")
		}
		for _, m := range b.Mutations {
			if _, err = v.Read(ctx, b.Participant, m.Key); err != nil {
				return core.Record{}, err
			}
		}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return core.Record{}, core.E(core.Aborted, "snapshot handle is closed")
	}
	branches := map[string]core.Branch{}
	for _, b := range r.Branches {
		branches[b.Participant] = b
	}
	for shard, reads := range v.reads {
		b := branches[shard]
		b.Participant = shard
		for key, rev := range reads {
			found := false
			for _, check := range b.Checks {
				if check.Key == key {
					if check.Revision != rev {
						return core.Record{}, core.E(core.Conflict, "explicit check differs from snapshot")
					}
					found = true
				}
			}
			if !found {
				b.Checks = append(b.Checks, core.Check{Key: key, Revision: rev})
			}
		}
		branches[shard] = b
	}
	r.Branches = nil
	for _, b := range branches {
		r.Branches = append(r.Branches, b)
	}
	return v.client.Execute(ctx, r)
}

// CollectVersions performs one bounded deterministic GC batch on one shard.
// More indicates that the current pass has not reached its end yet.
func (c *Client) CollectVersions(ctx context.Context, shard string, limit int) (core.Result, error) {
	if _, ok := c.shards[shard]; !ok {
		return core.Result{}, core.E(core.NotFound, "unknown shard")
	}
	return core.Call(ctx, c.Backend(shard), core.Command{Op: "gc", Limit: limit})
}
func (f *Framework) CollectVersions(ctx context.Context, shard string, limit int) (core.Result, error) {
	c, err := f.remoteClient()
	if err != nil {
		return core.Result{}, err
	}
	return c.CollectVersions(ctx, shard, limit)
}
