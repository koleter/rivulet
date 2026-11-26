package txn

import (
	"context"
	"encoding/json"
	"sync"

	core "dbplan/framework/api"
	"dbplan/storage"
)

type Event struct {
	ID      string
	Payload []byte
}
type Sink interface {
	Deliver(context.Context, Event) error
}
type SinkFunc func(context.Context, Event) error

func (f SinkFunc) Deliver(c context.Context, e Event) error { return f(c, e) }

type OutboxOptions struct {
	Engine    storage.Engine
	Namespace string
}

// Outbox atomically stores business mutations and their event in the SAME
// engine. Delivery is at-least-once. One owner serializes each namespace.
type Outbox struct {
	mu      sync.Mutex
	options OutboxOptions
}

func NewOutbox(o OutboxOptions) (*Outbox, error) {
	if o.Engine == nil || o.Namespace == "" {
		return nil, core.E(core.Invalid, "engine and namespace required")
	}
	return &Outbox{options: o}, nil
}
func (o *Outbox) prefix() string { return "outbox/" + core.Digest(o.options.Namespace) + "/" }
func (o *Outbox) Publish(ctx context.Context, event Event, changes []storage.Update) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if event.ID == "" {
		return core.E(core.Invalid, "event ID required")
	}
	key := []byte(o.prefix() + core.Digest(event.ID))
	b, err := json.Marshal(event)
	if err != nil {
		return err
	}
	marker := []byte("outbox-published/" + core.Digest([]string{o.options.Namespace, event.ID}))
	digest := core.Digest(struct {
		Event   Event
		Changes []storage.Update
	}{event, changes})
	previous, err := o.options.Engine.Get(marker)
	if err != nil {
		return err
	}
	if previous != nil {
		if string(previous) != digest {
			return core.E(core.Mismatch, "event ID reused")
		}
		return nil
	}
	ops := append([]storage.Update(nil), changes...)
	ops = append(ops, storage.Update{Key: key, Value: b}, storage.Update{Key: marker, Value: []byte(digest)})
	return o.options.Engine.Write(ops)
}
func (o *Outbox) Drain(ctx context.Context, sink Sink) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if sink == nil {
		return core.E(core.Invalid, "sink required")
	}
	rows, err := o.options.Engine.Scan([]byte(o.prefix()))
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err = ctx.Err(); err != nil {
			return err
		}
		var event Event
		if err = json.Unmarshal(row.Value, &event); err != nil {
			return err
		}
		if err = sink.Deliver(ctx, event); err != nil {
			return err
		}
		if err = o.options.Engine.Write([]storage.Update{{Key: row.Key, Delete: true}}); err != nil {
			return err
		}
	}
	return nil
}

type Inbox struct {
	mu      sync.Mutex
	options OutboxOptions
}

func NewInbox(o OutboxOptions) (*Inbox, error) {
	if o.Engine == nil || o.Namespace == "" {
		return nil, core.E(core.Invalid, "engine and namespace required")
	}
	return &Inbox{options: o}, nil
}
func (i *Inbox) Apply(ctx context.Context, event Event, changes []storage.Update) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if event.ID == "" {
		return core.E(core.Invalid, "event ID required")
	}
	key := []byte("inbox/" + core.Digest([]string{i.options.Namespace, event.ID}))
	digest := core.Digest(event)
	previous, err := i.options.Engine.Get(key)
	if err != nil {
		return err
	}
	if previous != nil {
		if string(previous) != digest {
			return core.E(core.Mismatch, "event ID reused")
		}
		return nil
	}
	ops := append([]storage.Update(nil), changes...)
	ops = append(ops, storage.Update{Key: key, Value: []byte(digest)})
	return i.options.Engine.Write(ops)
}
