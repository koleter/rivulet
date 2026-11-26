package txn_test

import (
	"context"
	"dbplan/framework/transaction"
	"dbplan/storage"
	"errors"
	"testing"
)

func TestOutboxRedeliveryAndInboxDeduplication(t *testing.T) {
	ctx := context.Background()
	source, target := storage.NewMemory(), storage.NewMemory()
	out, _ := txn.NewOutbox(txn.OutboxOptions{Engine: source, Namespace: "orders"})
	in, _ := txn.NewInbox(txn.OutboxOptions{Engine: target, Namespace: "projection"})
	event := txn.Event{ID: "order-1", Payload: []byte("created")}
	if err := out.Publish(ctx, event, []storage.Update{{Key: []byte("order"), Value: []byte("created")}}); err != nil {
		t.Fatal(err)
	}
	calls := 0
	sink := txn.SinkFunc(func(ctx context.Context, e txn.Event) error {
		calls++
		if err := in.Apply(ctx, e, []storage.Update{{Key: []byte("projection"), Value: []byte("created")}}); err != nil {
			return err
		}
		if calls == 1 {
			return errors.New("ack lost")
		}
		return nil
	})
	if err := out.Drain(ctx, sink); err == nil {
		t.Fatal("lost ACK ignored")
	}
	if err := out.Drain(ctx, sink); err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
	if err := out.Publish(ctx, event, []storage.Update{{Key: []byte("order"), Value: []byte("created")}}); err != nil {
		t.Fatal(err)
	}
	if err := out.Drain(ctx, sink); err != nil || calls != 2 {
		t.Fatal("event enqueued twice")
	}
}
