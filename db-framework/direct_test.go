package framework_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	core "dbplan/framework/api"
	"dbplan/framework/model"
	"dbplan/framework/model/kv"
	txn "dbplan/framework/transaction"
)

func TestDirectWritesDoNotRequireOrCreateTransactions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	o := options(t)
	o.Transactions = txn.Options{}
	f := start(t, ctx, o)
	defer f.Close()
	w := []model.Write{{Namespace: "app", Key: "direct", Value: []byte("v")}}
	if _, err := f.Write(ctx, "disabled", w); err == nil {
		t.Fatal("transaction unexpectedly enabled")
	}
	if _, err := f.WriteDirect(ctx, "direct-id", w); err != nil {
		t.Fatal(err)
	}
	_, err := f.Transaction(ctx, "direct-id")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.NotFound {
		t.Fatal("direct write used transaction journal", err)
	}
	before, err := f.Get(ctx, "app", "direct")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteDirect(ctx, "direct-id", w); err != nil {
		t.Fatal(err)
	}
	after, err := f.Get(ctx, "app", "direct")
	if err != nil || after.Cell.Revision != before.Cell.Revision {
		t.Fatal("direct retry applied twice", after, err)
	}
	// Find two keys routed to different shards and ensure rejection happens
	// before either one is submitted, rather than splitting an atomic batch.
	first := o.Router.Route(kv.Key("app", "direct"))
	second := ""
	for i := 0; i < 100; i++ {
		key := fmt.Sprint(i)
		if o.Router.Route(kv.Key("app", key)) != first {
			second = key
			break
		}
	}
	if second == "" {
		t.Fatal("no cross-shard key")
	}
	w = append(w, model.Write{Namespace: "app", Key: second, Value: []byte("bad")})
	w[0].Value = []byte("bad")
	if _, err = f.WriteDirect(ctx, "cross", w); !errors.As(err, &ce) || ce.Code != core.Unsupported {
		t.Fatal("direct batch crossed shards", err)
	}
	after, err = f.Get(ctx, "app", "direct")
	if err != nil || string(after.Cell.Value) != "v" {
		t.Fatal("rejected cross-shard batch modified data")
	}
}
