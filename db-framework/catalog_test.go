package framework_test

import (
	"context"
	"testing"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
	"dbplan/framework/model"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
)

// pairedModel is a test planner, not a document or graph implementation. It
// produces a primary record and companion metadata in the same transaction.
type pairedModel struct{ kv.Model }

func (pairedModel) Name() string { return "paired-test" }
func (pairedModel) Plan(id string, writes []model.Write, router model.Router) (core.Request, error) {
	var expanded []model.Write
	for _, w := range writes {
		expanded = append(expanded, w)
		w.Key += "-meta"
		w.ExpectedRevision = nil
		expanded = append(expanded, w)
	}
	return (kv.Model{}).Plan(id, expanded, router)
}
func catalogOptions(t *testing.T) (framework.Options, *model.Catalog) {
	t.Helper()
	o := options(t)
	c, err := model.NewCatalog(model.CatalogOptions{Default: "accounts", Models: []model.Registration{{Name: "accounts", Plugin: kv.Model{}}, {Name: "records", Plugin: pairedModel{}}}})
	if err != nil {
		t.Fatal(err)
	}
	a, _ := c.KeyFor("accounts", "n", "k")
	b, _ := c.KeyFor("records", "n", "k")
	metadata, _ := c.EncodeKey("records", kv.Key("n", "k-meta"))
	router, err := routing.NewExplicit(map[string]string{a: "a", b: "b", metadata: "c"}, o.Router)
	if err != nil {
		t.Fatal(err)
	}
	o.Model = c
	o.Router = router
	return o, c
}
func catalogWrites(a, b string) []model.Write {
	return []model.Write{{Namespace: "n", Key: "k", Value: []byte(a)}, {Model: "records", Namespace: "n", Key: "k", Value: []byte(b)}}
}

type singleCatalogShard struct{}

func (singleCatalogShard) Route(string) string { return "a" }

func TestCatalogModelsOnOneShardDoNotRequireCrossShardOrExternalTransactions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	o, _ := catalogOptions(t)
	o.Router = singleCatalogShard{}
	o.Transactions.CrossShard = false
	f := start(t, ctx, o)
	defer f.Close()
	record, err := f.Write(ctx, "same-shard-models", catalogWrites("account", "record"))
	if err != nil || !record.Done || len(record.Request.Branches) != 1 {
		t.Fatal(record, err)
	}
	result, err := f.GetModel(ctx, "records", "n", "k")
	if err != nil || result.Error != nil || string(result.Cell.Value) != "record" {
		t.Fatal(result, err)
	}
}
func TestCatalogSharesNativeCommitAndConflictRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	o, catalog := catalogOptions(t)
	f := start(t, ctx, o)
	defer f.Close()
	c, err := f.Client()
	if err != nil {
		t.Fatal(err)
	}
	r, err := c.Write(ctx, "multi-model", catalogWrites("account", "record"))
	if err != nil || !r.Done || len(r.Request.Branches) != 3 {
		t.Fatal(r, err)
	}
	if o.Transactions.Heterogeneous.Enabled {
		t.Fatal("test accidentally enabled external transactions")
	}
	account, err := f.Get(ctx, "n", "k")
	if err != nil || account.Error != nil || string(account.Cell.Value) != "account" {
		t.Fatal(account, err)
	}
	record, err := c.GetModel(ctx, "records", "n", "k")
	if err != nil || record.Error != nil || string(record.Cell.Value) != "record" {
		t.Fatal(record, err)
	}
	metadata, _ := catalog.EncodeKey("records", kv.Key("n", "k-meta"))
	extra, err := c.Read(ctx, "c", metadata, 0)
	if err != nil || extra.Error != nil || string(extra.Cell.Value) != "record" {
		t.Fatal(extra, err)
	}
	if _, err = c.Write(ctx, "multi-model", catalogWrites("account", "record")); err != nil {
		t.Fatal(err)
	}
	again, err := c.GetModel(ctx, "accounts", "n", "k")
	if err != nil || again.Cell.Revision != account.Cell.Revision {
		t.Fatal("retry changed revision", again, err)
	}
	bad := catalogWrites("must-not-appear", "must-not-appear")
	revision := uint64(999)
	bad[1].ExpectedRevision = &revision
	aborted, err := c.Write(ctx, "model-conflict", bad)
	if err == nil || !aborted.Done || aborted.State != core.RolledBack {
		t.Fatal(aborted, err)
	}
	after, err := c.GetModel(ctx, "accounts", "n", "k")
	if err != nil || after.Error != nil || string(after.Cell.Value) != "account" {
		t.Fatal("cross-model partial commit", after, err)
	}
	metaAfter, err := c.Read(ctx, "c", metadata, 0)
	if err != nil || metaAfter.Error != nil || string(metaAfter.Cell.Value) != "record" {
		t.Fatal("companion record changed", metaAfter, err)
	}
	before := f.Replica("a", "n1").Status().Last
	if _, err = c.Write(ctx, "unknown-model", []model.Write{{Model: "missing", Namespace: "n", Key: "k"}}); err == nil {
		t.Fatal("unknown model accepted")
	}
	if f.Replica("a", "n1").Status().Last != before {
		t.Fatal("invalid model request reached journal")
	}
	if _, err = c.GetModel(ctx, "missing", "n", "k"); err == nil {
		t.Fatal("unknown point model accepted")
	}
}
func TestCatalogNativeRecoveryPreservesLocksAndDecisions(t *testing.T) {
	for _, decided := range []bool{false, true} {
		t.Run(map[bool]string{false: "prepared", true: "decided"}[decided], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			o, catalog := catalogOptions(t)
			f := start(t, ctx, o)
			defer func() { _ = f.Close() }()
			if _, err := f.Write(ctx, "seed", catalogWrites("old-account", "old-record")); err != nil {
				t.Fatal(err)
			}
			r, err := catalog.Plan("recover-models", catalogWrites("new-account", "new-record"), o.Router)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = core.Call(ctx, f.Backend("a"), core.Command{Op: "begin", Request: &r}); err != nil {
				t.Fatal(err)
			}
			for _, b := range r.Branches {
				if _, err = core.Call(ctx, f.Backend(b.Participant), core.Command{Op: "prepare", ID: core.BranchID(r.ID, b.Participant), Branch: &b}); err != nil {
					t.Fatal(err)
				}
			}
			if decided {
				if _, err = core.Call(ctx, f.Backend("a"), core.Command{Op: "decide", ID: r.ID, Decision: core.Committed}); err != nil {
					t.Fatal(err)
				}
			}
			for _, s := range o.Shards {
				if err = f.Replica(s.ID, s.Primary).Checkpoint(ctx); err != nil {
					t.Fatal(err)
				}
			}
			_ = f.Close()
			f = start(t, ctx, o)
			locked, err := f.GetModel(ctx, "records", "n", "k")
			if err != nil || locked.Error == nil || locked.Error.Code != core.Locked {
				t.Fatal("prepared model lock lost", locked, err)
			}
			if recovered, err := f.Recover(ctx); err != nil || len(recovered) != 1 {
				t.Fatal(recovered, err)
			}
			want := core.RolledBack
			prefix := "old-"
			if decided {
				want = core.Committed
				prefix = "new-"
			}
			status, err := f.Transaction(ctx, r.ID)
			if err != nil || !status.Done || status.State != want {
				t.Fatal(status, err)
			}
			for name, value := range map[string]string{"accounts": prefix + "account", "records": prefix + "record"} {
				result, err := f.GetModel(ctx, name, "n", "k")
				if err != nil || result.Error != nil || string(result.Cell.Value) != value {
					t.Fatal(name, result, err)
				}
			}
		})
	}
}
