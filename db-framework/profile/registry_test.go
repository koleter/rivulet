package profile

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"dbplan/framework"
	"dbplan/framework/frontend"
	mysqlfront "dbplan/framework/frontend/mysql"
	"dbplan/framework/model/kv"
	"dbplan/framework/query/kvsql"
	"dbplan/framework/session"
	kvsession "dbplan/framework/session/kv"
	"dbplan/storage"
)

type countingCompiler struct{ calls *atomic.Int32 }

func (c countingCompiler) Compile(s string) (frontend.Statement, error) {
	c.calls.Add(1)
	return (kvsql.Compiler{}).Compile(s)
}

type countingTransactions struct {
	delegate session.Transactions
	calls    *atomic.Int32
}

func (c countingTransactions) Begin(ctx context.Context, id string) (session.View, error) {
	c.calls.Add(1)
	return c.delegate.Begin(ctx, id)
}
func TestRegisteredFactoriesActuallyAssembleRuntime(t *testing.T) {
	r := DefaultRegistry()
	var opens, compiles, sessions, frontends, attaches, begins atomic.Int32
	if err := r.RegisterStorage("custom-memory", func(c StorageConfig) (StorageModule, error) {
		m, err := r.storage["memory"](c)
		open := m.Open
		m.Open = func() (storage.Engine, error) { opens.Add(1); return open() }
		return m, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterModel("custom-kv", ModelModule{Contract: Contract{Provides: []Capability{KVModel}}, Model: kv.Model{}}); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterLanguage("custom-sql", LanguageModule{Contract: Contract{Provides: []Capability{KVSQL}, Requires: []Capability{KVModel}}, Compiler: countingCompiler{&compiles}}); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterSession("custom-session", SessionModule{Contract: Contract{Provides: []Capability{SQLSessions}, Requires: []Capability{KVSQL}}, Factory: func(e session.Environment) (frontend.SessionFactory, error) {
		sessions.Add(1)
		return kvsession.NewFactory(e)
	}}); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterFrontend("custom-mysql", FrontendModule{Contract: Contract{Provides: []Capability{MySQLProtocol}, Requires: []Capability{SQLSessions}}, Factory: func(o frontend.Options) (frontend.Server, error) { frontends.Add(1); return mysqlfront.New(o) }}); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterTransactions("custom-native", TransactionModule{Contract: Contract{Provides: []Capability{Transactions}, Requires: []Capability{Snapshots, AtomicBatch}}, Attach: func(f *framework.Framework) session.Transactions {
		attaches.Add(1)
		return countingTransactions{nativeTransactions{f}, &begins}
	}}); err != nil {
		t.Fatal(err)
	}
	c := testConfig(t, "memory", true)
	c.Storage.Module = "custom-memory"
	c.Transactions.Module = "custom-native"
	c.Modules = Modules{"custom-kv", "custom-sql", "custom-session", "custom-mysql"}
	runtime, err := New(c, r)
	if err != nil {
		t.Fatal(err)
	}
	if opens.Load() != 0 || attaches.Load() != 0 {
		t.Fatal("validation ran runtime factories")
	}
	if err = runtime.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer closeRuntime(t, runtime)
	db := connect(t, runtime)
	exec(t, db, "INSERT INTO kv (`key`,value) VALUES ('registered','used')")
	want(t, db, "registered", []byte("used"))
	if opens.Load() != 1 || compiles.Load() < 2 || sessions.Load() != 1 || frontends.Load() != 1 || attaches.Load() != 1 || begins.Load() != 1 {
		t.Fatalf("factories not selected: %d %d %d %d %d %d", opens.Load(), compiles.Load(), sessions.Load(), frontends.Load(), attaches.Load(), begins.Load())
	}
}
func TestRegistryRejectsMissingCapabilitiesAndDuplicates(t *testing.T) {
	r := DefaultRegistry()
	if err := r.RegisterModel("kv", ModelModule{Model: kv.Model{}}); err == nil {
		t.Fatal("duplicate registration accepted")
	}
	if err := r.RegisterSession("needs-extra", SessionModule{Contract: Contract{Requires: []Capability{"relational-executor"}}, Factory: kvsession.NewFactory}); err != nil {
		t.Fatal(err)
	}
	c := testConfig(t, "memory", true)
	c.Modules.Session = "needs-extra"
	if _, err := New(c, r); err == nil || !strings.Contains(err.Error(), "relational-executor") {
		t.Fatal("missing capability accepted", err)
	}
}
