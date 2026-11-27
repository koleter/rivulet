package profile

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"time"

	"dbplan/framework"
	"dbplan/framework/frontend"
	mysqlfront "dbplan/framework/frontend/mysql"
	"dbplan/framework/model"
	"dbplan/framework/model/kv"
	"dbplan/framework/query/kvsql"
	"dbplan/framework/session"
	kvsession "dbplan/framework/session/kv"
	"dbplan/storage"
	"github.com/koleter/rivulet/replication"
)

type Capability string

const (
	AtomicBatch   Capability = "atomic-batch"
	PointReads    Capability = "point-reads"
	Snapshots     Capability = "native-snapshots"
	Persistent    Capability = "persistent"
	MemoryOnly    Capability = "memory-only"
	KVModel       Capability = "kv-model"
	KVSQL         Capability = "kvsql"
	SQLSessions   Capability = "sql-sessions"
	MySQLProtocol Capability = "mysql-protocol"
	Transactions  Capability = "transactions"
)

type Contract struct{ Provides, Requires []Capability }
type StorageModule struct {
	Contract
	Open    func() (storage.Engine, error)
	OpenLog func() (replication.LogStore, error) // nil uses the engine-backed log
}
type TransactionModule struct {
	Contract
	Attach func(*framework.Framework) session.Transactions
}
type ModelModule struct {
	Contract
	Model model.Plugin
}
type LanguageModule struct {
	Contract
	Compiler frontend.Compiler
}
type SessionModule struct {
	Contract
	Factory session.Factory
}
type FrontendModule struct {
	Contract
	Factory frontend.Factory
}

// StorageFactory validates settings and returns deferred open functions. It
// must not perform I/O; New/check-config run it before runtime startup.
type StorageFactory func(StorageConfig) (StorageModule, error)
type ProfileModule struct {
	Contract
	Defaults Modules
}
type Registry struct {
	storage      map[string]StorageFactory
	transactions map[string]TransactionModule
	models       map[string]ModelModule
	languages    map[string]LanguageModule
	sessions     map[string]SessionModule
	frontends    map[string]FrontendModule
	profiles     map[string]ProfileModule
}

func NewRegistry() *Registry {
	return &Registry{storage: map[string]StorageFactory{}, transactions: map[string]TransactionModule{}, models: map[string]ModelModule{}, languages: map[string]LanguageModule{}, sessions: map[string]SessionModule{}, frontends: map[string]FrontendModule{}, profiles: map[string]ProfileModule{}}
}
func register[T any](m map[string]T, name string, value T) error {
	if name == "" {
		return fmt.Errorf("module name required")
	}
	if _, ok := m[name]; ok {
		return fmt.Errorf("duplicate registration %q", name)
	}
	m[name] = value
	return nil
}
func (r *Registry) RegisterStorage(n string, v StorageFactory) error {
	if v == nil {
		return fmt.Errorf("storage factory required")
	}
	return register(r.storage, n, v)
}
func (r *Registry) RegisterTransactions(n string, v TransactionModule) error {
	return register(r.transactions, n, v)
}
func (r *Registry) RegisterModel(n string, v ModelModule) error {
	if v.Model == nil {
		return fmt.Errorf("model required")
	}
	return register(r.models, n, v)
}
func (r *Registry) RegisterLanguage(n string, v LanguageModule) error {
	if v.Compiler == nil {
		return fmt.Errorf("compiler required")
	}
	return register(r.languages, n, v)
}
func (r *Registry) RegisterSession(n string, v SessionModule) error {
	if v.Factory == nil {
		return fmt.Errorf("session factory required")
	}
	return register(r.sessions, n, v)
}
func (r *Registry) RegisterFrontend(n string, v FrontendModule) error {
	if v.Factory == nil {
		return fmt.Errorf("frontend factory required")
	}
	return register(r.frontends, n, v)
}
func (r *Registry) RegisterProfile(n string, v ProfileModule) error {
	return register(r.profiles, n, v)
}
func DefaultRegistry() *Registry {
	r := NewRegistry()
	_ = r.RegisterStorage("memory", func(c StorageConfig) (StorageModule, error) {
		return StorageModule{Contract: Contract{Provides: []Capability{AtomicBatch, PointReads, Snapshots, MemoryOnly}}, Open: func() (storage.Engine, error) { return storage.NewMemory(), nil }, OpenLog: func() (replication.LogStore, error) { return replication.NewMemoryLog(), nil }}, nil
	})
	_ = r.RegisterStorage("bolt", func(c StorageConfig) (StorageModule, error) {
		return StorageModule{Contract: Contract{Provides: []Capability{AtomicBatch, PointReads, Snapshots, Persistent}}, Open: func() (storage.Engine, error) {
			return storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(c.Path, "data.db")})
		}}, nil
	})
	_ = r.RegisterStorage("pebble", func(c StorageConfig) (StorageModule, error) {
		return StorageModule{Contract: Contract{Provides: []Capability{AtomicBatch, PointReads, Snapshots, Persistent}}, Open: func() (storage.Engine, error) {
			return storage.OpenPebble(storage.PebbleOptions{Path: filepath.Join(c.Path, "pebble")})
		}}, nil
	})
	_ = r.RegisterTransactions("none", TransactionModule{})
	_ = r.RegisterTransactions("native", TransactionModule{Contract: Contract{Provides: []Capability{Transactions}, Requires: []Capability{AtomicBatch, Snapshots}}, Attach: func(f *framework.Framework) session.Transactions { return nativeTransactions{f} }})
	_ = r.RegisterModel("kv", ModelModule{Contract: Contract{Provides: []Capability{KVModel}, Requires: []Capability{PointReads, AtomicBatch}}, Model: kv.Model{}})
	_ = r.RegisterLanguage("kvsql", LanguageModule{Contract: Contract{Provides: []Capability{KVSQL}, Requires: []Capability{KVModel}}, Compiler: kvsql.Compiler{}})
	_ = r.RegisterSession("kv", SessionModule{Contract: Contract{Provides: []Capability{SQLSessions}, Requires: []Capability{KVSQL, KVModel}}, Factory: kvsession.NewFactory})
	_ = r.RegisterFrontend("mysql", FrontendModule{Contract: Contract{Provides: []Capability{MySQLProtocol}, Requires: []Capability{SQLSessions}}, Factory: mysqlfront.New})
	_ = r.RegisterProfile("mysql-kv", ProfileModule{Contract: Contract{Requires: []Capability{MySQLProtocol, KVModel, SQLSessions}}, Defaults: Modules{Model: "kv", Language: "kvsql", Session: "kv", Frontend: "mysql"}})
	return r
}

type nativeTransactions struct{ f *framework.Framework }

func (n nativeTransactions) Begin(ctx context.Context, id string) (session.View, error) {
	v, err := n.f.OpenSnapshot(ctx, id)
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client, clientErr := n.f.Client()
		var closeErr error
		if clientErr == nil {
			closeErr = client.CloseSnapshot(cleanup, id)
		} else {
			closeErr = clientErr
		}
		return nil, fmt.Errorf("open snapshot %s: %w", id, errors.Join(err, closeErr))
	}
	return v, nil
}

// Manifest describes assembled capabilities; it contains no credentials.
type Manifest struct {
	Profile      string       `json:"profile"`
	Modules      Modules      `json:"modules"`
	Storage      string       `json:"storage"`
	Transactions string       `json:"transactions"`
	Capabilities []Capability `json:"capabilities"`
}
type resolved struct {
	storageFactory StorageFactory
	storage        StorageModule
	transactions   TransactionModule
	model          ModelModule
	language       LanguageModule
	session        SessionModule
	frontend       FrontendModule
	manifest       Manifest
}

func resolve(c *Config, r *Registry) (resolved, error) {
	var out resolved
	if err := c.defaults(); err != nil {
		return out, err
	}
	if r == nil {
		r = DefaultRegistry()
	}
	p, ok := r.profiles[c.Profile]
	if !ok {
		return out, fmt.Errorf("unknown profile %q", c.Profile)
	}
	if c.Modules.Model == "" {
		c.Modules.Model = p.Defaults.Model
	}
	if c.Modules.Language == "" {
		c.Modules.Language = p.Defaults.Language
	}
	if c.Modules.Session == "" {
		c.Modules.Session = p.Defaults.Session
	}
	if c.Modules.Frontend == "" {
		c.Modules.Frontend = p.Defaults.Frontend
	}
	sf, ok := r.storage[c.Storage.Module]
	if !ok {
		return out, fmt.Errorf("unknown storage module %q", c.Storage.Module)
	}
	out.storageFactory = sf
	var err error
	out.storage, err = sf(c.Storage)
	if err != nil {
		return out, err
	}
	if out.storage.Open == nil {
		return out, fmt.Errorf("storage open factory required")
	}
	if out.transactions, ok = r.transactions[c.Transactions.Module]; !ok {
		return out, fmt.Errorf("unknown transaction module %q", c.Transactions.Module)
	}
	if out.model, ok = r.models[c.Modules.Model]; !ok {
		return out, fmt.Errorf("unknown model module %q", c.Modules.Model)
	}
	if out.language, ok = r.languages[c.Modules.Language]; !ok {
		return out, fmt.Errorf("unknown language module %q", c.Modules.Language)
	}
	if out.session, ok = r.sessions[c.Modules.Session]; !ok {
		return out, fmt.Errorf("unknown session module %q", c.Modules.Session)
	}
	if out.frontend, ok = r.frontends[c.Modules.Frontend]; !ok {
		return out, fmt.Errorf("unknown frontend module %q", c.Modules.Frontend)
	}
	contracts := []Contract{out.storage.Contract, out.transactions.Contract, out.model.Contract, out.language.Contract, out.session.Contract, out.frontend.Contract, p.Contract}
	caps := map[Capability]bool{}
	for _, v := range contracts {
		for _, cap := range v.Provides {
			caps[cap] = true
		}
	}
	for _, v := range contracts {
		for _, cap := range v.Requires {
			if !caps[cap] {
				return out, fmt.Errorf("module dependency requires capability %q", cap)
			}
		}
	}
	if c.Storage.Mode == "memory" && (!caps[MemoryOnly] || caps[Persistent] || out.storage.OpenLog == nil) {
		return out, fmt.Errorf("memory mode requires a memory-only engine and log")
	}
	if c.Storage.Mode == "disk" && (!caps[Persistent] || caps[MemoryOnly]) {
		return out, fmt.Errorf("disk mode requires a persistent engine")
	}
	if caps[Transactions] != c.Transactions.Enabled || c.Transactions.Enabled && out.transactions.Attach == nil {
		return out, fmt.Errorf("transaction module does not satisfy enabled configuration")
	}
	out.manifest = Manifest{Profile: c.Profile, Modules: c.Modules, Storage: c.Storage.Module, Transactions: c.Transactions.Module}
	for cap := range caps {
		out.manifest.Capabilities = append(out.manifest.Capabilities, cap)
	}
	sort.Slice(out.manifest.Capabilities, func(i, j int) bool { return out.manifest.Capabilities[i] < out.manifest.Capabilities[j] })
	return out, nil
}
