package profile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"dbplan/cluster"
	"dbplan/cluster/replication"
	"dbplan/framework"
	core "dbplan/framework/api"
	"dbplan/framework/frontend"
	"dbplan/framework/policy/routing"
	"dbplan/framework/session"
	txn "dbplan/framework/transaction"
	"dbplan/storage"
)

type Runtime struct {
	mu                sync.Mutex
	config            Config
	modules           resolved
	kernel            *framework.Framework
	frontend          frontend.Server
	release           func() error
	closed            bool
	maintenanceCancel context.CancelFunc
	maintenanceDone   chan struct{}
}

// New resolves factories and checks declared capabilities without opening any
// engines, creating files, listening, or probing external services.
func New(c Config, r *Registry) (*Runtime, error) {
	m, err := resolve(&c, r)
	if err != nil {
		return nil, err
	}
	return &Runtime{config: c, modules: m}, nil
}
func (r *Runtime) Manifest() Manifest {
	m := r.modules.manifest
	m.Capabilities = append([]Capability(nil), m.Capabilities...)
	return m
}
func (r *Runtime) Address() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frontend == nil {
		return ""
	}
	return r.frontend.Address()
}
func (r *Runtime) Start(ctx context.Context) (err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.kernel != nil {
		return fmt.Errorf("profile already started or closed")
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			if r.kernel != nil {
				_ = r.kernel.Close()
				r.kernel = nil
			}
			if r.release != nil {
				_ = r.release()
				r.release = nil
			}
			r.closed = true
		}
	}()
	if r.config.Storage.Mode == "disk" {
		if err = r.openManifest(ctx); err != nil {
			return err
		}
	}
	router, _ := routing.New([]string{"kv"})
	m := r.modules
	node := framework.NodeOptions{ID: "local", Endpoint: "inproc://local", OpenEngine: func(string) (storage.Engine, error) {
		e, eerr := m.storage.Open()
		if eerr != nil {
			return nil, eerr
		}
		if e == nil {
			return nil, fmt.Errorf("storage factory returned nil")
		}
		if e.Persistent() != (r.config.Storage.Mode == "disk") {
			_ = e.Close()
			return nil, fmt.Errorf("engine persistence differs from declared storage capability")
		}
		if r.config.Transactions.Enabled {
			if _, ok := e.(storage.RangeScanner); !ok {
				_ = e.Close()
				return nil, fmt.Errorf("native transactions require engine RangeScanner")
			}
		}
		return e, nil
	}}
	if m.storage.OpenLog != nil {
		node.OpenLog = func(string) (replication.LogStore, error) {
			log, e := m.storage.OpenLog()
			if e != nil {
				return nil, e
			}
			if log == nil {
				return nil, fmt.Errorf("log factory returned nil")
			}
			if log.Persistent() != (r.config.Storage.Mode == "disk") {
				_ = log.Close()
				return nil, fmt.Errorf("log persistence differs from storage mode")
			}
			return log, nil
		}
	}
	condition := replication.Condition(replication.Applied{})
	if r.config.Storage.Mode == "disk" {
		condition = replication.Durable{}
	}
	o := framework.Options{Nodes: []framework.NodeOptions{node}, Shards: []framework.ShardOptions{{ID: "kv", Primary: "local", Epoch: 1, AckPolicy: replication.Count(0), AckCondition: condition, Timeout: time.Second, CheckpointEntries: 1024, MaxLogEntries: 8192}}, JournalShard: "kv", Model: m.model.Model, Router: router, Transport: &localTransport{}, Transactions: txn.Options{Local: r.config.Transactions.Enabled}}
	r.kernel, err = framework.New(o)
	if err != nil {
		return err
	}
	if err = r.kernel.Start(ctx); err != nil {
		return err
	}
	// No old process/session can hold a snapshot under the profile ownership
	// lock. Finish durable decisions before releasing crash-orphaned pins.
	if _, err = r.kernel.Recover(ctx); err != nil {
		return err
	}
	active, e := core.Call(ctx, r.kernel.Backend("kv"), core.Command{Op: "active_snapshots"})
	if e != nil {
		return e
	}
	for _, snap := range active.Snapshots {
		if err = r.kernel.CloseReadSnapshot(ctx, snap.ID); err != nil {
			return err
		}
	}
	env := session.Environment{Store: r.kernel, Compiler: m.language.Compiler, Database: r.config.MySQL.Database}
	if m.transactions.Attach != nil {
		env.Transactions = m.transactions.Attach(r.kernel)
	}
	if r.config.Transactions.Enabled && env.Transactions == nil {
		return fmt.Errorf("transaction factory returned nil")
	}
	sessions, err := m.session.Factory(env)
	if err != nil {
		return err
	}
	if sessions == nil {
		return fmt.Errorf("session factory returned nil")
	}
	listener, err := net.Listen("tcp", r.config.MySQL.Address)
	if err != nil {
		return err
	}
	r.frontend, err = m.frontend.Factory(frontend.Options{Listener: listener, User: r.config.MySQL.User, Password: r.config.MySQL.Password, Sessions: sessions})
	if err != nil {
		_ = listener.Close()
		return err
	}
	if r.frontend == nil {
		_ = listener.Close()
		return fmt.Errorf("frontend factory returned nil")
	}
	maintenance, cancel := context.WithCancel(ctx)
	r.maintenanceCancel = cancel
	r.maintenanceDone = make(chan struct{})
	go func() {
		defer close(r.maintenanceDone)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-maintenance.Done():
				return
			case <-ticker.C:
				attempt, finish := context.WithTimeout(maintenance, 250*time.Millisecond)
				_, _ = r.kernel.CollectVersions(attempt, "kv", 128)
				finish()
			}
		}
	}()
	return nil
}
func (r *Runtime) Close(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	if r.maintenanceCancel != nil {
		r.maintenanceCancel()
		select {
		case <-r.maintenanceDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if r.frontend != nil {
		if err := r.frontend.Close(ctx); err != nil {
			return err
		}
	}
	var err error
	if r.kernel != nil {
		err = r.kernel.Close()
	}
	if r.release != nil {
		err = errors.Join(err, r.release())
		r.release = nil
	}
	r.closed = true
	return err
}

type diskIdentity struct {
	Format                                               int
	Profile, Storage, Model, Language, Session, Database string
}

func (r *Runtime) openManifest(ctx context.Context) error {
	dir := r.config.Storage.Path
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	lockCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	release, err := (cluster.FileOwnership{Path: filepath.Join(dir, "profile.lock")}).Acquire(lockCtx)
	if err != nil {
		return fmt.Errorf("profile storage ownership: %w", err)
	}
	r.release = release
	want := diskIdentity{1, r.config.Profile, r.config.Storage.Module, r.config.Modules.Model, r.config.Modules.Language, r.config.Modules.Session, r.config.MySQL.Database}
	path := filepath.Join(dir, "profile.json")
	b, err := os.ReadFile(path)
	if err == nil {
		var have diskIdentity
		if err = json.Unmarshal(b, &have); err != nil {
			return fmt.Errorf("invalid storage identity: %w", err)
		}
		if have != want {
			return fmt.Errorf("storage identity differs from configured profile/model/database; use a migration or a new path")
		}
		return nil
	}
	if !os.IsNotExist(err) {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() != "profile.lock" && entry.Name() != "profile.json.tmp" {
			return fmt.Errorf("refusing to initialize unrecognized nonempty storage directory")
		}
	}
	b, err = json.MarshalIndent(want, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.OpenFile(path+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, writeErr := tmp.Write(b)
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if err = errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	if err = os.Rename(path+".tmp", path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
