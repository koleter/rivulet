// Package replica adapts database commands and storage to the independent
// replication library. Database-specific semantics stay at this boundary.
package replica

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/koleter/rivulet"
	"io"
	"time"

	core "dbplan/framework/api"
	"dbplan/framework/internal/execution"
	"dbplan/storage"
	r "github.com/koleter/rivulet/replication"
)

type Node struct{ *r.Node }
type Options struct {
	ID, Shard                string
	Epoch                    uint64
	Role                     r.Role
	RejoinID                 string
	SwitchRecovery           *rivulet.SwitchTicket
	Engine                   storage.Engine
	LogStore                 r.LogStore
	BatchEntries, BatchBytes int
	CacheEntries, CacheBytes int
	Recovery                 r.RecoveryBudget
	CheckpointEntries        uint64
	MaxLogEntries            uint64
	Members                  []string
	Downstream               []r.Peer
	AckPolicy                r.AckPolicy
	AckCondition             r.Condition
	TimeoutPolicy            r.TimeoutPolicy
	Timeout                  time.Duration
	Promotion                *r.PrimaryOptions
	Configuration            *rivulet.ConfigurationTicket
}
type engineStore struct {
	engine storage.Engine
	key    []byte
}

func (s engineStore) Load() ([]byte, error) { return s.engine.Get(s.key) }
func (s engineStore) Save(b []byte) error {
	return s.engine.Write([]storage.Update{{Key: s.key, Value: b}})
}
func (s engineStore) Persistent() bool { return s.engine.Persistent() }

type machine struct {
	state  *execution.Machine
	stored *execution.Stored
	err    error
}

func (m *machine) ApplyEntry(e r.Entry) ([]byte, error) { return m.apply(e.Data, e.LSN, e.Digest) }
func (m *machine) Apply(b []byte) ([]byte, error)       { return m.apply(b, 0, "") }
func (m *machine) apply(b []byte, index uint64, digest string) ([]byte, error) {
	if m.err != nil {
		return nil, m.err
	}
	var command core.Command
	if err := json.Unmarshal(b, &command); err != nil {
		return nil, err
	}
	if m.stored != nil {
		result, err := m.stored.ApplyAt(index, digest, command)
		if err != nil {
			return nil, err
		}
		return json.Marshal(result)
	}
	return json.Marshal(m.state.Apply(command))
}
func (m *machine) Query(b []byte) ([]byte, error) {
	if m.err != nil {
		return nil, m.err
	}
	var command core.Command
	if err := json.Unmarshal(b, &command); err != nil {
		return nil, err
	}
	if !isRead(command.Op) {
		return json.Marshal(core.Result{Error: core.E(core.Invalid, "read API only")})
	}
	if m.stored != nil {
		result, err := m.stored.Apply(command)
		if err != nil {
			m.err = err
			return nil, err
		}
		return json.Marshal(result)
	}
	return json.Marshal(m.state.Apply(command))
}
func (m *machine) Failure() error { return m.err }
func (m *machine) Snapshot() ([]byte, error) {
	if m.err != nil {
		return nil, m.err
	}
	if m.stored != nil {
		return m.stored.Snapshot()
	}
	return m.state.Snapshot()
}
func (m *machine) ValidateSnapshot(b []byte) error {
	if m.err != nil {
		return m.err
	}
	if m.stored != nil {
		return m.stored.ValidateSnapshot(b)
	}
	current, err := m.Snapshot()
	if err != nil {
		return err
	}
	if !bytes.Equal(current, b) {
		return fmt.Errorf("snapshot state mismatch")
	}
	return nil
}
func (m *machine) Restore(b []byte) error {
	if m.err != nil {
		return m.err
	}
	if m.stored != nil {
		return m.stored.Restore(b)
	}
	return m.state.Restore(b)
}
func (m *machine) WriteSnapshot(w io.Writer) error {
	if m.err != nil {
		return m.err
	}
	if m.stored != nil {
		return m.stored.WriteSnapshot(w)
	}
	b, err := m.Snapshot()
	if err == nil {
		_, err = w.Write(b)
	}
	return err
}
func (m *machine) ReadSnapshot(r io.Reader) error {
	if m.err != nil {
		return m.err
	}
	if m.stored != nil {
		return m.stored.ReadSnapshot(r)
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	return m.Restore(b)
}
func (m *machine) Discard() error {
	if m.stored != nil {
		return m.stored.Discard()
	}
	return nil
}
func New(o Options) (*Node, error) {
	if o.Engine == nil {
		return nil, core.E(core.Invalid, "engine required")
	}
	if err := execution.ResetCache(o.Engine, o.Shard); err != nil {
		return nil, err
	}
	var factoryErr error
	factory := func() r.StateMachine {
		if _, ok := o.Engine.(storage.RangeScanner); ok {
			state, err := execution.NewStored(o.Engine, o.Shard)
			if err != nil {
				factoryErr = err
			}
			return &machine{stored: state, err: err}
		}
		return &machine{state: execution.NewMachine()}
	}
	log := o.LogStore
	if log == nil {
		var err error
		log, err = openEngineLog(o.Engine, o.Shard)
		if err != nil {
			return nil, err
		}
	}
	n, err := r.New(r.Options{Configuration: o.Configuration, ID: o.ID, Group: o.Shard, Epoch: o.Epoch, Role: o.Role, RejoinID: o.RejoinID, SwitchRecovery: o.SwitchRecovery, LogStore: log, BatchEntries: o.BatchEntries, BatchBytes: o.BatchBytes, CacheEntries: o.CacheEntries, CacheBytes: o.CacheBytes, Recovery: o.Recovery, CheckpointEntries: o.CheckpointEntries, MaxLogEntries: o.MaxLogEntries, Store: engineStore{o.Engine, []byte("replica/" + o.Shard + "/state")}, NewStateMachine: factory, Members: o.Members, Downstream: o.Downstream, AckPolicy: o.AckPolicy, AckCondition: o.AckCondition, Timeout: o.Timeout, TimeoutPolicy: o.TimeoutPolicy, Promotion: o.Promotion})
	if err == nil && factoryErr != nil {
		_ = n.Close()
		err = factoryErr
	}
	if err != nil {
		_ = log.Close()
		return nil, translate(err)
	}
	return &Node{n}, nil
}
func isRead(op string) bool {
	switch op {
	case "get", "get_at", "snapshot_status", "snapshot_building", "active_snapshots", "status", "pending", "branch_status":
		return true
	}
	return false
}
func translate(err error) error {
	var e *r.Error
	if errors.As(err, &e) {
		return core.E(core.Code(e.Code), "%s", e.Message)
	}
	return err
}
func decode(result r.Result, err error) (core.Result, error) {
	if err != nil {
		return core.Result{}, translate(err)
	}
	var out core.Result
	if err = json.Unmarshal(result.Data, &out); err != nil {
		return out, err
	}
	out.Degraded = out.Degraded || result.Degraded
	return out, nil
}
func (n *Node) Execute(ctx context.Context, c core.Command) (core.Result, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return core.Result{}, err
	}
	if isRead(c.Op) {
		return decode(n.Node.Query(ctx, b))
	}
	return decode(n.Node.Execute(ctx, b))
}

func (n *Node) ExecuteAtEpoch(ctx context.Context, c core.Command, epoch uint64) (core.Result, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return core.Result{}, err
	}
	if isRead(c.Op) {
		return decode(n.Node.QueryAtEpoch(ctx, b, epoch))
	}
	return decode(n.Node.ExecuteAtEpoch(ctx, b, epoch))
}
func (n *Node) Read(ctx context.Context, c core.Command, min uint64) (core.Result, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return core.Result{}, err
	}
	return decode(n.Node.Read(ctx, b, min))
}

// Database adapter aliases keep policy construction convenient at this boundary.
type Role = r.Role
type Peer = r.Peer
type Frame = r.Frame
type Receipt = r.Receipt
type AckPolicy = r.AckPolicy
type Condition = r.Condition
type TimeoutPolicy = r.TimeoutPolicy
type Count = r.Count
type All = r.All
type Priority = r.Priority
type Received = r.Received
type Durable = r.Durable
type Applied = r.Applied
type ReturnUnknown = r.ReturnUnknown
type Wait = r.Wait
type Degrade = r.Degrade

const (
	Primary  = r.Primary
	Follower = r.Follower
)
