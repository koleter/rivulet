// Package replication implements primary/replica log shipping with automatic
// fixed-membership elections and controlled leadership transfer.
package replication

import (
	"bytes"
	"context"
	"fmt"
	"github.com/koleter/rivulet"
	"log/slog"
	"sync"
	"time"
)

// Entry is one log record, hash-chained to its predecessor.
type Entry struct {
	LSN, Epoch       uint64
	Previous, Digest string
	Data             []byte
	TransferTarget   string `json:",omitempty"` // internal committed handoff intent
	Noop             bool   `json:",omitempty"` // internal current-term commitment barrier
}

// Frame is one replication message: a probe, a full snapshot install, or a
// log delta with a commit boundary.
type Frame struct {
	Group          string
	Epoch          uint64
	Entries        []Entry
	Commit         uint64
	PreviousIndex  uint64
	PreviousDigest string
	Probe          bool
	Snapshot       []byte
}

// Status reports a replica's identity, role, and replication positions.
type Status = rivulet.Status

// Peer is a downstream replication receiver.
type Peer interface {
	Sync(context.Context, Frame) ([]Receipt, error)
}

// Options configures one node and is frozen once New returns.
type Options struct {
	ID, Group          string
	Epoch              uint64       // initial term; zero defaults to 1
	Role               rivulet.Role // legacy bootstrap hint; never grants primary authority
	RejoinID           string       // operation ID that quarantines a recovering replica
	SwitchRecovery     *rivulet.SwitchTicket
	LogStore           LogStore // preferred incremental backend; Store is a legacy/migration source
	BatchEntries       int
	BatchBytes         int
	CacheEntries       int // zero selects 128; negative disables the entry cache
	CacheBytes         int // zero selects 4 MiB; negative disables the entry cache
	Recovery           RecoveryBudget
	CheckpointEntries  uint64 // zero disables threshold-based Maintain checkpoints
	MaxLogEntries      uint64 // zero is unlimited; primary appends stop until checkpoint frees space
	Store              StateStore
	NewStateMachine    MachineFactory
	MaxPayload         int
	Members            []string // all follower IDs, including cascading descendants
	Downstream         []Peer   // direct links only; leaf followers have none
	AckPolicy          AckPolicy
	AckCondition       Condition
	Timeout            time.Duration
	TimeoutPolicy      TimeoutPolicy
	Promotion          *PrimaryOptions
	Configuration      *rivulet.ConfigurationTicket
	Logger             *slog.Logger             // nil uses slog.Default; never logs command contents
	Election           ElectionOptions          // election scheduling; zero values use defaults
	ReplicationTargets []string                 // optional physical log destinations; never reduces voting quorum
	Peers              map[string]ConsensusPeer // node ID -> trusted group transport
	Voters             []string                 // fixed voting members, including this node; empty defaults to this node only
}

// PrimaryOptions are the replication settings installed on promotion.
type PrimaryOptions struct {
	Members       []string
	Downstream    []Peer
	AckPolicy     AckPolicy
	AckCondition  Condition
	TimeoutPolicy TimeoutPolicy
}

// diskImage is the durable replication image: the checkpoint at Base plus the
// contiguous in-memory suffix after it.
type diskImage struct {
	LogMetadata

	Version      int // image format version: 2 legacy whole-state, 3 incremental log
	Entries      []Entry
	State        []byte // legacy whole-state snapshot, verified against replay
	Base         uint64 // checkpoint index; 0 means no checkpoint
	BaseEpoch    uint64
	BaseDigest   string
	BaseState    []byte
	BaseChecksum string
	BaseStreamed bool  `json:",omitempty"` // checkpoint payload lives in the log backend, not inline
	BaseSize     int64 `json:",omitempty"`
}

// Node hosts one replication role for one group.
type Node struct {
	mu                         sync.Mutex
	options                    Options
	image                      diskImage
	machine                    StateMachine
	closed                     bool
	failed                     error       // sticky storage failure; the node must be restarted
	persisted                  uint64      // highest LSN durably written to the log store
	persistedMeta              LogMetadata // last metadata known written to the log store
	indexed                    bool        // LogStore implements IndexedLogStore (bounded replay)
	tail                       uint64      // last LSN when indexed; entries live on disk
	cache                      map[uint64]Entry
	cacheOrder                 []uint64 // LRU order of cached entry LSNs
	cacheBytes                 int
	replayEntries, replayBytes uint64 // usage measured by the last replay
	election                   *electionState
	managed                    bool // storage primitives are opened before the runtime is attached
}

// New restores a durable group member and always starts failure detection and
// elections. ElectionOptions only tunes scheduling; no role is assigned directly.
func New(o Options) (*Node, error) {
	if err := prepareElectionOptions(&o); err != nil {
		return nil, err
	}
	return openReplica(o, true)
}

// openReplica initializes storage independently of its network runtime. The
// public constructor always attaches the automatic election runtime.
func openReplica(o Options, managed bool) (*Node, error) {
	if o.ID == "" || o.Group == "" || o.Epoch == 0 || (o.Store == nil && o.LogStore == nil) || o.NewStateMachine == nil {
		return nil, fmt.Errorf("id, group, epoch, log store (or legacy store) and state-machine factory required")
	}
	if o.Role != rivulet.Primary && o.Role != rivulet.Follower && o.Role != rivulet.Recovering && o.Role != rivulet.Maintenance {
		return nil, fmt.Errorf("invalid role")
	}
	if o.Recovery.Timeout < 0 || (o.MaxLogEntries > 0 && o.CheckpointEntries > o.MaxLogEntries) {
		return nil, fmt.Errorf("invalid recovery timeout or checkpoint threshold above log limit")
	}
	switch p := o.AckPolicy.(type) {
	case Fixed:
		p.Nodes = append([]string(nil), p.Nodes...)
		o.AckPolicy = p
	case Priority:
		p.Candidates = append([]string(nil), p.Candidates...)
		o.AckPolicy = p
	}
	if o.AckPolicy == nil {
		o.AckPolicy = Count(0)
	}
	if o.AckCondition == nil {
		o.AckCondition = Received{}
	}
	if o.TimeoutPolicy == nil {
		o.TimeoutPolicy = ReturnUnknown{}
	}
	if o.Timeout <= 0 {
		o.Timeout = time.Second
	}
	o.Members = append([]string(nil), o.Members...)
	o.Downstream = append([]Peer(nil), o.Downstream...)
	if !managed && len(o.ReplicationTargets) > 0 {
		o.Downstream = nil
		seenTargets := map[string]bool{}
		for _, id := range o.ReplicationTargets {
			if id == o.ID || !rivulet.Contains(o.Members, id) || seenTargets[id] || o.Peers[id] == nil {
				return nil, fmt.Errorf("invalid replication target %q", id)
			}
			seenTargets[id] = true
			peer, ok := o.Peers[id].(Peer)
			if !ok {
				return nil, fmt.Errorf("target %q does not support replication", id)
			}
			o.Downstream = append(o.Downstream, peer)
		}
		o.ReplicationTargets = append([]string(nil), o.ReplicationTargets...)
	}
	seen := map[string]bool{}
	for _, id := range o.Members {
		if id == "" || id == o.ID || seen[id] {
			return nil, fmt.Errorf("invalid replica membership")
		}
		seen[id] = true
	}
	if err := o.AckPolicy.Validate(o.Members); err != nil {
		return nil, err
	}
	if !managed && len(o.ReplicationTargets) > 0 {
		receipts := map[string]Receipt{}
		for _, id := range o.ReplicationTargets {
			receipts[id] = Receipt{ID: id, Received: 1, Durable: 1, Committed: 1, Applied: 1}
		}
		if !o.AckPolicy.Satisfied(o.Members, receipts, o.AckCondition, 1) {
			return nil, fmt.Errorf("replication targets cannot satisfy the configured ACK policy")
		}
	}
	if o.TimeoutPolicy.Action() == FallbackAction {
		if o.TimeoutPolicy.Fallback() == nil {
			return nil, fmt.Errorf("fallback policy required")
		}
		if err := o.TimeoutPolicy.Fallback().Validate(o.Members); err != nil {
			return nil, err
		}
	}
	if o.AckCondition.NeedsDisk() && !persistent(o) {
		return nil, fmt.Errorf("durable ACK requires persistent local engine")
	}
	if o.Role == rivulet.Recovering && ((o.RejoinID == "" && o.Configuration == nil) || o.LogStore == nil) {
		return nil, fmt.Errorf("recovering node needs operation ID and incremental log")
	}
	if o.Role == rivulet.Maintenance && (o.SwitchRecovery == nil || o.LogStore == nil) {
		return nil, fmt.Errorf("maintenance requires persisted switch ticket and incremental log")
	}
	if o.SwitchRecovery != nil {
		if o.Role != rivulet.Maintenance && o.Role != o.SwitchRecovery.Role {
			return nil, fmt.Errorf("requested role differs from switch ticket")
		}
		if err := o.SwitchRecovery.Validate(); err != nil {
			return nil, err
		}
		if o.SwitchRecovery.Node != o.ID || o.SwitchRecovery.Group != o.Group || o.SwitchRecovery.Epoch != o.Epoch {
			return nil, fmt.Errorf("switch ticket identity mismatch")
		}
	}
	n := &Node{
		options: o,
		managed: managed,
		machine: o.NewStateMachine(),
		image: diskImage{
			LogMetadata: LogMetadata{ID: o.ID, Group: o.Group, Epoch: o.Epoch, Role: o.Role, RejoinID: o.RejoinID},
			Version:     2,
		},
	}
	if n.machine == nil {
		return nil, fmt.Errorf("state-machine factory returned nil")
	}
	if n.options.MaxPayload <= 0 {
		n.options.MaxPayload = 1024 * 1024
	}
	if n.options.BatchEntries <= 0 {
		n.options.BatchEntries = 128
	}
	if n.options.BatchBytes <= 0 {
		n.options.BatchBytes = 4 << 20
	}
	if n.options.CacheEntries == 0 {
		n.options.CacheEntries = 128
	}
	if n.options.CacheBytes == 0 {
		n.options.CacheBytes = 4 << 20
	}
	if err := n.restore(); err != nil {
		return nil, err
	}
	if err := n.persist(); err != nil {
		return nil, err
	}
	if managed {
		if err := n.startElection(); err != nil {
			return nil, err
		}
	}
	n.mu.Lock()
	n.log(slog.LevelInfo, "replication.node_started", "role", n.image.Role, "epoch", n.image.Epoch, "committed", n.image.Commit, "voters", n.options.Voters)
	n.mu.Unlock()
	return n, nil
}

// storageAvailable reports whether control-plane operations can proceed.
func (n *Node) storageAvailable() error {
	if health, ok := n.machine.(interface{ Failure() error }); ok && health.Failure() != nil {
		n.failed = health.Failure()
	}
	if n.closed {
		return E(Unavailable, "replica closed")
	}
	if n.failed != nil {
		return E(InDoubt, "replica requires restart after storage error: %v", n.failed)
	}
	return nil
}

// available reports whether data-plane operations can proceed; quarantined or
// configuration-pending replicas reject them.
func (n *Node) available() error {
	if n.election != nil && n.election.ctx.Err() != nil {
		return E(Unavailable, "node is stopping")
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	if n.image.Role == rivulet.Recovering || n.image.Role == rivulet.Maintenance {
		return E(Unavailable, "replica is quarantined for rejoin")
	}
	if n.image.PendingConfiguration != "" {
		return E(Unavailable, "replica configuration publication pending")
	}
	return nil
}

// Execute appends opaque application bytes. Retrying an unknown outcome can
// execute twice; applications encode an idempotency key in their own commands.
func (n *Node) Execute(ctx context.Context, data []byte) (Result, error) {
	return n.execute(ctx, data, 0)
}

// ExecuteAtEpoch rejects a stale coordinator under the same lock as the append.
func (n *Node) ExecuteAtEpoch(ctx context.Context, data []byte, epoch uint64) (Result, error) {
	if epoch == 0 {
		return Result{}, E(Invalid, "epoch required")
	}
	return n.execute(ctx, data, epoch)
}

// execute appends, persists, and commits data; a nonzero epoch fences stale
// coordinators.
func (n *Node) execute(ctx context.Context, data []byte, epoch uint64) (Result, error) {
	if n.election != nil {
		return n.quorumExecute(ctx, data, epoch)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if err := n.available(); err != nil {
		return Result{}, err
	}
	if n.image.Role != rivulet.Primary {
		return Result{}, E(NotPrimary, "group %s is a follower", n.image.Group)
	}
	if epoch != 0 && epoch != n.image.Epoch {
		return Result{}, E(NotPrimary, "coordinator epoch changed")
	}
	if len(data) > n.options.MaxPayload {
		return Result{}, E(Invalid, "payload exceeds maximum")
	}
	if n.image.Commit < n.last() {
		if _, err := n.commit(ctx); err != nil {
			return Result{}, err
		}
	}
	if n.last() == ^uint64(0)-1 || (n.options.MaxLogEntries > 0 && n.last()-n.image.Base >= n.options.MaxLogEntries) {
		return Result{}, E(Unavailable, "retained log limit reached; checkpoint required")
	}
	previous, ok := n.digestAt(n.last())
	if !ok {
		return Result{}, E(InDoubt, "log tail unavailable")
	}
	entry := Entry{LSN: n.last() + 1, Epoch: n.image.Epoch, Previous: previous, Data: bytes.Clone(data)}
	entry.Digest = entryDigest(entry)
	n.appendEntries([]Entry{entry})
	if err := n.persist(); err != nil {
		return Result{}, E(InDoubt, "log persistence: %v", err)
	}
	return n.commit(ctx)
}

// Query is primary-only and observes the configured replication confirmation
// barrier before invoking the application's side-effect-free query method.
func (n *Node) Query(ctx context.Context, query []byte) (Result, error) {
	return n.query(ctx, query, 0)
}

// QueryAtEpoch rejects a stale coordinator under the same lock as the query.
func (n *Node) QueryAtEpoch(ctx context.Context, query []byte, epoch uint64) (Result, error) {
	if epoch == 0 {
		return Result{}, E(Invalid, "epoch required")
	}
	return n.query(ctx, query, epoch)
}

// query runs a primary query after the configured barrier; a nonzero epoch
// fences stale coordinators.
func (n *Node) query(ctx context.Context, query []byte, epoch uint64) (Result, error) {
	if n.election != nil {
		return n.quorumQuery(ctx, query, epoch, 0)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if err := n.available(); err != nil {
		return Result{}, err
	}
	if n.image.Role != rivulet.Primary {
		return Result{}, E(NotPrimary, "not primary")
	}
	if epoch != 0 && epoch != n.image.Epoch {
		return Result{}, E(NotPrimary, "coordinator epoch changed")
	}
	if _, err := n.await(ctx, n.options.AckPolicy, n.options.AckCondition, n.image.Commit); err != nil {
		return Result{}, err
	}
	data, err := n.machine.Query(bytes.Clone(query))
	return Result{Data: bytes.Clone(data)}, err
}

// commit applies the uncommitted prefix through target LSN and publishes it
// after replication confirmation.
func (n *Node) commit(ctx context.Context) (Result, error) {
	target := n.last()
	policy := n.options.AckPolicy
	degraded := false
	// Before publication Applied means received; durable conditions additionally
	// require disk persistence of the appended intent. Applied is checked again
	// after publication, when the commit record has been shipped.
	pre := Condition(Received{})
	if n.options.AckCondition.NeedsDisk() {
		pre = appendedDurable{}
	}
	effective, err := n.await(ctx, policy, pre, target)
	if err != nil {
		return Result{}, err
	}
	degraded = effective.Name() != policy.Name()
	policy = effective
	var result Result
	for n.image.Commit < target {
		entry, err := n.entry(n.image.Commit + 1)
		if err != nil {
			return Result{}, E(InDoubt, "log read: %v", err)
		}
		data, err := applyEntry(n.machine, entry)
		if err != nil {
			n.failed = err
			return Result{}, E(InDoubt, "state machine apply failed: %v", err)
		}
		result.Data = bytes.Clone(data)
		n.image.Commit++
	}
	if err = n.persist(); err != nil {
		return result, E(InDoubt, "local commit persistence: %v", err)
	}
	effective, err = n.await(ctx, policy, n.options.AckCondition, target)
	if err != nil {
		return result, err
	}
	result.Degraded = degraded || effective.Name() != n.options.AckPolicy.Name()
	n.log(slog.LevelDebug, "replication.write_confirmed", "epoch", n.image.Epoch, "lsn", target, "policy", policy.Name(), "condition", n.options.AckCondition.Name(), "degraded", result.Degraded)
	return result, nil
}

// appendedDurable requires the durable cursor to cover the appended, not yet
// committed, tail.
type appendedDurable struct{ Durable }

// Met reports whether the receipt proves the appended prefix is durable.
func (appendedDurable) Met(a Receipt, l uint64) bool { return a.ID != "" && a.Durable >= l }

// await ships until the policy and condition are satisfied at target LSN,
// applying the timeout policy between attempts. It returns the effective
// policy.
func (n *Node) await(ctx context.Context, policy AckPolicy, condition Condition, target uint64) (AckPolicy, error) {
	for {
		if policy.Satisfied(n.options.Members, nil, condition, target) {
			return policy, nil
		}
		attempt, cancel := context.WithTimeout(ctx, n.options.Timeout)
		ok := n.ship(attempt, policy, condition, target)
		cancel()
		if ok {
			return policy, nil
		}
		if ctx.Err() != nil {
			n.log(slog.LevelWarn, "replication.confirmation_cancelled", "epoch", n.image.Epoch, "lsn", target, "policy", policy.Name(), "error", ctx.Err())
			return policy, E(InDoubt, "replication outcome unknown: %v", ctx.Err())
		}
		switch n.options.TimeoutPolicy.Action() {
		case RetryAction:
			if err := pause(ctx); err != nil {
				return policy, E(InDoubt, "%v", err)
			}
		case FallbackAction:
			policy = n.options.TimeoutPolicy.Fallback()
			if policy == nil {
				return policy, E(Invalid, "nil fallback")
			}
			if !n.shipOnce(ctx, policy, condition, target) {
				return policy, E(InDoubt, "fallback replication incomplete")
			}
			return policy, nil
		default:
			n.log(slog.LevelWarn, "replication.confirmation_timeout", "epoch", n.image.Epoch, "lsn", target, "policy", policy.Name(), "condition", condition.Name())
			return policy, E(InDoubt, "required follower confirmation not received")
		}
	}
}

// shipOnce performs a single bounded shipping attempt.
func (n *Node) shipOnce(ctx context.Context, p AckPolicy, c Condition, l uint64) bool {
	attempt, cancel := context.WithTimeout(ctx, n.options.Timeout)
	defer cancel()
	return n.ship(attempt, p, c, l)
}

// Flush ships committed records and pending intents, but never makes an
// undecided local tail committed by itself. Call periodically for async mode.
func (n *Node) Flush(ctx context.Context) error {
	if n.election != nil {
		return n.quorumFlush(ctx)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.available(); err != nil {
		return err
	}
	if n.image.Role != rivulet.Primary {
		return E(NotPrimary, "not primary")
	}
	if len(n.options.Downstream) == 0 {
		return nil
	}
	if !n.ship(ctx, All{}, Received{}, n.last()) {
		return E(Unavailable, "not all replicas caught up")
	}
	return nil
}

// Status reports the node's current identity, role, and positions.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	r := n.receipt()
	status := Status{ID: n.image.ID, Group: n.image.Group, Role: n.image.Role, Epoch: n.image.Epoch, Last: r.Received, Received: r.Received, Durable: r.Durable, Applied: r.Applied, Checkpoint: n.image.Base, Committed: r.Committed, Persistent: persistent(n.options), Available: n.available() == nil, RejoinID: n.image.RejoinID, ControlReady: n.storageAvailable() == nil, ControlRole: n.image.Maintenance.ControlRole, SwitchID: n.image.Maintenance.ID, PendingConfiguration: n.image.PendingConfiguration, ConfigurationID: n.image.ConfigurationID, RetentionID: n.image.RetentionID}
	status.LastLogEpoch, status.LastLogIndex, _, _ = n.lastLogLocked()
	if n.election != nil {
		status.Leader = n.election.leader
		status.VotedFor = n.image.VotedFor
		status.Configuration = n.election.configuration
	}
	return status
}

// Read runs a query after the configured barrier; a follower waits until its
// applied commit reaches minLSN.
func (n *Node) Read(ctx context.Context, query []byte, minLSN uint64) (Result, error) {
	if n.election != nil {
		return n.quorumQuery(ctx, query, 0, minLSN)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if err := n.available(); err != nil {
		return Result{}, err
	}
	if n.image.Role == rivulet.Primary {
		if _, err := n.await(ctx, n.options.AckPolicy, n.options.AckCondition, n.image.Commit); err != nil {
			return Result{}, err
		}
	}
	if n.image.Commit < minLSN {
		return Result{}, E(Unavailable, "replica behind requested LSN")
	}
	data, err := n.machine.Query(bytes.Clone(query))
	return Result{Data: bytes.Clone(data)}, err
}

// ChangeRole is a low-level storage primitive. Running groups reject direct
// assignment of roles; use TransferLeadership for a controlled handoff.
func (n *Node) ChangeRole(epoch uint64, role rivulet.Role, required uint64) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.election != nil {
		return E(Invalid, "consensus roles are controlled by elections")
	}
	if n.image.Role == rivulet.Maintenance {
		return n.changeMaintenanceRole(epoch, role, required)
	}
	return n.changeRole(epoch, role, required)
}

// changeRole validates and persists a role/epoch transition, discarding the
// uncommitted suffix and installing promotion options for new primaries.
func (n *Node) changeRole(epoch uint64, role rivulet.Role, required uint64) error {
	if n.image.PendingConfiguration != "" {
		return E(Conflict, "configuration publication pending")
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	if n.image.Role == rivulet.Recovering {
		return E(Unavailable, "replica quarantined")
	}
	if epoch <= n.image.Epoch || n.image.Commit < required || (role != rivulet.Primary && role != rivulet.Follower) {
		return E(Conflict, "unsafe role transition")
	}
	if role == rivulet.Primary && n.image.Role != rivulet.Primary {
		o := n.options.Promotion
		if o == nil || o.AckPolicy == nil || o.AckCondition == nil {
			return E(Invalid, "promotion replication options required")
		}
		if err := o.AckPolicy.Validate(o.Members); err != nil {
			return err
		}
		if o.AckCondition.NeedsDisk() && !persistent(n.options) {
			return E(Invalid, "promotion requires durable engine")
		}
		n.options.Members = append([]string(nil), o.Members...)
		n.options.Downstream = append([]Peer(nil), o.Downstream...)
		n.options.AckPolicy = o.AckPolicy
		n.options.AckCondition = o.AckCondition
		if o.TimeoutPolicy != nil {
			n.options.TimeoutPolicy = o.TimeoutPolicy
		}
	}
	if n.indexed {
		n.tail = n.image.Commit
		n.image.Entries = nil
		n.clearCache()
	} else {
		n.image.Entries = n.image.Entries[:n.image.Commit-n.image.Base]
	}
	n.image.Epoch = epoch
	n.log(slog.LevelInfo, "replication.role_changed", "epoch", epoch, "role", role, "required_commit", required)
	if n.image.Maintenance.ID != "" {
		n.image.Maintenance.ControlRole = role
		n.image.Role = rivulet.Maintenance
	} else {
		n.image.Role = role
	}
	return n.persist()
}

// Close releases the node's log store; every later operation fails.
func (n *Node) Close() error {
	if n.election != nil {
		n.election.cancel()
		<-n.election.done
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil
	}
	n.closed = true
	n.log(slog.LevelInfo, "replication.node_closed", "epoch", n.image.Epoch, "committed", n.image.Commit)
	if n.options.LogStore != nil {
		return n.options.LogStore.Close()
	}
	return nil
}

var _ rivulet.Target = (*Node)(nil)
