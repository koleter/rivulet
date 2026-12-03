package rivulet

// Role is the cluster-owned role of a member inside a replication group.
// Role/Status are cluster-owned value types. Applications adapt their service
// state here; no replication library or database framework is required.
type Role string

// Roles a member can hold within a replication group.
const (
	Primary     Role = "primary"     // single writable leader of the group
	Follower    Role = "follower"    // replica that acknowledges primary writes
	Recovering  Role = "recovering"  // fenced member resynchronizing before rejoin
	Maintenance Role = "maintenance" // control plane up while business traffic is fenced
)

// Status is the observable state of a Target, such as a replication Node or an
// application-provided service. Controllers verify identity, epoch, role,
// commit position and durability against it before promoting, reconfiguring
// or releasing members.
type Status struct {
	ID, Group string // node ID and replication group
	Role      Role   // current role
	// Epoch is the group epoch the node acts under; Last is the highest
	// received log position; Committed is the highest position treated as
	// committed.
	Epoch, Last, Committed          uint64
	LastLogEpoch, LastLogIndex      uint64 // durable tail, including a checkpoint anchor
	Leader, VotedFor, Configuration string `json:",omitempty"`
	// Received, Durable and Applied are log progress positions reported by
	// replicas; Checkpoint is the position up to which recovery state is
	// durably snapshotted.
	Received, Durable, Applied, Checkpoint uint64
	// Persistent reports whether the node's store survives restarts;
	// Available reports whether the node currently serves traffic.
	Persistent, Available bool
	// RejoinID identifies the rejoin operation in progress, empty when none.
	RejoinID     string
	ControlReady bool // storage healthy; business/ACK may still be quarantined
	ControlRole  Role // actual durable role while in maintenance
	// SwitchID identifies the switch ticket the node is executing.
	SwitchID string
	// PendingConfiguration, ConfigurationID and RetentionID carry staged
	// reconfiguration and retention bookkeeping.
	PendingConfiguration, ConfigurationID, RetentionID string `json:",omitempty"`
}

// StateStore persists opaque state bytes for membership, authority and
// topology components. A store instance is owned by a single writer.
type StateStore interface {
	// Load returns the persisted bytes, or nil when no state exists yet.
	Load() ([]byte, error)
	// Save durably replaces the persisted state.
	Save([]byte) error
	// Persistent reports whether the state survives process restarts.
	Persistent() bool
}

// TargetFuncs adapts plain functions to the Target interface.
type TargetFuncs struct {
	ReadStatus func() Status                    // returns the current Status
	UpdateRole func(uint64, Role, uint64) error // applies a new epoch, role and commit floor
}

// Status returns the current status by calling ReadStatus.
func (t TargetFuncs) Status() Status { return t.ReadStatus() }

// ChangeRole applies a new epoch, role and commit floor via UpdateRole.
func (t TargetFuncs) ChangeRole(e uint64, r Role, c uint64) error { return t.UpdateRole(e, r, c) }
