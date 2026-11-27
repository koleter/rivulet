package cluster

// Role/Status are cluster-owned value types. Applications adapt their service
// state here; no replication library or database framework is required.
type Role string

const (
	Primary     Role = "primary"
	Follower    Role = "follower"
	Recovering  Role = "recovering"
	Maintenance Role = "maintenance"
)

type Status struct {
	ID, Group                                          string
	Role                                               Role
	Epoch, Last, Committed                             uint64
	Received, Durable, Applied, Checkpoint             uint64
	Persistent, Available                              bool
	RejoinID                                           string
	ControlReady                                       bool // storage healthy; business/ACK may still be quarantined
	ControlRole                                        Role // actual durable role while in maintenance
	SwitchID                                           string
	PendingConfiguration, ConfigurationID, RetentionID string `json:",omitempty"`
}
type StateStore interface {
	Load() ([]byte, error)
	Save([]byte) error
	Persistent() bool
}
type TargetFuncs struct {
	ReadStatus func() Status
	UpdateRole func(uint64, Role, uint64) error
}

func (t TargetFuncs) Status() Status                              { return t.ReadStatus() }
func (t TargetFuncs) ChangeRole(e uint64, r Role, c uint64) error { return t.UpdateRole(e, r, c) }
