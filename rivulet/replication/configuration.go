package replication

import (
	"context"
	"fmt"

	"github.com/koleter/rivulet"
)

// ConfigurationReplica is an optional administration extension. All methods
// require the controller's durable placement intent; transport adapters verify
// that intent before exposing the low-level replica operations.
type ConfigurationReplica interface {
	ProtectLog(context.Context, string, uint64) error
	ReleaseLog(context.Context, string) error
	FreezeConfiguration(context.Context, string, uint64) (RecoveryAnchor, error)
	RecoveryPosition(context.Context) (RecoveryAnchor, error)
	ExportCommittedDelta(context.Context, RecoveryAnchor, int, int) (Frame, error)
	SyncConfiguration(context.Context, string, Frame) ([]Receipt, error)
	Configure(context.Context, rivulet.ConfigurationTicket, *PrimaryOptions) error
	ReleaseConfiguration(context.Context, rivulet.ConfigurationTicket) error
}

// configurationDigest fingerprints a configuration ticket so retries and
// stored state can be compared durably.
func configurationDigest(t rivulet.ConfigurationTicket) string {
	return digest(struct {
		Plan   rivulet.PlacementPlan
		Before rivulet.GroupInfo
		Node   string
		Cut    uint64
	}{t.Operation.Plan, t.Operation.Before, t.Node, t.Operation.RequiredCommit})
}

// recoveryPosition builds this node's current recovery anchor. The caller
// must hold n.mu.
func (n *Node) recoveryPosition() RecoveryAnchor {
	d, _ := n.digestAt(n.image.Commit)
	return RecoveryAnchor{Node: n.image.ID, Group: n.image.Group, Epoch: n.image.Epoch, Committed: n.image.Commit, Digest: d, Operation: n.image.PendingConfiguration}
}

// RecoveryPosition reports this node's durable committed boundary as a
// recovery anchor.
func (n *Node) RecoveryPosition(ctx context.Context) (RecoveryAnchor, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return RecoveryAnchor{}, err
	}
	if err := n.storageAvailable(); err != nil {
		return RecoveryAnchor{}, err
	}
	return n.recoveryPosition(), nil
}

// ProtectLog pins the retained log under a configuration operation so a
// fenced recovery can still read the required committed prefix.
func (n *Node) ProtectLog(ctx context.Context, id string, epoch uint64) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.election != nil {
		return E(Invalid, "manual placement is disabled for consensus groups")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	if id == "" || n.image.Role != rivulet.Primary || n.image.Epoch != epoch || (n.image.RetentionID != "" && n.image.RetentionID != id) {
		return E(Conflict, "invalid log retention operation")
	}
	if n.image.RetentionID == id {
		return nil
	}
	n.image.RetentionID = id
	n.image.RetentionFloor = n.image.Commit
	return n.persist()
}

// ReleaseLog removes the log retention pin established by ProtectLog.
func (n *Node) ReleaseLog(ctx context.Context, id string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	if id == "" || (n.image.RetentionID != "" && n.image.RetentionID != id) {
		return E(Conflict, "log retention operation differs")
	}
	n.image.RetentionID = ""
	n.image.RetentionFloor = 0
	return n.persist()
}

// FreezeConfiguration discards the uncommitted suffix, records the pending
// configuration operation, and returns the frozen recovery anchor.
func (n *Node) FreezeConfiguration(ctx context.Context, id string, epoch uint64) (RecoveryAnchor, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.election != nil {
		return RecoveryAnchor{}, E(Invalid, "consensus membership is fixed")
	}
	if err := ctx.Err(); err != nil {
		return RecoveryAnchor{}, err
	}
	if err := n.storageAvailable(); err != nil {
		return RecoveryAnchor{}, err
	}
	if id == "" || len(id) > 128 || epoch != n.image.Epoch || n.image.Maintenance.ID != "" || (n.image.PendingConfiguration != "" && n.image.PendingConfiguration != id) {
		return RecoveryAnchor{}, E(Conflict, "configuration freeze authority differs")
	}
	// The committed prefix is immutable. Discard only an uncommitted suffix;
	// no application command from that suffix has been acknowledged/applied.
	if n.indexed {
		n.tail = n.image.Commit
		n.image.Entries = nil
		n.clearCache()
	} else {
		n.image.Entries = n.image.Entries[:n.image.Commit-n.image.Base]
	}
	n.image.PendingConfiguration = id
	if err := n.persist(); err != nil {
		return RecoveryAnchor{}, err
	}
	return n.recoveryPosition(), nil
}

// ExportCommittedDelta returns up to limit entries (and at most maxBytes of
// payload) committed after the anchor's position, for configuration
// synchronization.
func (n *Node) ExportCommittedDelta(ctx context.Context, a RecoveryAnchor, limit, maxBytes int) (Frame, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	var frame Frame
	if err := ctx.Err(); err != nil {
		return frame, err
	}
	if err := n.storageAvailable(); err != nil {
		return frame, err
	}
	if n.image.Role != rivulet.Primary || a.Group != n.image.Group || a.Epoch != n.image.Epoch || a.Operation == "" || a.Operation != n.image.RetentionID || a.Committed > n.image.Commit {
		return frame, E(Conflict, "invalid committed delta authority")
	}
	d, ok := n.digestAt(a.Committed)
	if !ok {
		return frame, ErrCompacted
	}
	if d != a.Digest {
		return frame, E(Conflict, "committed delta prefix differs")
	}
	if limit <= 0 || limit > 128 {
		limit = 128
	}
	if maxBytes <= 0 || maxBytes > 4<<20 {
		maxBytes = 1 << 20
	}
	frame = Frame{Group: n.image.Group, Epoch: n.image.Epoch, PreviousIndex: a.Committed, PreviousDigest: a.Digest, Commit: a.Committed}
	size := 0
	for index := a.Committed + 1; index <= n.image.Commit && len(frame.Entries) < limit; index++ {
		entry, err := n.entry(index)
		if err != nil {
			return Frame{}, err
		}
		if len(frame.Entries) > 0 && size+entrySize(entry) > maxBytes {
			break
		}
		frame.Entries = append(frame.Entries, entry)
		size += entrySize(entry)
		frame.Commit = index
	}
	return frame, nil
}

// SyncConfiguration applies one configuration-synchronization frame on this
// quarantined node during the pending configuration operation.
func (n *Node) SyncConfiguration(ctx context.Context, id string, frame Frame) ([]Receipt, error) {
	return n.syncFrame(ctx, frame, id)
}

// Configure installs a published configuration ticket, advancing the epoch
// and role; promotion carries the new replication settings for primaries.
func (n *Node) Configure(ctx context.Context, t rivulet.ConfigurationTicket, promotion *PrimaryOptions) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	op := t.Operation
	p := op.Plan
	if t.Node != n.image.ID || p.Group != n.image.Group || p.ExpectedEpoch == ^uint64(0) || rivulet.PlacementStageNumber(op.Stage) < rivulet.PlacementStageNumber(rivulet.PlacementCutover) || n.image.PendingConfiguration != t.ID() || (t.Role() != rivulet.Recovering && n.image.Commit != op.RequiredCommit) || n.image.Commit > op.RequiredCommit {
		return E(Conflict, "configuration ticket/cut differs")
	}
	digest := configurationDigest(t)
	if n.image.Epoch == p.ExpectedEpoch+1 {
		if n.image.ConfigurationID == t.ID() && n.image.ConfigurationDigest == digest && n.image.Role == t.Role() {
			return nil
		}
		return E(Conflict, "configuration retry differs")
	}
	if n.image.Epoch != p.ExpectedEpoch {
		return E(Conflict, "stale configuration epoch")
	}
	if err := p.Policy.Validate(p.Followers); err != nil {
		return err
	}
	if p.Policy.Condition == "durable" && !persistent(n.options) {
		return E(Invalid, "configuration requires durable replica")
	}
	if promotion == nil || promotion.AckPolicy == nil || promotion.AckCondition == nil {
		return E(Invalid, "configuration peer/policy options required")
	}
	if err := promotion.AckPolicy.Validate(promotion.Members); err != nil {
		return err
	}
	n.options.Promotion = promotion
	n.options.Members = nil
	n.options.Downstream = nil
	n.options.AckPolicy = Count(0)
	n.options.AckCondition = Received{}
	if t.Role() == rivulet.Primary {
		n.options.Members = append([]string(nil), promotion.Members...)
		n.options.Downstream = append([]Peer(nil), promotion.Downstream...)
		n.options.AckPolicy = promotion.AckPolicy
		n.options.AckCondition = promotion.AckCondition
		if promotion.TimeoutPolicy != nil {
			n.options.TimeoutPolicy = promotion.TimeoutPolicy
		}
	}
	n.image.Epoch = p.ExpectedEpoch + 1
	n.image.Role = t.Role()
	n.image.ConfigurationID = t.ID()
	n.image.ConfigurationDigest = digest
	n.image.Maintenance = MaintenanceState{}
	if t.Role() == rivulet.Recovering {
		n.image.RejoinID = "removed:" + p.ID
		n.image.RejoinCommit = 0
		n.image.RejoinDigest = ""
	}
	return n.persist()
}

// ReleaseConfiguration clears a published configuration ticket and any
// retention pin it still owns.
func (n *Node) ReleaseConfiguration(ctx context.Context, t rivulet.ConfigurationTicket) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	if !t.Published || t.Node != n.image.ID || t.Operation.Plan.Group != n.image.Group || n.image.ConfigurationID != t.ID() || n.image.ConfigurationDigest != configurationDigest(t) || n.image.Epoch != t.Operation.Plan.ExpectedEpoch+1 || n.image.Role != t.Role() || (n.image.PendingConfiguration != "" && n.image.PendingConfiguration != t.ID()) {
		return E(Conflict, "configuration publication proof differs")
	}
	n.image.PendingConfiguration = ""
	if n.image.RetentionID == t.ID() {
		n.image.RetentionID = ""
		n.image.RetentionFloor = 0
	}
	return n.persist()
}

// restoreConfiguration validates the startup configuration ticket against
// recovered state; loaded reports whether durable local state was found.
func (n *Node) restoreConfiguration(loaded bool) error {
	t := *n.options.Configuration
	op := t.Operation
	p := op.Plan
	if p.ID == "" || p.Group != n.image.Group || t.Node != n.image.ID || p.ExpectedEpoch == 0 || p.ExpectedEpoch == ^uint64(0) || (n.image.Epoch != p.ExpectedEpoch && n.image.Epoch != p.ExpectedEpoch+1) {
		return fmt.Errorf("invalid configuration startup ticket")
	}
	if !loaded && rivulet.Contains(op.OldMembers(), n.image.ID) {
		return fmt.Errorf("configuration startup requires original replica recovery evidence")
	}
	if n.image.Epoch == p.ExpectedEpoch {
		role := rivulet.Follower
		if n.image.ID == op.Before.Primary {
			role = rivulet.Primary
		}
		if !rivulet.Contains(op.OldMembers(), n.image.ID) {
			role = rivulet.Recovering
		}
		if n.image.Role != role || (role == rivulet.Recovering && n.image.RejoinID != p.OperationID()) {
			return fmt.Errorf("configuration old role differs")
		}
	} else if n.image.ConfigurationID != t.ID() || n.image.ConfigurationDigest != configurationDigest(t) || n.image.Role != t.Role() {
		return fmt.Errorf("configuration applied state differs")
	}
	if n.image.PendingConfiguration != "" && n.image.PendingConfiguration != t.ID() {
		return fmt.Errorf("another configuration is pending")
	}
	if t.Published {
		if n.image.Epoch != p.ExpectedEpoch+1 || n.image.ConfigurationID != t.ID() {
			return fmt.Errorf("published configuration is not installed")
		}
		n.image.PendingConfiguration = ""
		if n.image.RetentionID == t.ID() {
			n.image.RetentionID = ""
			n.image.RetentionFloor = 0
		}
	} else {
		n.image.PendingConfiguration = t.ID()
	}
	return nil
}
