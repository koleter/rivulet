package replication

import (
	"context"
	"fmt"
	"github.com/koleter/rivulet"
)

// MaintenanceState survives process death. Role remains Maintenance until the
// published switch is explicitly released, so a restart cannot enable traffic.
type MaintenanceState struct {
	ID                                   string
	Role, ControlRole                    rivulet.Role
	Epoch, PreviousEpoch, RequiredCommit uint64
}

// maintenanceState builds the durable evidence of a switch ticket; role is the
// node's resulting role after the switch completes.
func maintenanceState(t rivulet.SwitchTicket, role rivulet.Role) MaintenanceState {
	return MaintenanceState{ID: t.ID(), Role: t.Role, ControlRole: role, Epoch: t.Epoch, PreviousEpoch: t.PreviousEpoch, RequiredCommit: t.RequiredCommit}
}

// validateMaintenance checks the maintenance proof embedded in metadata.
func validateMaintenance(m LogMetadata) error {
	s := m.Maintenance
	if m.Role != rivulet.Maintenance {
		if s != (MaintenanceState{}) {
			return fmt.Errorf("maintenance proof on active replica")
		}
		return nil
	}
	if s.ID == "" || s.PreviousEpoch == 0 || s.Epoch == 0 || s.PreviousEpoch+1 != s.Epoch || (s.Role != rivulet.Primary && s.Role != rivulet.Follower) || !((m.Epoch == s.PreviousEpoch && s.ControlRole == rivulet.Follower) || (m.Epoch == s.Epoch && s.ControlRole == s.Role)) || (s.Role == rivulet.Primary && m.Commit < s.RequiredCommit) {
		return fmt.Errorf("invalid maintenance evidence")
	}
	return nil
}

// restoreMaintenance resumes or verifies a persisted switch at startup;
// loaded reports whether durable local state was found.
func (n *Node) restoreMaintenance(loaded bool) error {
	t := *n.options.SwitchRecovery
	if !loaded {
		return fmt.Errorf("switch recovery needs existing local recovery evidence")
	}
	i := &n.image
	if i.Role == rivulet.Maintenance {
		if i.Maintenance != maintenanceState(t, i.Maintenance.ControlRole) {
			return fmt.Errorf("stored maintenance ticket mismatch")
		}
		if n.options.Role != rivulet.Maintenance && (i.Epoch != t.Epoch || i.Maintenance.ControlRole != t.Role) {
			return fmt.Errorf("unpublished role transition")
		}
		return nil
	}
	if n.options.Role != rivulet.Maintenance {
		if i.Role != t.Role || i.Epoch != t.Epoch {
			return fmt.Errorf("completed switch role mismatch")
		}
		return nil
	}
	if !((i.Epoch == t.PreviousEpoch && i.Role == rivulet.Follower) || (i.Epoch == t.Epoch && i.Role == t.Role)) {
		return fmt.Errorf("local role cannot resume switch")
	}
	i.Maintenance = maintenanceState(t, i.Role)
	i.Role = rivulet.Maintenance
	return validateMaintenance(i.metadata())
}

// changeMaintenanceRole completes a role transition while the node remains
// quarantined under its switch ticket.
func (n *Node) changeMaintenanceRole(epoch uint64, role rivulet.Role, required uint64) error {
	if err := n.storageAvailable(); err != nil {
		return err
	}
	s := n.image.Maintenance
	want := uint64(0)
	if role == rivulet.Primary {
		want = s.RequiredCommit
	}
	if epoch != s.Epoch || role != s.Role || required != want {
		return E(Conflict, "role change does not match switch ticket")
	}
	if n.image.Epoch == epoch && s.ControlRole == role {
		return nil
	}
	// changeRole persists the new epoch. Preserve the maintenance role in the
	// same write; no intermediate active role may reach stable storage.
	return n.changeRole(epoch, role, required)
}

// ReleaseSwitch requires the caller to verify the durable publication receipt.
// Framework's RPC adapter performs that check against its topology provider.
func (n *Node) ReleaseSwitch(ctx context.Context, t rivulet.SwitchTicket) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := t.Validate(); err != nil {
		return err
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	if t.Node != n.image.ID || t.Group != n.image.Group || n.image.Epoch != t.Epoch {
		return E(Conflict, "switch release identity/epoch mismatch")
	}
	if t.Role == rivulet.Primary && n.image.Commit < t.RequiredCommit {
		return E(Conflict, "switch release commit proof is insufficient")
	}
	if n.image.Role == t.Role && n.image.Maintenance == (MaintenanceState{}) {
		return nil
	}
	if n.image.Role != rivulet.Maintenance || n.image.Maintenance != maintenanceState(t, t.Role) || (t.Role == rivulet.Primary && n.image.Commit < t.RequiredCommit) {
		return E(Conflict, "switch role not durably completed")
	}
	n.image.Role = t.Role
	n.image.Maintenance = MaintenanceState{}
	return n.persist()
}
