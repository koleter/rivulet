package rivulet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// SwitchTicket binds maintenance startup/release to one persisted switch.
// It is recovery evidence, not a fencing mechanism or an authorization secret.
type SwitchTicket struct {
	Group, Node, OldPrimary, NewPrimary  string
	PreviousEpoch, Epoch, RequiredCommit uint64
	Role                                 Role
}

// Validate checks the internal consistency of the ticket: unique old and new
// primaries, consecutive epochs, and a role matching the promoted node.
func (t SwitchTicket) Validate() error {
	if t.Group == "" || t.Node == "" || t.OldPrimary == "" || t.NewPrimary == "" || t.OldPrimary == t.NewPrimary || t.Node == t.OldPrimary || t.PreviousEpoch == 0 || t.Epoch == 0 || t.PreviousEpoch+1 != t.Epoch || (t.Role != Primary && t.Role != Follower) || (t.Role == Primary) != (t.Node == t.NewPrimary) {
		return fmt.Errorf("invalid switch ticket")
	}
	return nil
}

// ID returns a stable hash identifying this ticket for status comparison.
func (t SwitchTicket) ID() string {
	b, _ := json.Marshal(t)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// Ticket is available both before publication and from its durable receipt.
// It fails when no switch is pending or the node is fenced (recovering).
func (g GroupInfo) Ticket(node string) (SwitchTicket, error) {
	p := g.Switch
	if p == nil {
		p = g.LastSwitch
	}
	if p == nil || g.Recovering[node] != 0 {
		return SwitchTicket{}, fmt.Errorf("no active switch ticket for member")
	}
	role := Follower
	member := node == g.Primary
	if member {
		role = Primary
	}
	for _, id := range g.Followers {
		member = member || id == node
	}
	if !member {
		return SwitchTicket{}, fmt.Errorf("unknown switch member")
	}
	t := SwitchTicket{Group: g.ID, Node: node, OldPrimary: p.OldPrimary, NewPrimary: p.NewPrimary, PreviousEpoch: p.PreviousEpoch, Epoch: g.Epoch, RequiredCommit: p.RequiredCommit, Role: role}
	return t, t.Validate()
}

// SwitchRecoveryTarget is optional for application-defined Target adapters.
// It releases maintenance state after the switch receipt is published.
type SwitchRecoveryTarget interface {
	Target
	ReleaseSwitch(context.Context, SwitchTicket) error
}

// releaseSwitch frees maintenance state on every non-recovering survivor.
// Nodes already matching the published topology are skipped; the rest must
// implement SwitchRecoveryTarget or the release fails closed.
func releaseSwitch(ctx context.Context, g GroupInfo, targets map[string]Target) error {
	for _, id := range append(append([]string(nil), g.Followers...), g.Primary) {
		if g.Recovering[id] != 0 {
			continue
		}
		n := targets[id]
		if n == nil {
			return fmt.Errorf("missing release target %s", id)
		}
		s := n.Status()
		role := Follower
		if id == g.Primary {
			role = Primary
		}
		if s.Available && s.ID == id && s.Group == g.ID && s.Epoch == g.Epoch && s.Role == role && (!g.RequireDurable || s.Persistent) {
			continue
		}
		t, err := g.Ticket(id)
		if err != nil {
			return err
		}
		r, ok := n.(SwitchRecoveryTarget)
		if !ok {
			return fmt.Errorf("target %s requires switch recovery adapter", id)
		}
		if err = r.ReleaseSwitch(ctx, t); err != nil {
			return err
		}
	}
	return nil
}
