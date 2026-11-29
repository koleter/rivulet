package replication

import (
	"context"
	"encoding/json"
	"github.com/koleter/rivulet"
)

// RecoveryAnchor proves a node's committed position within a rejoin or
// recovery operation.
type RecoveryAnchor struct {
	Node, Group, Operation string
	Epoch, Committed       uint64
	Digest                 string
}

// RejoinAnchor reports this recovering node's committed boundary for its
// rejoin operation.
func (n *Node) RejoinAnchor(ctx context.Context) (RecoveryAnchor, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return RecoveryAnchor{}, err
	}
	if err := n.storageAvailable(); err != nil {
		return RecoveryAnchor{}, err
	}
	if n.image.Role != rivulet.Recovering && !(n.image.Role == rivulet.Follower && n.image.RejoinID != "") {
		return RecoveryAnchor{}, E(Invalid, "node is not part of a rejoin")
	}
	d, ok := n.digestAt(n.persistedMeta.Commit)
	if !ok {
		return RecoveryAnchor{}, E(Conflict, "committed anchor unavailable")
	}
	return RecoveryAnchor{Node: n.image.ID, Group: n.image.Group, Operation: n.image.RejoinID, Epoch: n.image.Epoch, Committed: n.persistedMeta.Commit, Digest: d}, nil
}

// RecoverySnapshot can serve a fenced recovery even when ordinary writes are
// blocked waiting for the returning replica. It does NOT lower the ACK policy.
func (n *Node) RecoverySnapshot(ctx context.Context, a RecoveryAnchor) ([]byte, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := n.available(); err != nil {
		return nil, err
	}
	if n.image.Role != rivulet.Primary || a.Group != n.image.Group || a.Epoch != n.image.Epoch || a.Node == n.image.ID || a.Operation == "" || a.Committed > n.persistedMeta.Commit {
		return nil, E(Conflict, "unsafe recovery source or boundary")
	}
	d, ok := n.digestAt(a.Committed)
	if !ok || d != a.Digest {
		return nil, E(Conflict, "cannot prove target committed prefix; refusing overwrite")
	}
	copy, err := n.materialize()
	if err != nil {
		return nil, err
	}
	state, err := n.machine.Snapshot()
	if err != nil {
		return nil, err
	}
	copy.State = state
	return json.Marshal(copy)
}

// InstallRejoin receives and installs a recovery snapshot on this
// quarantined node, verifying the anchor and source.
func (n *Node) InstallRejoin(ctx context.Context, a RecoveryAnchor, source string, b []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	if n.image.Role != rivulet.Recovering || a.Node != n.image.ID || a.Group != n.image.Group || a.Operation != n.image.RejoinID || a.Epoch != n.image.Epoch || a.Committed != n.persistedMeta.Commit {
		return E(Conflict, "rejoin anchor changed")
	}
	if d, ok := n.digestAt(a.Committed); !ok || d != a.Digest {
		return E(Conflict, "local committed anchor changed")
	}
	var image diskImage
	if err := json.Unmarshal(b, &image); err != nil {
		return err
	}
	if image.ID != source || source == n.image.ID || image.Role != rivulet.Primary {
		return E(Conflict, "unexpected rejoin source")
	}
	return n.installImage(ctx, b, true)
}

// ActivateRejoin returns a recovering node to follower service once its
// committed prefix proof is verified.
func (n *Node) ActivateRejoin(ctx context.Context, operation string, epoch, required uint64, digest string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.storageAvailable(); err != nil {
		return err
	}
	if operation == "" || n.image.RejoinID != operation || n.image.Epoch != epoch || (n.image.Role != rivulet.Recovering && n.image.Role != rivulet.Follower) || n.persistedMeta.Commit < required {
		return E(Conflict, "invalid rejoin activation")
	}
	if n.image.Role == rivulet.Follower {
		if n.image.RejoinCommit == required && n.image.RejoinDigest == digest {
			return nil
		}
		return E(Conflict, "activation proof does not match completed operation")
	}
	if d, ok := n.digestAt(required); !ok || d != digest {
		return E(Conflict, "rejoin activation lacks committed prefix proof")
	}
	n.image.Role = rivulet.Follower
	n.image.RejoinCommit = required
	n.image.RejoinDigest = digest
	return n.persist()
}
