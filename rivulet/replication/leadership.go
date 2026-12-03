package replication

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/koleter/rivulet"
)

// LeadershipTransfer binds an immediate election to a committed handoff intent
// from the previous leader. It cannot force a stale candidate or a minority to win.
type LeadershipTransfer struct {
	Group, Configuration, Leader, Target string
	Epoch, Index                         uint64
	Digest                               string
}

func (n *Node) transferVoteAllowedLocked(r VoteRequest) bool {
	return r.TransferIndex > 0 && r.TransferIndex == n.image.TransferIndex && r.TransferDigest == n.image.TransferDigest && r.Candidate == n.image.TransferTarget && n.image.TransferEpoch == n.image.Epoch && r.Epoch == n.image.TransferEpoch+1
}
func (n *Node) validateLeadershipTransferLocked(r LeadershipTransfer) error {
	if err := n.consensusAvailableLocked(r.Group, r.Configuration, r.Leader); err != nil {
		return err
	}
	if r.Target != n.options.ID || r.Leader == r.Target || r.Epoch != n.image.Epoch || n.election.leader != r.Leader || r.Index == 0 || r.Index != n.image.TransferIndex || r.Epoch != n.image.TransferEpoch || r.Digest != n.image.TransferDigest || n.image.TransferTarget != r.Target || n.image.Commit < r.Index {
		return E(Conflict, "leadership transfer does not match committed authority")
	}
	return nil
}

// TransferLeadership drains new local proposals, commits an intent, catches up
// the selected member, and asks it to win the next election. Automatic failure
// detection stays active throughout; no caller can directly assign a new role.
func (n *Node) TransferLeadership(ctx context.Context, target string) (outErr error) {
	if n.election == nil {
		return E(Unavailable, "replica runtime is not attached")
	}
	stage := "proposal_drain"
	epoch := uint64(0)
	n.log(slog.LevelInfo, "leadership.transfer_requested", "target", target)
	defer func() {
		if outErr != nil {
			n.log(slog.LevelWarn, "leadership.transfer_failed", "target", target, "epoch", epoch, "stage", stage, "error", outErr)
		}
	}()
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*n.election.cfg.ElectionTimeout)
		defer cancel()
	}
	if err := n.election.operations.Lock(ctx); err != nil {
		return err
	}
	defer n.election.operations.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	n.mu.Lock()
	if err := n.available(); err != nil {
		n.mu.Unlock()
		return err
	}
	if n.image.Role != rivulet.Primary {
		leader := n.election.leader
		n.mu.Unlock()
		return E(NotPrimary, "leadership transfer requires primary; leader=%s", leader)
	}
	if !rivulet.Contains(n.election.cfg.Voters, target) {
		n.mu.Unlock()
		return E(Invalid, "transfer target is not a voting member")
	}
	epoch = n.image.Epoch
	stage = "validation"
	if target == n.options.ID {
		n.mu.Unlock()
		return n.waitLeadershipReady(ctx, epoch)
	}
	if !n.allowedDestination(target) {
		n.mu.Unlock()
		return E(Invalid, "transfer target is excluded from replication destinations")
	}
	n.election.transferring = true
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		n.election.transferring = false
		n.mu.Unlock()

	}()
	stage = "intent_commit"
	n.log(slog.LevelInfo, "leadership.transfer_started", "target", target, "epoch", epoch)
	if err := n.waitLeadershipReady(ctx, epoch); err != nil {
		return err
	}
	n.mu.Lock()
	if n.image.Role != rivulet.Primary || n.image.Epoch != epoch {
		n.mu.Unlock()
		return E(NotPrimary, "leader changed before transfer intent")
	}
	if n.last() >= ^uint64(0)-1 {
		n.mu.Unlock()
		return E(Unavailable, "log exhausted")
	}
	previous, ok := n.digestAt(n.last())
	if !ok {
		n.mu.Unlock()
		return E(InDoubt, "log tail unavailable")
	}
	intent := Entry{LSN: n.last() + 1, Epoch: epoch, Previous: previous, Noop: true, TransferTarget: target}
	intent.Digest = entryDigest(intent)
	n.appendEntries([]Entry{intent})
	if err := n.persist(); err != nil {
		n.mu.Unlock()
		return E(InDoubt, "transfer intent persistence: %v", err)
	}
	n.election.match[n.options.ID] = n.persisted
	request := LeadershipTransfer{Group: n.options.Group, Configuration: n.election.configuration, Leader: n.options.ID, Target: target, Epoch: epoch, Index: intent.LSN, Digest: intent.Digest}
	n.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return E(InDoubt, "transfer intent outcome unknown: %v", err)
		}
		if _, err := n.replicateRound(ctx); err != nil {
			return err
		}
		n.mu.Lock()
		if n.image.Role != rivulet.Primary || n.image.Epoch != epoch {
			n.mu.Unlock()
			return E(InDoubt, "leadership changed during transfer preparation")
		}
		committed := 1
		for _, id := range n.election.cfg.Voters {
			if id != n.options.ID && n.election.committed[id] >= intent.LSN {
				committed++
			}
		}
		ready := n.image.Commit >= intent.LSN && n.election.committed[target] >= intent.LSN && committed >= len(n.election.cfg.Voters)/2+1
		n.mu.Unlock()
		if ready {
			break
		}
		if err := n.waitElectionPoll(ctx); err != nil {
			return E(InDoubt, "transfer preparation interrupted: %v", err)
		}
	}
	stage = "target_election"
	n.log(slog.LevelInfo, "leadership.transfer_target_ready", "target", target, "epoch", epoch, "intent", intent.LSN)
	if err := n.election.cfg.Peers[target].RequestLeadership(ctx, request); err != nil {
		return E(InDoubt, "leadership transfer outcome unknown: %v", err)
	}
	stage = "leader_confirmation"
	probe, err := n.election.cfg.Peers[target].ProbeElection(ctx)
	if err != nil {
		return E(InDoubt, "new primary confirmation failed: %v", err)
	}
	if probe.Node != target || probe.Configuration != request.Configuration || probe.Leader != target || probe.Epoch <= epoch {
		return E(InDoubt, "target has not confirmed leadership")
	}
	n.mu.Lock()
	if probe.Epoch >= n.image.Epoch {
		err = n.stepDownLocked(probe.Epoch, target)
	}
	n.mu.Unlock()
	if err != nil {
		return err
	}
	n.log(slog.LevelInfo, "leadership.transfer_completed", "previous_epoch", epoch, "epoch", probe.Epoch, "target", target)
	return nil
}

// RequestLeadership is an internal peer RPC. A candidate may start immediately
// only after a matching intent has been committed locally; voters independently
// verify that proof before bypassing their healthy-leader pre-vote delay.
func (n *Node) RequestLeadership(ctx context.Context, r LeadershipTransfer) error {
	n.mu.Lock()
	if n.election == nil {
		n.mu.Unlock()
		return E(Unavailable, "replica runtime is not attached")
	}
	if n.image.Role == rivulet.Primary && n.image.Epoch > r.Epoch && n.image.TransferIndex == r.Index && n.image.TransferDigest == r.Digest && n.image.TransferTarget == n.options.ID && r.Target == n.options.ID && r.Configuration == n.election.configuration && r.Group == n.options.Group {
		epoch := n.image.Epoch
		n.mu.Unlock()
		return n.waitLeadershipReady(ctx, epoch)
	}
	if err := ctx.Err(); err != nil {
		n.mu.Unlock()
		return err
	}
	if err := n.validateLeadershipTransferLocked(r); err != nil {
		n.mu.Unlock()
		return err
	}
	n.mu.Unlock()
	n.campaignWithTransfer(&r)
	n.mu.Lock()
	epoch := n.image.Epoch
	primary := n.image.Role == rivulet.Primary && n.election.leader == n.options.ID && epoch > r.Epoch
	n.mu.Unlock()
	if !primary {
		return E(Unavailable, "target did not win the transfer election")
	}
	return n.waitLeadershipReady(ctx, epoch)
}

func (n *Node) waitLeadershipReady(ctx context.Context, epoch uint64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		votes, err := n.replicateRound(ctx)
		if err != nil {
			return err
		}
		n.mu.Lock()
		same := n.image.Role == rivulet.Primary && n.image.Epoch == epoch
		ready := same && n.election.barrier > 0 && n.image.Commit >= n.election.barrier && votes >= len(n.election.cfg.Voters)/2+1
		n.mu.Unlock()
		if !same {
			return E(NotPrimary, "leader changed during confirmation")
		}
		if ready {
			return nil
		}
		if err = n.waitElectionPoll(ctx); err != nil {
			return err
		}
	}
}
func (n *Node) waitElectionPoll(ctx context.Context) error {
	timer := time.NewTimer(n.election.cfg.HeartbeatInterval / 4)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-n.election.ctx.Done():
		return E(Unavailable, "node stopped")
	case <-timer.C:
		return nil
	}
}

// operationGate lets a timed-out controller stop waiting for an in-flight
// proposal instead of blocking indefinitely on a process-local mutex.
type operationGate struct {
	once  sync.Once
	token chan struct{}
}

func (g *operationGate) Lock(ctx context.Context) error {
	g.once.Do(func() { g.token = make(chan struct{}, 1) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case g.token <- struct{}{}:
		return nil
	}
}
func (g *operationGate) Unlock() { <-g.token }
