package replication

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/koleter/rivulet"
)

const maxConsensusEntries = 4096
const maxConsensusBatchBytes = 32 << 20

// ElectionOptions tunes automatic election scheduling. Its zero value is ready
// to use. Membership changes require a new group;
// ordinary ChangeRole and recovery administration cannot bypass this protocol.
// Peers and RPC implementations must be authenticated/trusted cluster members.
// A priority influences scheduling only; it never overrides log eligibility.
type ElectionOptions struct {
	Priority                                                          int
	HeartbeatInterval, ElectionTimeout, RankDelay, Jitter, RPCTimeout time.Duration
	ReplicaSources                                                    bool // fetch leader-authorized log bytes from caught-up followers
}

// ConsensusPeer separates election/control messages from ordinary replication.
// Implementations must honor context cancellation and serve only local log data
// in FetchEntries, without recursively fetching from another source.
type ConsensusPeer interface {
	ProbeElection(context.Context) (ElectionProbe, error)
	RequestVote(context.Context, VoteRequest) (VoteReply, error)
	AppendEntries(context.Context, AppendRequest) (AppendReply, error)
	FetchEntries(context.Context, FetchRequest) ([]Entry, error)
	InstallConsensusSnapshot(context.Context, ConsensusSnapshot) (AppendReply, error)
	RequestLeadership(context.Context, LeadershipTransfer) error
}

// ConsensusSnapshotStreamer keeps snapshot bytes outside the JSON frame.
// Implementations still enforce stream budgets and preserve snapshot checksums.
type ConsensusSnapshotStreamer interface {
	InstallConsensusSnapshotStream(context.Context, ConsensusSnapshot, io.Reader) (AppendReply, error)
}

type ElectionProbe struct {
	Node, Group, Configuration, Leader string
	Epoch, LastLogEpoch, LastLogIndex  uint64
	Priority                           int
}
type VoteRequest struct {
	Group, Configuration, Candidate   string
	Epoch, LastLogEpoch, LastLogIndex uint64
	LastDigest                        string
	TransferIndex                     uint64 `json:",omitempty"`
	TransferDigest                    string `json:",omitempty"`
	PreVote                           bool
}
type VoteReply struct {
	Node, Configuration               string
	Epoch, LastLogEpoch, LastLogIndex uint64
	Granted                           bool
}

// LogReference binds fetched bytes to a particular entry authorized by the
// current leader. A peer's own claimed commit position is never authority.
type LogReference struct {
	Index, Epoch uint64
	Digest       string
}
type AppendRequest struct {
	Group, Configuration, Leader                string
	Epoch, PreviousIndex, PreviousEpoch, Commit uint64
	PreviousDigest                              string
	Entries                                     []Entry
	References                                  []LogReference
	Sources                                     []string
}
type AppendReply struct {
	Node, Configuration                                 string
	Epoch, LastLogEpoch, LastLogIndex, Match, Committed uint64
	Success                                             bool
}
type FetchRequest struct {
	Group, Configuration string
	First, End           uint64 // [First, End), bounded by protocol limits
}
type ConsensusSnapshot struct {
	Group, Configuration, Leader string
	Epoch                        uint64
	Checkpoint                   Checkpoint
}

type electionConfig struct {
	ElectionOptions
	Voters  []string
	Peers   map[string]ConsensusPeer
	Targets []string
}

type electionState struct {
	cfg           electionConfig
	configuration string
	ctx           context.Context
	cancel        context.CancelFunc
	done          chan struct{}
	operations    operationGate
	campaigns     sync.Mutex
	replication   sync.Mutex
	// Everything below is protected by Node.mu.
	leader                 string
	candidate              bool
	contact                time.Time
	jitter                 time.Duration
	lastQuorum             time.Time
	observed               map[string]ElectionProbe
	next, match, committed map[string]uint64
	barrier                uint64
	resultIndex            uint64
	result                 []byte
	source                 string
	transferring           bool
}

func readCheckpointBytes(r io.Reader, c Checkpoint) ([]byte, error) {
	if c.Size <= 0 || c.Size == int64(^uint64(0)>>1) {
		return nil, E(Invalid, "invalid streamed checkpoint size")
	}
	b, err := io.ReadAll(io.LimitReader(r, c.Size+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) != c.Size || StateChecksum(b) != c.Checksum {
		return nil, ErrCorruptLog
	}
	return b, nil
}

func (n *Node) log(level slog.Level, event string, args ...any) {
	logger := n.options.Logger
	if logger == nil {
		logger = slog.Default()
	}
	fields := make([]any, 0, len(args)+4)
	fields = append(fields, "node", n.options.ID, "group", n.options.Group)
	fields = append(fields, args...)
	logger.Log(context.Background(), level, event, fields...)
}

func configurationID(group string, voters []string) string {
	ids := append([]string(nil), voters...)
	sort.Strings(ids)
	return digest(struct {
		Group  string
		Voters []string
	}{group, ids})
}

func prepareElectionOptions(o *Options) error {
	if o.BatchEntries > maxConsensusEntries || o.BatchBytes > maxConsensusBatchBytes || o.MaxPayload > maxConsensusBatchBytes {
		return fmt.Errorf("consensus batches are limited to 4096 entries and 32 MiB of payload")
	}
	if len(o.Downstream) > 0 || len(o.Members) > 0 || o.Promotion != nil {
		return fmt.Errorf("group membership is configured through Voters/Peers, not raw replication links")
	}
	if o.Epoch == 0 {
		o.Epoch = 1
	}
	if len(o.Voters) == 0 {
		if len(o.Peers) > 0 || len(o.Members) > 0 || len(o.Downstream) > 0 {
			return fmt.Errorf("multi-node groups require explicit Voters and Peers")
		}
		o.Voters = []string{o.ID}
	}
	c := electionConfig{ElectionOptions: o.Election, Voters: append([]string(nil), o.Voters...), Targets: append([]string(nil), o.ReplicationTargets...), Peers: make(map[string]ConsensusPeer, len(o.Peers))}
	for id, p := range o.Peers {
		c.Peers[id] = p
	}
	sort.Strings(c.Voters)
	if len(c.Voters) == 0 || !rivulet.Contains(c.Voters, o.ID) {
		return fmt.Errorf("election voters must include this node")
	}
	for i, id := range c.Voters {
		if id == "" || (i > 0 && c.Voters[i-1] == id) || (id != o.ID && c.Peers[id] == nil) {
			return fmt.Errorf("invalid or unreachable election member %q", id)
		}
	}
	if o.LogStore == nil || !o.LogStore.Persistent() {
		return fmt.Errorf("automatic elections require a persistent incremental log")
	}
	if o.Configuration != nil || o.SwitchRecovery != nil || o.RejoinID != "" || o.Role == rivulet.Recovering || o.Role == rivulet.Maintenance {
		return fmt.Errorf("group runtime cannot be opened with raw recovery or placement tickets")
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 100 * time.Millisecond
	}
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = time.Second
	}
	if c.RankDelay == 0 {
		c.RankDelay = 150 * time.Millisecond
	}
	if c.Jitter == 0 {
		c.Jitter = 100 * time.Millisecond
	}
	if c.RPCTimeout == 0 {
		c.RPCTimeout = 200 * time.Millisecond
	}
	if c.HeartbeatInterval <= 0 || c.ElectionTimeout < 3*c.HeartbeatInterval || c.RankDelay < 0 || c.Jitter < 0 || c.RPCTimeout <= 0 || c.RPCTimeout >= c.ElectionTimeout {
		return fmt.Errorf("invalid election timing")
	}
	targets := map[string]bool{}
	for _, id := range c.Targets {
		if !rivulet.Contains(c.Voters, id) || targets[id] {
			return fmt.Errorf("invalid election replication target %q", id)
		}
		targets[id] = true
	}
	if len(c.Targets) > 0 && len(c.Targets) < len(c.Voters)/2+1 {
		return fmt.Errorf("replication targets must cover a voting majority for every possible leader")
	}
	if o.AckCondition != nil && o.AckCondition.Name() != (Durable{}).Name() {
		return fmt.Errorf("automatic elections require durable acknowledgements")
	}
	if o.TimeoutPolicy != nil && o.TimeoutPolicy.Action() == FallbackAction {
		return fmt.Errorf("quorum mode cannot degrade acknowledgements")
	}
	o.Election = c.ElectionOptions
	o.Voters = c.Voters
	o.Peers = c.Peers
	o.ReplicationTargets = c.Targets
	o.Role = rivulet.Follower // never resume a persisted leader without an election
	o.Members = nil
	for _, id := range c.Voters {
		if id != o.ID {
			o.Members = append(o.Members, id)
		}
	}
	if fixed, ok := o.AckPolicy.(Fixed); ok {
		if err := fixed.Validate(c.Voters); err != nil {
			return err
		}
	}
	if fixed, ok := o.AckPolicy.(Fixed); ok && rivulet.Contains(fixed.Nodes, o.ID) {
		needed := fixed.required() - 1
		ids := []string{}
		for _, id := range fixed.Nodes {
			if id != o.ID {
				ids = append(ids, id)
			}
		}
		if needed <= 0 {
			o.AckPolicy = Count(0)
		} else {
			o.AckPolicy = Fixed{Nodes: ids, Required: needed}
		}
	}
	if o.AckPolicy == nil {
		o.AckPolicy = Quorum{}
	}
	o.AckCondition = Durable{}
	if len(c.Targets) > 0 {
		receipts := map[string]Receipt{}
		for _, id := range c.Targets {
			if id != o.ID {
				receipts[id] = Receipt{ID: id, Durable: 1, Committed: 1}
			}
		}
		if !o.AckPolicy.Satisfied(o.Members, receipts, Durable{}, 1) {
			return fmt.Errorf("consensus destinations cannot satisfy additional ACK policy")
		}
	}
	return nil
}

func (n *Node) restoreElectionConfiguration() error {
	if !n.managed {
		if n.image.ConsensusConfig != "" {
			return fmt.Errorf("storage primitive cannot reopen a running group log")
		}
		return nil
	}
	id := configurationID(n.options.Group, n.options.Voters)
	if n.image.ConsensusConfig != "" && n.image.ConsensusConfig != id {
		return fmt.Errorf("stored election membership differs; unsafe reconfiguration rejected")
	}
	if n.image.ConsensusConfig == "" && n.last() > 0 {
		return fmt.Errorf("legacy nonempty log needs an explicit group migration")
	}
	if n.image.VotedFor != "" && !rivulet.Contains(n.options.Voters, n.image.VotedFor) {
		return fmt.Errorf("stored vote names a nonmember")
	}
	n.image.ConsensusConfig = id
	n.image.Role = rivulet.Follower
	return nil
}

func (n *Node) startElection() error {
	if err := n.restoreElectionConfiguration(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	n.election = &electionState{cfg: electionConfig{ElectionOptions: n.options.Election, Voters: n.options.Voters, Peers: n.options.Peers, Targets: n.options.ReplicationTargets}, configuration: n.image.ConsensusConfig, ctx: ctx, cancel: cancel, done: make(chan struct{}), observed: map[string]ElectionProbe{}, next: map[string]uint64{}, match: map[string]uint64{}, committed: map[string]uint64{}}
	n.resetElectionLocked("")
	if err := n.persist(); err != nil {
		cancel()
		return err
	}
	n.log(slog.LevelInfo, "election.configured", "voters", n.election.cfg.Voters, "targets", n.election.cfg.Targets, "priority", n.election.cfg.Priority, "ack_policy", n.options.AckPolicy.Name(), "replica_sources", n.election.cfg.ReplicaSources)
	go n.electionLoop()
	return nil
}

func (n *Node) lastLogLocked() (uint64, uint64, string, error) {
	index := n.persisted
	if index == n.image.Base {
		return n.image.BaseEpoch, index, n.image.BaseDigest, nil
	}
	e, err := n.entry(index)
	return e.Epoch, index, e.Digest, err
}
func (n *Node) epochAtLocked(index uint64) (uint64, error) {
	if index == n.image.Base {
		return n.image.BaseEpoch, nil
	}
	e, err := n.entry(index)
	return e.Epoch, err
}
func (n *Node) resetElectionLocked(leader string) {
	e := n.election
	if e.leader != leader {
		e.source = ""
	}
	e.leader = leader
	e.candidate = false
	e.contact = time.Now()
	if e.cfg.Jitter > 0 {
		e.jitter = time.Duration(rand.Int63n(int64(e.cfg.Jitter)))
	}
}
func (n *Node) rankLocked() int {
	term, index, _, err := n.lastLogLocked()
	if err != nil {
		return 0
	}
	rank := 0
	for id, p := range n.election.observed {
		if id == n.options.ID {
			continue
		}
		if p.LastLogEpoch > term || (p.LastLogEpoch == term && p.LastLogIndex > index) || (p.LastLogEpoch == term && p.LastLogIndex == index && p.Priority < n.election.cfg.Priority) {
			rank++
		}
	}
	return rank
}
func (n *Node) deadlineLocked() time.Time {
	e := n.election
	return e.contact.Add(e.cfg.ElectionTimeout + time.Duration(n.rankLocked())*e.cfg.RankDelay + e.jitter)
}
func (n *Node) consensusAvailableLocked(group, config, id string) error {
	if n.election == nil || group != n.options.Group || config != n.election.configuration || !rivulet.Contains(n.election.cfg.Voters, id) {
		return E(Conflict, "consensus membership mismatch")
	}
	return n.available()
}
func (n *Node) stepDownLocked(epoch uint64, leader string) error {
	if epoch < n.image.Epoch {
		return nil
	}
	old := n.image.Epoch
	oldRole := n.image.Role
	if epoch > old {
		n.image.Epoch = epoch
		n.image.VotedFor = ""
	}
	n.image.Role = rivulet.Follower
	n.resetElectionLocked(leader)
	if epoch != old || oldRole != rivulet.Follower {
		if err := n.persist(); err != nil {
			return err
		}
	}
	if epoch != old || oldRole == rivulet.Primary {
		n.log(slog.LevelInfo, "election.step_down", "epoch", epoch, "previous_epoch", old, "leader", leader)
	}
	return nil
}

func (n *Node) ProbeElection(ctx context.Context) (ElectionProbe, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return ElectionProbe{}, err
	}
	if n.election == nil {
		return ElectionProbe{}, E(Invalid, "replica runtime is not attached")
	}
	if err := n.available(); err != nil {
		return ElectionProbe{}, err
	}
	term, index, _, err := n.lastLogLocked()
	return ElectionProbe{Node: n.options.ID, Group: n.options.Group, Configuration: n.election.configuration, Leader: n.election.leader, Epoch: n.image.Epoch, LastLogEpoch: term, LastLogIndex: index, Priority: n.election.cfg.Priority}, err
}
func (n *Node) RequestVote(ctx context.Context, r VoteRequest) (VoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return VoteReply{}, err
	}
	if err := n.consensusAvailableLocked(r.Group, r.Configuration, r.Candidate); err != nil {
		return VoteReply{}, err
	}
	if r.Epoch == 0 || r.LastLogEpoch > r.Epoch || (r.LastLogIndex == 0 && (r.LastLogEpoch != 0 || r.LastDigest != "")) || (r.LastLogIndex > 0 && (r.LastLogEpoch == 0 || len(r.LastDigest) != 64)) {
		return VoteReply{}, E(Invalid, "invalid candidate log metadata")
	}
	term, index, lastDigest, err := n.lastLogLocked()
	if err != nil {
		return VoteReply{}, err
	}
	reply := VoteReply{Node: n.options.ID, Configuration: n.election.configuration, Epoch: n.image.Epoch, LastLogEpoch: term, LastLogIndex: index}
	fresh := r.LastLogEpoch > term || (r.LastLogEpoch == term && r.LastLogIndex >= index)
	if r.LastLogEpoch == term && r.LastLogIndex == index && r.LastDigest != lastDigest {
		fresh = false
	}
	if r.PreVote {
		active := n.election.leader != "" && (n.image.Role == rivulet.Primary || time.Since(n.election.contact) < n.election.cfg.ElectionTimeout)
		authorized := n.transferVoteAllowedLocked(r)
		reply.Granted = r.Epoch > n.image.Epoch && fresh && (!active || authorized)
		return reply, nil
	}
	if r.Epoch < n.image.Epoch {
		return reply, nil
	}
	if r.Epoch > n.image.Epoch {
		if err = n.stepDownLocked(r.Epoch, ""); err != nil {
			return reply, err
		}
	}
	reply.Epoch = n.image.Epoch
	if fresh && (n.image.VotedFor == "" || n.image.VotedFor == r.Candidate) {
		n.image.VotedFor = r.Candidate
		if err = n.persist(); err != nil {
			return reply, err
		}
		n.resetElectionLocked("")
		reply.Granted = true
		n.log(slog.LevelInfo, "election.vote_granted", "epoch", r.Epoch, "candidate", r.Candidate, "last_log_epoch", r.LastLogEpoch, "last_log_index", r.LastLogIndex)
	} else {
		n.log(slog.LevelDebug, "election.vote_rejected", "epoch", r.Epoch, "candidate", r.Candidate, "log_eligible", fresh, "voted_for", n.image.VotedFor)
	}
	return reply, nil
}

func (n *Node) electionLoop() {
	defer close(n.election.done)
	ticker := time.NewTicker(n.election.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.election.ctx.Done():
			return
		case <-ticker.C:
		}
		n.mu.Lock()
		healthy := n.available() == nil
		primary := n.image.Role == rivulet.Primary
		n.mu.Unlock()
		if !healthy {
			continue
		}
		if primary {
			_, _ = n.replicateRound(n.election.ctx)
			n.mu.Lock()
			if n.image.Role == rivulet.Primary && time.Since(n.election.lastQuorum) > n.election.cfg.ElectionTimeout {
				n.log(slog.LevelWarn, "election.quorum_lost", "epoch", n.image.Epoch)
				_ = n.stepDownLocked(n.image.Epoch, "")
			}
			n.mu.Unlock()
		} else {
			n.probeVoters()
			n.mu.Lock()
			due := !time.Now().Before(n.deadlineLocked())
			n.mu.Unlock()
			if due {
				n.campaign()
			}
		}
	}
}
func (n *Node) probeVoters() {
	type result struct {
		id  string
		p   ElectionProbe
		err error
	}
	ch := make(chan result, len(n.election.cfg.Peers))
	count := 0
	for _, id := range n.election.cfg.Voters {
		if id == n.options.ID {
			continue
		}
		p := n.election.cfg.Peers[id]
		count++
		go func(id string, p ConsensusPeer) {
			ctx, cancel := context.WithTimeout(n.election.ctx, n.election.cfg.RPCTimeout)
			defer cancel()
			r, err := p.ProbeElection(ctx)
			ch <- result{id, r, err}
		}(id, p)
	}
	for i := 0; i < count; i++ {
		r := <-ch
		if r.err != nil {
			continue
		}
		n.mu.Lock()
		if r.p.Node == r.id && r.p.Group == n.options.Group && r.p.Configuration == n.election.configuration {
			n.election.observed[r.id] = r.p
			if r.p.Epoch > n.image.Epoch {
				_ = n.stepDownLocked(r.p.Epoch, "")
			}
		}
		n.mu.Unlock()
	}
}
func (n *Node) collectVotes(r VoteRequest) int {
	type response struct {
		id  string
		r   VoteReply
		err error
	}
	ch := make(chan response, len(n.election.cfg.Voters))
	count := 0
	for _, id := range n.election.cfg.Voters {
		if id == n.options.ID {
			continue
		}
		p := n.election.cfg.Peers[id]
		count++
		go func(id string, p ConsensusPeer) {
			ctx, cancel := context.WithTimeout(n.election.ctx, n.election.cfg.RPCTimeout)
			defer cancel()
			reply, err := p.RequestVote(ctx, r)
			ch <- response{id, reply, err}
		}(id, p)
	}
	votes := 1
	for i := 0; i < count; i++ {
		a := <-ch
		if a.err != nil || a.r.Node != a.id || a.r.Configuration != r.Configuration {
			continue
		}
		n.mu.Lock()
		if a.r.Epoch > n.image.Epoch {
			_ = n.stepDownLocked(a.r.Epoch, "")
		}
		n.mu.Unlock()
		if a.r.Granted && (r.PreVote || a.r.Epoch == r.Epoch) {
			votes++
		}
	}
	return votes
}
func (n *Node) campaign() { n.campaignWithTransfer(nil) }
func (n *Node) campaignWithTransfer(transfer *LeadershipTransfer) {
	n.election.campaigns.Lock()
	defer n.election.campaigns.Unlock()
	n.mu.Lock()
	force := transfer != nil && n.validateLeadershipTransferLocked(*transfer) == nil
	if n.available() != nil || n.image.Role == rivulet.Primary || (!force && time.Now().Before(n.deadlineLocked())) || n.image.Epoch == ^uint64(0) {
		n.mu.Unlock()
		return
	}
	term, index, d, err := n.lastLogLocked()
	if err != nil {
		n.mu.Unlock()
		return
	}
	baseEpoch := n.image.Epoch
	r := VoteRequest{Group: n.options.Group, Configuration: n.election.configuration, Candidate: n.options.ID, Epoch: baseEpoch + 1, LastLogEpoch: term, LastLogIndex: index, LastDigest: d, PreVote: true}
	if force {
		r.TransferIndex = transfer.Index
		r.TransferDigest = transfer.Digest
	}
	contact := n.election.contact
	rank := n.rankLocked()
	n.log(slog.LevelInfo, "election.pre_vote", "epoch", r.Epoch, "rank", rank, "last_log_epoch", term, "last_log_index", index)
	n.mu.Unlock()
	votes := n.collectVotes(r)
	n.mu.Lock()
	if n.available() != nil || n.image.Epoch != baseEpoch || (!force && n.election.contact != contact) || votes < len(n.election.cfg.Voters)/2+1 {
		n.resetElectionLocked(n.election.leader)
		n.mu.Unlock()
		return
	}
	n.image.Epoch = r.Epoch
	n.image.VotedFor = n.options.ID
	n.image.Role = rivulet.Follower
	n.resetElectionLocked("")
	n.election.candidate = true
	if err = n.persist(); err != nil {
		n.mu.Unlock()
		return
	}
	n.log(slog.LevelInfo, "election.campaign_started", "epoch", r.Epoch, "rank", rank)
	n.mu.Unlock()
	r.PreVote = false
	votes = n.collectVotes(r)
	n.mu.Lock()
	if n.available() != nil || n.image.Epoch != r.Epoch || !n.election.candidate || votes < len(n.election.cfg.Voters)/2+1 {
		n.log(slog.LevelWarn, "election.campaign_failed", "epoch", r.Epoch, "votes", votes)
		n.mu.Unlock()
		return
	}
	n.image.Role = rivulet.Primary
	n.election.leader = n.options.ID
	n.election.candidate = false
	n.election.lastQuorum = time.Now()
	n.election.next = map[string]uint64{}
	n.election.match = map[string]uint64{}
	n.election.committed = map[string]uint64{}
	for _, id := range n.election.cfg.Voters {
		n.election.next[id] = n.last() + 1
	}
	d, _ = n.digestAt(n.last())
	barrier := Entry{LSN: n.last() + 1, Epoch: n.image.Epoch, Previous: d, Noop: true}
	barrier.Digest = entryDigest(barrier)
	n.appendEntries([]Entry{barrier})
	n.election.barrier = barrier.LSN
	if err = n.persist(); err != nil {
		n.mu.Unlock()
		return
	}
	n.election.match[n.options.ID] = n.persisted
	n.log(slog.LevelInfo, "election.leader_elected", "epoch", r.Epoch, "votes", votes, "barrier", barrier.LSN)
	n.mu.Unlock()
	_, _ = n.replicateRound(n.election.ctx)
}

func (n *Node) appendReplyLocked(success bool, match uint64) AppendReply {
	term, index, _, _ := n.lastLogLocked()
	return AppendReply{Node: n.options.ID, Configuration: n.election.configuration, Epoch: n.image.Epoch, LastLogEpoch: term, LastLogIndex: index, Match: match, Committed: n.persistedMeta.Commit, Success: success}
}

// FetchEntries only exports local bytes; receiving them grants no authority to
// append or commit. The receiver must match the leader's LogReferences.
func (n *Node) FetchEntries(ctx context.Context, r FetchRequest) ([]Entry, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n.election == nil || r.Group != n.options.Group || r.Configuration != n.election.configuration {
		return nil, E(Conflict, "log source configuration mismatch")
	}
	if err := n.available(); err != nil {
		return nil, err
	}
	if r.End <= r.First || r.First <= n.image.Base || r.End > n.persisted+1 || r.End-r.First > maxConsensusEntries {
		return nil, E(Invalid, "log source range unavailable")
	}
	var entries []Entry
	size := 0
	for index := r.First; index < r.End; index++ {
		entry, err := n.entry(index)
		if err != nil {
			return nil, err
		}
		size += len(entry.Data)
		if size > maxConsensusBatchBytes {
			return nil, E(Invalid, "log source batch too large")
		}
		entry.Data = bytes.Clone(entry.Data)
		entries = append(entries, entry)
	}
	return entries, nil
}
func (n *Node) resolveReferences(ctx context.Context, r AppendRequest) ([]Entry, error) {
	if len(r.References) == 0 {
		if len(r.Entries) > maxConsensusEntries {
			return nil, E(Invalid, "append batch too large")
		}
		size := 0
		for _, entry := range r.Entries {
			size += len(entry.Data)
			if size > maxConsensusBatchBytes {
				return nil, E(Invalid, "append batch too large")
			}
		}
		return cloneEntries(r.Entries), nil
	}
	if len(r.Entries) > 0 || len(r.References) > maxConsensusEntries || len(r.Sources) > len(n.election.cfg.Voters) {
		return nil, E(Invalid, "invalid referenced log batch")
	}
	request := FetchRequest{Group: r.Group, Configuration: r.Configuration, First: r.PreviousIndex + 1, End: r.PreviousIndex + 1 + uint64(len(r.References))}
	if request.End <= request.First {
		return nil, E(Invalid, "log range overflow")
	}
	for _, id := range r.Sources {
		if id == n.options.ID || !rivulet.Contains(n.election.cfg.Voters, id) {
			continue
		}
		p := n.election.cfg.Peers[id]
		if p == nil {
			continue
		}
		attempt, cancel := context.WithTimeout(ctx, n.election.cfg.RPCTimeout)
		entries, err := p.FetchEntries(attempt, request)
		cancel()
		if err == nil && len(entries) == len(r.References) {
			valid := true
			for i, e := range entries {
				ref := r.References[i]
				if e.LSN != ref.Index || e.Epoch != ref.Epoch || e.Digest != ref.Digest || entryDigest(e) != ref.Digest {
					valid = false
					break
				}
			}
			if valid {
				n.mu.Lock()
				level := slog.LevelDebug
				if n.image.Epoch == r.Epoch && n.election.leader == r.Leader && n.election.source != id {
					n.election.source = id
					level = slog.LevelInfo
				}
				n.mu.Unlock()
				n.log(level, "replication.source_selected", "source", id, "leader", r.Leader, "epoch", r.Epoch, "first", request.First, "end", request.End)
				return entries, nil
			}
			err = E(Conflict, "source log differs from leader references")
		}
		if err == nil {
			err = E(Conflict, "source returned an incomplete batch")
		}
		n.log(slog.LevelWarn, "replication.source_failed", "source", id, "epoch", r.Epoch, "error", err)
	}
	return nil, E(Unavailable, "no source can provide the leader-authorized log")
}
func (n *Node) AppendEntries(ctx context.Context, r AppendRequest) (AppendReply, error) {
	// Establish the leader/term before doing network work, then re-check it after
	// fetching. No Node mutex is held across calls to another node.
	n.mu.Lock()
	if err := ctx.Err(); err != nil {
		n.mu.Unlock()
		return AppendReply{}, err
	}
	if err := n.consensusAvailableLocked(r.Group, r.Configuration, r.Leader); err != nil {
		n.mu.Unlock()
		return AppendReply{}, err
	}
	if r.Epoch < n.image.Epoch {
		reply := n.appendReplyLocked(false, 0)
		n.mu.Unlock()
		return reply, nil
	}
	if r.Leader == n.options.ID {
		n.mu.Unlock()
		return AppendReply{}, E(Invalid, "self append request")
	}
	if err := n.stepDownLocked(r.Epoch, r.Leader); err != nil {
		n.mu.Unlock()
		return AppendReply{}, err
	}
	n.mu.Unlock()
	entries, err := n.resolveReferences(ctx, r)
	if err != nil {
		return AppendReply{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err = ctx.Err(); err != nil {
		return AppendReply{}, err
	}
	if err = n.available(); err != nil {
		return AppendReply{}, err
	}
	if n.image.Epoch != r.Epoch || n.election.leader != r.Leader {
		return n.appendReplyLocked(false, 0), nil
	}
	if len(entries) > maxConsensusEntries || r.PreviousIndex > n.last() || r.PreviousIndex < n.image.Base {
		return n.appendReplyLocked(false, 0), nil
	}
	previous, ok := n.digestAt(r.PreviousIndex)
	previousEpoch, pe := n.epochAtLocked(r.PreviousIndex)
	if !ok || pe != nil || previous != r.PreviousDigest || previousEpoch != r.PreviousEpoch {
		return n.appendReplyLocked(false, 0), nil
	}
	if err = validateEntries(entries, r.PreviousIndex, r.PreviousDigest, r.Epoch); err != nil {
		return AppendReply{}, err
	}
	size := 0
	for _, entry := range entries {
		if len(entry.Data) > n.options.MaxPayload || (entry.Noop && len(entry.Data) > 0) || (entry.TransferTarget != "" && !rivulet.Contains(n.election.cfg.Voters, entry.TransferTarget)) {
			return AppendReply{}, E(Invalid, "invalid consensus entry")
		}
		size += len(entry.Data)
	}
	if size > maxConsensusBatchBytes {
		return AppendReply{}, E(Invalid, "append batch too large")
	}
	for i, entry := range entries {
		if entry.LSN <= n.last() {
			d, _ := n.digestAt(entry.LSN)
			if d == entry.Digest {
				continue
			}
			if entry.LSN <= n.image.Commit {
				return AppendReply{}, E(Conflict, "cannot overwrite committed history")
			}
			if err = n.truncateConsensusLocked(entry.LSN - 1); err != nil {
				return AppendReply{}, err
			}
		}
		n.appendEntries(cloneEntries(entries[i:]))
		break
	}
	if err = n.persist(); err != nil {
		return AppendReply{}, err
	}
	matched := r.PreviousIndex + uint64(len(entries))
	commit := r.Commit
	if commit > matched {
		commit = matched
	}
	if commit > n.image.Commit {
		if err = n.applyConsensusCommitLocked(commit); err != nil {
			return AppendReply{}, err
		}
	}
	n.log(slog.LevelDebug, "replication.append_received", "leader", r.Leader, "epoch", r.Epoch, "entries", len(entries), "matched", matched, "committed", n.image.Commit)
	return n.appendReplyLocked(true, matched), nil
}
func (n *Node) truncateConsensusLocked(last uint64) error {
	if last < n.image.Commit || last < n.image.Base {
		return E(Conflict, "unsafe log truncation")
	}
	if err := n.options.LogStore.TruncateSuffix(last); err != nil {
		n.failed = err
		return err
	}
	if err := n.options.LogStore.Sync(); err != nil {
		n.failed = err
		return err
	}
	if n.indexed {
		n.tail = last
		n.image.Entries = nil
	} else {
		n.image.Entries = n.image.Entries[:last-n.image.Base]
	}
	n.persisted = last
	n.clearCache()
	n.log(slog.LevelInfo, "replication.uncommitted_suffix_truncated", "last", last, "epoch", n.image.Epoch)
	return nil
}
func (n *Node) applyConsensusCommitLocked(target uint64) error {
	old := n.image.Commit
	for index := old + 1; index <= target; index++ {
		entry, err := n.entry(index)
		if err != nil {
			return err
		}
		if entry.TransferTarget != "" {
			n.image.TransferTarget = entry.TransferTarget
			n.image.TransferDigest = entry.Digest
			n.image.TransferIndex = entry.LSN
			n.image.TransferEpoch = entry.Epoch
		}
	}
	n.image.Commit = target
	// Persist the decision before publishing application results.
	if err := n.persist(); err != nil {
		return err
	}
	for i := old + 1; i <= target; i++ {
		entry, err := n.entry(i)
		if err != nil {
			return err
		}
		result, err := applyEntry(n.machine, entry)
		if err != nil {
			n.failed = err
			return err
		}
		if !entry.Noop {
			n.election.resultIndex = i
			n.election.result = bytes.Clone(result)
		}
	}
	n.log(slog.LevelDebug, "replication.commit_advanced", "epoch", n.image.Epoch, "previous_commit", old, "committed", target)
	return nil
}
func (n *Node) advanceConsensusCommitLocked() error {
	matches := make([]uint64, 0, len(n.election.cfg.Voters))
	for _, id := range n.election.cfg.Voters {
		m := n.election.match[id]
		if id == n.options.ID {
			m = n.persisted
		}
		matches = append(matches, m)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] < matches[j] })
	target := matches[len(matches)-(len(matches)/2+1)]
	if target <= n.image.Commit {
		return nil
	}
	term, err := n.epochAtLocked(target)
	if err != nil {
		return err
	}
	if term != n.image.Epoch {
		return nil
	} // old-term entries commit only with a current-term entry
	return n.applyConsensusCommitLocked(target)
}
func (n *Node) allowedDestination(id string) bool {
	return len(n.election.cfg.Targets) == 0 || rivulet.Contains(n.election.cfg.Targets, id)
}

func (n *Node) replicateOne(ctx context.Context, id string, epoch uint64) (AppendReply, error) {
	n.mu.Lock()
	if n.available() != nil || n.image.Role != rivulet.Primary || n.image.Epoch != epoch {
		n.mu.Unlock()
		return AppendReply{}, E(NotPrimary, "leader changed")
	}
	next := n.election.next[id]
	if next == 0 {
		next = n.last() + 1
	}
	request := AppendRequest{Group: n.options.Group, Configuration: n.election.configuration, Leader: n.options.ID, Epoch: epoch, Commit: n.image.Commit}
	if next <= n.image.Base {
		c := n.image.logState().Checkpoint
		if stream, ok := n.election.cfg.Peers[id].(ConsensusSnapshotStreamer); ok && (c.Streamed || len(c.State) > 0) {
			reader, err := n.openCheckpoint(c)
			if err != nil {
				n.mu.Unlock()
				return AppendReply{}, err
			}
			if !c.Streamed {
				c.Size = int64(len(c.State))
				c.Streamed = true
				c.State = nil
			}
			n.mu.Unlock()
			defer reader.Close()
			return stream.InstallConsensusSnapshotStream(ctx, ConsensusSnapshot{Group: request.Group, Configuration: request.Configuration, Leader: request.Leader, Epoch: epoch, Checkpoint: c}, reader)
		}
		if c.Streamed {
			reader, err := n.openCheckpoint(c)
			if err != nil {
				n.mu.Unlock()
				return AppendReply{}, err
			}
			c.State, err = readCheckpointBytes(reader, c)
			_ = reader.Close()
			if err != nil {
				n.mu.Unlock()
				return AppendReply{}, err
			}
			c.Streamed = false
			c.Size = 0
		}
		c.State = bytes.Clone(c.State)
		n.mu.Unlock()
		return n.election.cfg.Peers[id].InstallConsensusSnapshot(ctx, ConsensusSnapshot{Group: request.Group, Configuration: request.Configuration, Leader: request.Leader, Epoch: epoch, Checkpoint: c})
	}
	if next > n.last()+1 {
		next = n.last() + 1
	}
	request.PreviousIndex = next - 1
	request.PreviousEpoch, _ = n.epochAtLocked(next - 1)
	request.PreviousDigest, _ = n.digestAt(next - 1)
	bytesUsed := 0
	for i := next; i <= n.last() && len(request.Entries) < n.options.BatchEntries; i++ {
		entry, err := n.entry(i)
		if err != nil {
			n.mu.Unlock()
			return AppendReply{}, err
		}
		if len(request.Entries) > 0 && bytesUsed+len(entry.Data) > n.options.BatchBytes {
			break
		}
		bytesUsed += len(entry.Data)
		request.Entries = append(request.Entries, entry)
	}
	if !n.allowedDestination(id) {
		request.Entries = nil
	}
	if n.election.cfg.ReplicaSources && len(request.Entries) > 0 {
		end := request.Entries[len(request.Entries)-1].LSN
		for _, other := range n.election.cfg.Voters {
			if other != id && other != n.options.ID && n.election.match[other] >= end {
				request.Sources = append(request.Sources, other)
			}
		}
		if len(request.Sources) > 0 {
			request.Sources = append(request.Sources, n.options.ID)
			for _, entry := range request.Entries {
				request.References = append(request.References, LogReference{entry.LSN, entry.Epoch, entry.Digest})
			}
			request.Entries = nil
		}
	}
	n.mu.Unlock()
	return n.election.cfg.Peers[id].AppendEntries(ctx, request)
}

func (n *Node) replicateRound(ctx context.Context) (int, error) {
	n.election.replication.Lock()
	defer n.election.replication.Unlock()
	n.mu.Lock()
	if err := n.available(); err != nil {
		n.mu.Unlock()
		return 0, err
	}
	if n.image.Role != rivulet.Primary {
		n.mu.Unlock()
		return 0, E(NotPrimary, "not primary")
	}
	epoch := n.image.Epoch
	n.mu.Unlock()
	type response struct {
		id  string
		r   AppendReply
		err error
	}
	ch := make(chan response, len(n.election.cfg.Voters))
	count := 0
	for _, id := range n.election.cfg.Voters {
		if id == n.options.ID {
			continue
		}
		count++
		go func(id string) {
			attempt, cancel := context.WithTimeout(ctx, n.election.cfg.RPCTimeout)
			defer cancel()
			r, err := n.replicateOne(attempt, id, epoch)
			ch <- response{id, r, err}
		}(id)
	}
	successes := 1
	for i := 0; i < count; i++ {
		a := <-ch
		n.mu.Lock()
		if a.err != nil {
			n.log(slog.LevelDebug, "replication.peer_unavailable", "peer", a.id, "epoch", epoch, "error", a.err)
			n.mu.Unlock()
			continue
		}
		if a.r.Node != a.id || a.r.Configuration != n.election.configuration {
			n.mu.Unlock()
			continue
		}
		if a.r.Epoch > n.image.Epoch {
			_ = n.stepDownLocked(a.r.Epoch, "")
		}
		if n.image.Epoch != epoch || n.image.Role != rivulet.Primary || a.r.Epoch != epoch {
			n.mu.Unlock()
			continue
		}
		if a.r.Success {
			if a.r.Match <= n.persisted {
				n.election.match[a.id] = a.r.Match
				n.election.next[a.id] = a.r.Match + 1
				n.election.committed[a.id] = a.r.Committed
				successes++
			}
		} else {
			next := n.election.next[a.id]
			if next > 1 {
				next--
			}
			if a.r.LastLogIndex+1 < next {
				next = a.r.LastLogIndex + 1
			}
			if next < 1 {
				next = 1
			}
			n.election.next[a.id] = next
		}
		n.mu.Unlock()
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.image.Epoch != epoch || n.image.Role != rivulet.Primary {
		return successes, E(NotPrimary, "leader changed")
	}
	if successes >= len(n.election.cfg.Voters)/2+1 {
		n.election.lastQuorum = time.Now()
	}
	return successes, n.advanceConsensusCommitLocked()
}

func (n *Node) additionalAcksLocked(index uint64) bool {
	acks := map[string]Receipt{}
	for _, id := range n.options.Members {
		acks[id] = Receipt{ID: id, Group: n.options.Group, Epoch: n.image.Epoch, Durable: n.election.match[id], Committed: n.election.committed[id]}
	}
	return n.options.AckPolicy.Satisfied(n.options.Members, acks, Durable{}, index)
}
func (n *Node) quorumExecute(ctx context.Context, data []byte, expected uint64) (out Result, outErr error) {
	started := time.Now()
	defer func() {
		if outErr != nil {
			n.log(slog.LevelWarn, "replication.write_unconfirmed", "elapsed", time.Since(started), "error", outErr)
		}
	}()
	if n.options.TimeoutPolicy.Action() != RetryAction {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, n.options.Timeout)
		defer cancel()
	}
	if err := n.election.operations.Lock(ctx); err != nil {
		return Result{}, err
	}
	defer n.election.operations.Unlock()
	n.mu.Lock()
	if err := ctx.Err(); err != nil {
		n.mu.Unlock()
		return Result{}, err
	}
	if err := n.available(); err != nil {
		n.mu.Unlock()
		return Result{}, err
	}
	if n.image.Role != rivulet.Primary || (expected != 0 && expected != n.image.Epoch) {
		leader := n.election.leader
		n.mu.Unlock()
		return Result{}, E(NotPrimary, "not current primary; leader=%s", leader)
	}
	if len(data) > n.options.MaxPayload || n.last() == ^uint64(0)-1 || (n.options.MaxLogEntries > 0 && n.last()-n.image.Base >= n.options.MaxLogEntries) {
		n.mu.Unlock()
		return Result{}, E(Invalid, "payload or retained log limit exceeded")
	}
	previous, _ := n.digestAt(n.last())
	entry := Entry{LSN: n.last() + 1, Epoch: n.image.Epoch, Previous: previous, Data: bytes.Clone(data)}
	entry.Digest = entryDigest(entry)
	n.appendEntries([]Entry{entry})
	if err := n.persist(); err != nil {
		n.mu.Unlock()
		return Result{}, E(InDoubt, "append persistence: %v", err)
	}
	n.election.match[n.options.ID] = n.persisted
	n.log(slog.LevelDebug, "replication.write_appended", "epoch", entry.Epoch, "lsn", entry.LSN, "bytes", len(data), "policy", n.options.AckPolicy.Name())
	n.mu.Unlock()
	for {
		_, err := n.replicateRound(ctx)
		n.mu.Lock()
		healthy := n.available()
		same := n.image.Epoch == entry.Epoch && n.image.Role == rivulet.Primary
		committed := healthy == nil && same && n.image.Commit >= entry.LSN && n.additionalAcksLocked(entry.LSN)
		result := bytes.Clone(n.election.result)
		resultIndex := n.election.resultIndex
		n.mu.Unlock()
		if committed && resultIndex == entry.LSN {
			n.log(slog.LevelDebug, "replication.write_confirmed", "epoch", entry.Epoch, "lsn", entry.LSN, "policy", n.options.AckPolicy.Name())
			return Result{Data: result}, nil
		}
		if !same || healthy != nil {
			return Result{}, E(InDoubt, "leader or storage changed after append")
		}
		if ctx.Err() != nil {
			return Result{}, E(InDoubt, "write outcome unknown: %v", ctx.Err())
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			n.log(slog.LevelDebug, "replication.write_waiting", "epoch", entry.Epoch, "lsn", entry.LSN, "error", err)
		}
		select {
		case <-ctx.Done():
			return Result{}, E(InDoubt, "write outcome unknown: %v", ctx.Err())
		case <-n.election.ctx.Done():
			return Result{}, E(InDoubt, "node stopped after append")
		case <-time.After(n.election.cfg.HeartbeatInterval / 4):
		}
	}
}
func (n *Node) quorumQuery(ctx context.Context, query []byte, expected, min uint64) (Result, error) {
	if err := n.election.operations.Lock(ctx); err != nil {
		return Result{}, err
	}
	defer n.election.operations.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		n.mu.Lock()
		if err := n.available(); err != nil {
			n.mu.Unlock()
			return Result{}, err
		}
		if n.image.Role != rivulet.Primary || (expected != 0 && expected != n.image.Epoch) {
			leader := n.election.leader
			n.mu.Unlock()
			return Result{}, E(NotPrimary, "linearizable reads require primary; leader=%s", leader)
		}
		epoch := n.image.Epoch
		ready := n.image.Commit >= n.election.barrier && n.election.barrier > 0
		n.mu.Unlock()
		votes, err := n.replicateRound(ctx)
		if err != nil {
			return Result{}, err
		}
		n.mu.Lock()
		if n.image.Role != rivulet.Primary || n.image.Epoch != epoch {
			n.mu.Unlock()
			return Result{}, E(NotPrimary, "leader changed during read barrier")
		}
		if ready && votes >= len(n.election.cfg.Voters)/2+1 {
			if n.image.Commit < min {
				n.mu.Unlock()
				return Result{}, E(Unavailable, "replica behind requested LSN")
			}
			data, err := n.machine.Query(bytes.Clone(query))
			n.mu.Unlock()
			return Result{Data: bytes.Clone(data)}, err
		}
		n.mu.Unlock()
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-n.election.ctx.Done():
			return Result{}, E(Unavailable, "node closed")
		case <-time.After(n.election.cfg.HeartbeatInterval / 4):
		}
	}
}
func (n *Node) quorumFlush(ctx context.Context) error {
	votes, err := n.replicateRound(ctx)
	if err != nil {
		return err
	}
	if votes < len(n.election.cfg.Voters)/2+1 {
		return E(Unavailable, "voting majority unavailable")
	}
	return nil
}
func (n *Node) InstallConsensusSnapshot(ctx context.Context, r ConsensusSnapshot) (AppendReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return AppendReply{}, err
	}
	if err := n.consensusAvailableLocked(r.Group, r.Configuration, r.Leader); err != nil {
		return AppendReply{}, err
	}
	if r.Epoch < n.image.Epoch {
		return n.appendReplyLocked(false, 0), nil
	}
	if r.Leader == n.options.ID {
		return AppendReply{}, E(Invalid, "self snapshot request")
	}
	if err := n.stepDownLocked(r.Epoch, r.Leader); err != nil {
		return AppendReply{}, err
	}
	c := r.Checkpoint
	if c.Streamed {
		return AppendReply{}, E(Invalid, "inline consensus checkpoint required")
	}
	if c.Index <= n.image.Commit {
		d, ok := n.digestAt(c.Index)
		if c.Index < n.image.Base || (ok && d == c.Digest) {
			return n.appendReplyLocked(true, n.image.Commit), nil
		}
		return AppendReply{}, E(Conflict, "snapshot differs from committed history")
	}
	meta := n.image.metadata()
	meta.Commit = c.Index
	state := LogState{Metadata: meta, Checkpoint: c}
	// A delayed snapshot must not discard matching entries already acknowledged
	// to the current leader. Those entries may have committed elsewhere while
	// this receiver was still consuming the older snapshot stream.
	if d, ok := n.digestAt(c.Index); ok && d == c.Digest && c.Index < n.last() {
		suffix, err := n.readEntries(c.Index+1, n.last()+1)
		if err != nil {
			return AppendReply{}, err
		}
		state.Entries = suffix
	}
	if err := ValidateLogState(state); err != nil {
		return AppendReply{}, err
	}
	image := imageFromLog(state)
	m, err := n.replay(image)
	if err != nil {
		return AppendReply{}, err
	}
	if err = n.options.LogStore.Install(state); err != nil {
		discardMachine(m)
		n.log(slog.LevelError, "replication.snapshot_install_failed", "epoch", r.Epoch, "checkpoint", c.Index, "error", err)
		n.failed = err
		return AppendReply{}, err
	}
	discardMachine(n.machine)
	n.machine = m
	n.image = image
	n.tail = c.Index + uint64(len(state.Entries))
	n.persisted = n.tail
	if n.indexed {
		n.image.Entries = nil
	}
	n.persistedMeta = meta
	n.clearCache()
	n.log(slog.LevelInfo, "replication.snapshot_installed", "epoch", r.Epoch, "leader", r.Leader, "checkpoint", c.Index)
	return n.appendReplyLocked(true, c.Index), nil
}
func (n *Node) quorumCheckpoint(ctx context.Context) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.election.transferring {
		return E(Unavailable, "leadership transfer in progress")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.available(); err != nil {
		return err
	}
	index := n.image.Commit
	if index == n.image.Base {
		return nil
	}
	term, err := n.epochAtLocked(index)
	if err != nil {
		return err
	}
	d, _ := n.digestAt(index)
	snapshot, err := n.machine.Snapshot()
	if err != nil {
		return err
	}
	var suffix []Entry
	if index < n.last() {
		suffix, err = n.readEntries(index+1, n.last()+1)
		if err != nil {
			return err
		}
	}
	state := LogState{Metadata: n.image.metadata(), Checkpoint: Checkpoint{Index: index, Epoch: term, Digest: d, State: snapshot, Checksum: StateChecksum(snapshot)}, Entries: suffix}
	if err = n.options.LogStore.Install(state); err != nil {
		n.log(slog.LevelError, "replication.checkpoint_failed", "epoch", n.image.Epoch, "checkpoint", index, "error", err)
		n.failed = err
		return err
	}
	n.image = imageFromLog(state)
	n.tail = index + uint64(len(suffix))
	n.persisted = n.tail
	n.persistedMeta = state.Metadata
	n.clearCache()
	if n.indexed {
		n.image.Entries = nil
	}
	n.log(slog.LevelInfo, "replication.checkpoint_created", "epoch", n.image.Epoch, "checkpoint", index, "retained_entries", len(suffix))
	return nil
}

// InstallConsensusSnapshotStream validates membership before consuming payload,
// then rechecks the term on installation. Large snapshots do not occupy JSON
// frames; application machines without streaming snapshots still materialize
// their state in memory, as required by the StateMachine interface.
func (n *Node) InstallConsensusSnapshotStream(ctx context.Context, r ConsensusSnapshot, reader io.Reader) (AppendReply, error) {
	n.mu.Lock()
	if err := n.consensusAvailableLocked(r.Group, r.Configuration, r.Leader); err != nil {
		n.mu.Unlock()
		return AppendReply{}, err
	}
	if r.Epoch < n.image.Epoch {
		reply := n.appendReplyLocked(false, 0)
		n.mu.Unlock()
		return reply, nil
	}
	if r.Leader == n.options.ID {
		n.mu.Unlock()
		return AppendReply{}, E(Invalid, "self snapshot request")
	}
	if !r.Checkpoint.Streamed || r.Checkpoint.State != nil || r.Checkpoint.Size <= 0 || r.Checkpoint.Size > 1<<30 {
		n.mu.Unlock()
		return AppendReply{}, E(Invalid, "invalid consensus snapshot stream")
	}
	if n.options.Recovery.MaxBytes > 0 && uint64(r.Checkpoint.Size) > n.options.Recovery.MaxBytes {
		n.mu.Unlock()
		return AppendReply{}, ErrRecoveryBudget
	}
	if err := n.stepDownLocked(r.Epoch, r.Leader); err != nil {
		n.mu.Unlock()
		return AppendReply{}, err
	}
	n.mu.Unlock()
	data, err := readCheckpointBytes(contextReader{ctx: ctx, r: reader}, r.Checkpoint)
	if err != nil {
		return AppendReply{}, err
	}
	r.Checkpoint.State = data
	r.Checkpoint.Streamed = false
	r.Checkpoint.Size = 0
	return n.InstallConsensusSnapshot(ctx, r)
}
