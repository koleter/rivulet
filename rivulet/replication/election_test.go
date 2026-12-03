package replication_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
)

type electionNetwork struct {
	mu      sync.RWMutex
	nodes   map[string]*r.Node
	blocked map[string]bool
	fetches map[string]int
}
type electionLink struct {
	network  *electionNetwork
	from, to string
}

func (l electionLink) node(ctx context.Context) (*r.Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.network.mu.RLock()
	defer l.network.mu.RUnlock()
	n := l.network.nodes[l.to]
	if n == nil || l.network.blocked[l.from+">"+l.to] {
		return nil, fmt.Errorf("partition %s -> %s", l.from, l.to)
	}
	return n, nil
}
func (l electionLink) ProbeElection(ctx context.Context) (r.ElectionProbe, error) {
	n, e := l.node(ctx)
	if e != nil {
		return r.ElectionProbe{}, e
	}
	return n.ProbeElection(ctx)
}
func (l electionLink) RequestVote(ctx context.Context, in r.VoteRequest) (r.VoteReply, error) {
	n, e := l.node(ctx)
	if e != nil {
		return r.VoteReply{}, e
	}
	return n.RequestVote(ctx, in)
}
func (l electionLink) AppendEntries(ctx context.Context, in r.AppendRequest) (r.AppendReply, error) {
	n, e := l.node(ctx)
	if e != nil {
		return r.AppendReply{}, e
	}
	return n.AppendEntries(ctx, in)
}
func (l electionLink) FetchEntries(ctx context.Context, in r.FetchRequest) ([]r.Entry, error) {
	n, e := l.node(ctx)
	if e != nil {
		return nil, e
	}
	l.network.mu.Lock()
	l.network.fetches[l.from+">"+l.to]++
	l.network.mu.Unlock()
	return n.FetchEntries(ctx, in)
}
func (l electionLink) InstallConsensusSnapshot(ctx context.Context, in r.ConsensusSnapshot) (r.AppendReply, error) {
	n, e := l.node(ctx)
	if e != nil {
		return r.AppendReply{}, e
	}
	return n.InstallConsensusSnapshot(ctx, in)
}

type electionCluster struct {
	network *electionNetwork
	ids     []string
	paths   map[string]string
	options map[string]r.Options
}

func newElectionCluster(t *testing.T, count int, configure func(string, *r.Options)) *electionCluster {
	t.Helper()
	c := &electionCluster{network: &electionNetwork{nodes: map[string]*r.Node{}, blocked: map[string]bool{}, fetches: map[string]int{}}, paths: map[string]string{}, options: map[string]r.Options{}}
	for i := 0; i < count; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i+1))
	}
	dir := t.TempDir()
	for i, id := range c.ids {
		peers := map[string]r.ConsensusPeer{}
		for _, other := range c.ids {
			if id != other {
				peers[other] = electionLink{c.network, id, other}
			}
		}
		o := r.Options{ID: id, Group: "g", Epoch: 1, Role: rivulet.Follower, NewStateMachine: counter.New, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), BatchEntries: 2, Voters: c.ids, Peers: peers, Election: r.ElectionOptions{Priority: i, HeartbeatInterval: 20 * time.Millisecond, ElectionTimeout: 240 * time.Millisecond, RankDelay: 50 * time.Millisecond, Jitter: 20 * time.Millisecond, RPCTimeout: 60 * time.Millisecond, ReplicaSources: true}}
		if configure != nil {
			configure(id, &o)
		}
		c.options[id] = o
		c.paths[id] = filepath.Join(dir, id+".wal")
		c.start(t, id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.network.mu.RLock()
			n := c.network.nodes[id]
			c.network.mu.RUnlock()
			if n != nil {
				_ = n.Close()
			}
		}
	})
	return c
}
func (c *electionCluster) start(t *testing.T, id string) *r.Node {
	t.Helper()
	o := c.options[id]
	log, err := r.OpenFileLog(r.FileLogOptions{Path: c.paths[id]})
	if err != nil {
		t.Fatal(err)
	}
	o.LogStore = log
	n, err := r.New(o)
	if err != nil {
		_ = log.Close()
		t.Fatal(err)
	}
	c.network.mu.Lock()
	c.network.nodes[id] = n
	c.network.mu.Unlock()
	return n
}
func (c *electionCluster) stop(id string) {
	c.network.mu.Lock()
	n := c.network.nodes[id]
	delete(c.network.nodes, id)
	c.network.mu.Unlock()
	if n != nil {
		_ = n.Close()
	}
}
func (c *electionCluster) partition(groups ...[]string) {
	c.network.mu.Lock()
	defer c.network.mu.Unlock()
	c.network.blocked = map[string]bool{}
	side := map[string]int{}
	for i, g := range groups {
		for _, id := range g {
			side[id] = i
		}
	}
	for _, from := range c.ids {
		for _, to := range c.ids {
			if side[from] != side[to] {
				c.network.blocked[from+">"+to] = true
			}
		}
	}
}
func (c *electionCluster) node(id string) *r.Node {
	c.network.mu.RLock()
	defer c.network.mu.RUnlock()
	return c.network.nodes[id]
}
func (c *electionCluster) leader(t *testing.T, ids []string) *r.Node {
	t.Helper()
	var chosen *r.Node
	eventually(t, 5*time.Second, func() bool {
		found := 0
		for _, id := range ids {
			if n := c.node(id); n != nil && n.Status().Role == rivulet.Primary {
				chosen = n
				found++
			}
		}
		if found != 1 {
			return false
		}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err := chosen.Query(ctx, []byte("value"))
		return err == nil
	})
	return chosen
}
func eventually(t *testing.T, timeout time.Duration, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition did not become true")
}
func electionWrite(t *testing.T, n *r.Node, id string, delta int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := n.Execute(ctx, payload(id, delta)); err != nil {
		t.Fatal(err)
	}
}

func TestAutomaticElectionPartitionFailoverAndRestart(t *testing.T) {
	c := newElectionCluster(t, 3, nil)
	old := c.leader(t, c.ids)
	electionWrite(t, old, "first", 1)
	oldID := old.Status().ID
	others := []string{}
	for _, id := range c.ids {
		if id != oldID {
			others = append(others, id)
		}
	}
	c.partition([]string{oldID}, others)
	// A locally appended uncommitted intent must not be acknowledged or survive
	// as a committed mutation after the majority elects another leader.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	if _, err := old.Execute(ctx, payload("isolated", 1000)); err == nil {
		t.Fatal("minority acknowledged a write")
	}
	cancel()
	next := c.leader(t, others)
	electionWrite(t, next, "second", 2)
	ctx, cancel = context.WithTimeout(context.Background(), 80*time.Millisecond)
	if _, err := old.Query(ctx, []byte("value")); err == nil {
		t.Fatal("isolated primary served a linearizable read")
	}
	cancel()
	c.stop(oldID)
	restarted := c.start(t, oldID)
	if restarted.Status().Role != rivulet.Follower {
		t.Fatal("restarted node resumed stale primary role")
	}
	c.partition(c.ids)
	eventually(t, 4*time.Second, func() bool { return restarted.Status().Committed >= next.Status().Committed })
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result, err := next.Query(ctx, []byte("value"))
	if err != nil {
		t.Fatal(err)
	}
	if string(result.Data) != "{\"Value\":3}" {
		t.Fatal("uncommitted minority write became visible", string(result.Data))
	}
	if _, err = restarted.Read(ctx, []byte("value"), 0); err == nil {
		t.Fatal("follower exposed a stale strong read")
	}
}

func TestElectionVoteSurvivesRestartAndRejectsStaleLog(t *testing.T) {
	c := newElectionCluster(t, 3, nil)
	leader := c.leader(t, c.ids)
	electionWrite(t, leader, "entry", 4)
	id := leader.Status().ID
	other := []string{}
	for _, v := range c.ids {
		if v != id {
			other = append(other, v)
		}
	}
	c.partition([]string{id}, other)
	probe, err := leader.ProbeElection(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	stale := r.VoteRequest{Group: "g", Configuration: probe.Configuration, Candidate: other[0], Epoch: probe.Epoch + 10}
	reply, err := leader.RequestVote(context.Background(), stale)
	if err != nil || reply.Granted {
		t.Fatal("stale candidate received vote", reply, err)
	}
	// Empty follower's persistent vote is enough to exercise recovery independently
	// of a newly elected leader's changing log.
	c.stop(id)
	// Use the restarted committed log's own tail digest obtained from its snapshot.
	n := c.start(t, id)
	status := n.Status()
	snapshot, err := n.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var image struct{ Entries []r.Entry }
	if err = json.Unmarshal(snapshot, &image); err != nil {
		t.Fatal(err)
	}
	tail := image.Entries[len(image.Entries)-1]
	vote := r.VoteRequest{Group: "g", Configuration: status.Configuration, Candidate: other[0], Epoch: status.Epoch + 10, LastLogEpoch: tail.Epoch, LastLogIndex: tail.LSN, LastDigest: tail.Digest}
	reply, err = n.RequestVote(context.Background(), vote)
	if err != nil || !reply.Granted {
		t.Fatal(reply, err)
	}
	c.stop(id)
	n = c.start(t, id)
	vote.Candidate = other[1]
	reply, err = n.RequestVote(context.Background(), vote)
	if err != nil || reply.Granted {
		t.Fatal("double vote after restart", reply, err)
	}
}

func TestEvenVotingGroupRequiresStrictMajority(t *testing.T) {
	c := newElectionCluster(t, 4, nil)
	leader := c.leader(t, c.ids)
	id := leader.Status().ID
	left := []string{id}
	right := []string{}
	for _, v := range c.ids {
		if v == id {
			continue
		}
		if len(left) < 2 {
			left = append(left, v)
		} else {
			right = append(right, v)
		}
	}
	c.partition(left, right)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := leader.Execute(ctx, payload("half", 1)); err == nil {
		t.Fatal("half the voters committed")
	}
	time.Sleep(600 * time.Millisecond)
	for _, v := range c.ids {
		if c.node(v).Status().Role == rivulet.Primary {
			t.Fatal("half partition retained or elected a primary", v)
		}
	}
}

func TestFixedAcknowledgementsDoNotWeakenQuorum(t *testing.T) {
	c := newElectionCluster(t, 3, func(_ string, o *r.Options) { o.AckPolicy = r.Fixed{Nodes: []string{"n1", "n2", "n3"}, Required: 3} })
	leader := c.leader(t, c.ids)
	id := leader.Status().ID
	excluded := "n3"
	if excluded == id {
		excluded = "n2"
	}
	alive := []string{}
	for _, v := range c.ids {
		if v != excluded {
			alive = append(alive, v)
		}
	}
	c.partition(alive, []string{excluded})
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	if _, err := leader.Execute(ctx, payload("fixed", 1)); err == nil {
		t.Fatal("returned before every required fixed node acknowledged")
	}
	cancel()
	c.partition(c.ids)
	electionWrite(t, leader, "fixed", 1) // same request ID retains one application effect
}

func TestFollowerSourceAndCompactedCatchup(t *testing.T) {
	c := newElectionCluster(t, 3, func(id string, o *r.Options) {
		if id == "n2" {
			o.BatchEntries = 1
		} else {
			o.BatchEntries = 3
		}
	})
	leader := c.leader(t, c.ids)
	id := leader.Status().ID
	followers := []string{}
	for _, v := range c.ids {
		if v != id {
			followers = append(followers, v)
		}
	}
	slow, source := followers[0], followers[1]
	c.network.mu.Lock()
	c.network.blocked[id+">"+slow] = true
	c.network.mu.Unlock()
	for i := 0; i < 5; i++ {
		electionWrite(t, leader, fmt.Sprint("batch", i), 1)
	}
	c.network.mu.Lock()
	delete(c.network.blocked, id+">"+slow)
	c.network.mu.Unlock()
	eventually(t, 3*time.Second, func() bool {
		c.network.mu.RLock()
		f := c.network.fetches[slow+">"+source]
		c.network.mu.RUnlock()
		return f > 0 && c.node(slow).Status().Committed >= leader.Status().Committed
	})
	c.partition([]string{id, source}, []string{slow})
	electionWrite(t, leader, "checkpoint", 2)
	if err := leader.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.partition(c.ids)
	eventually(t, 3*time.Second, func() bool {
		return c.node(slow).Status().Checkpoint > 0 && c.node(slow).Status().Committed >= leader.Status().Committed
	})
}

func TestElectionOptionsRejectUnsafeConfigurations(t *testing.T) {
	log, err := r.OpenFileLog(r.FileLogOptions{Path: filepath.Join(t.TempDir(), "log")})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	base := r.Options{ID: "n1", Group: "g", Epoch: 1, Role: rivulet.Follower, LogStore: log, NewStateMachine: counter.New, Voters: []string{"n1"}}
	tests := []func(*r.Options){
		func(o *r.Options) { o.LogStore = r.NewMemoryLog() },
		func(o *r.Options) { o.AckCondition = r.Received{} },
		func(o *r.Options) { o.TimeoutPolicy = r.Degrade{To: r.Count(0)} },
		func(o *r.Options) { o.Voters = []string{"n1", "n1"} },
	}
	for _, change := range tests {
		o := base
		change(&o)
		if n, err := r.New(o); err == nil {
			_ = n.Close()
			t.Fatal("unsafe election configuration accepted")
		}
	}
}

func TestFixedDestinationsAndConfirmationSet(t *testing.T) {
	f1 := makeNode(t, r.Options{ID: "f1", Group: "counter", Epoch: 1, Role: rivulet.Follower})
	f2 := makeNode(t, r.Options{ID: "f2", Group: "counter", Epoch: 1, Role: rivulet.Follower})
	f3 := makeNode(t, r.Options{ID: "f3", Group: "counter", Epoch: 1, Role: rivulet.Follower})
	p := makeNode(t, r.Options{ID: "p", Group: "counter", Epoch: 1, Role: rivulet.Primary, Members: []string{"f1", "f2", "f3"}, Peers: map[string]r.ConsensusPeer{"f1": f1, "f2": f2, "f3": f3}, ReplicationTargets: []string{"f1", "f2"}, AckPolicy: r.Fixed{Nodes: []string{"f1", "f2"}}, AckCondition: r.Applied{}})
	if _, err := p.Execute(context.Background(), payload("targets", 1)); err != nil {
		t.Fatal(err)
	}
	if f1.Status().Committed != 1 || f2.Status().Committed != 1 || f3.Status().Last != 0 {
		t.Fatal("fixed replication destinations not respected")
	}
}

func TestConsensusRejectsManualBypassesAndChangedMembership(t *testing.T) {
	c := newElectionCluster(t, 3, nil)
	leader := c.leader(t, c.ids)
	electionWrite(t, leader, "guard", 1)
	if err := leader.ChangeRole(leader.Status().Epoch+1, rivulet.Primary, 0); err == nil {
		t.Fatal("manual promotion bypassed consensus")
	}
	if _, err := leader.Sync(context.Background(), r.Frame{}); err == nil {
		t.Fatal("ordinary replication bypassed consensus")
	}
	if _, err := leader.FreezeConfiguration(context.Background(), "unsafe", leader.Status().Epoch); err == nil {
		t.Fatal("placement freeze truncated a consensus log")
	}
	if err := leader.Install(context.Background(), []byte("{}")); err == nil {
		t.Fatal("ordinary snapshot bypassed consensus")
	}
	id := leader.Status().ID
	c.stop(id)
	o := c.options[id]
	o.Voters = []string{id}
	o.Peers = nil
	log, err := r.OpenFileLog(r.FileLogOptions{Path: c.paths[id]})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	o.LogStore = log
	if node, err := r.New(o); err == nil {
		_ = node.Close()
		t.Fatal("changed voting configuration reopened a consensus log")
	}
}

func TestDelayedConsensusSnapshotPreservesAcknowledgedSuffix(t *testing.T) {
	c := newElectionCluster(t, 3, nil)
	leader := c.leader(t, c.ids)
	id := leader.Status().ID
	others := []string{}
	for _, v := range c.ids {
		if v != id {
			others = append(others, v)
		}
	}
	slow, source := c.node(others[0]), c.node(others[1])
	eventually(t, time.Second, func() bool { return slow.Status().Committed >= leader.Status().Committed })
	initial, err := slow.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var old struct{ Entries []r.Entry }
	if err = json.Unmarshal(initial, &old); err != nil {
		t.Fatal(err)
	}
	previous := old.Entries[len(old.Entries)-1]
	c.network.mu.Lock()
	c.network.blocked[id+">"+others[0]] = true
	c.network.mu.Unlock()
	electionWrite(t, leader, "snapshot-prefix", 1)
	if err = leader.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkpoint, err := leader.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var image struct {
		Base, BaseEpoch          uint64
		BaseDigest, BaseChecksum string
		BaseState                []byte
	}
	if err = json.Unmarshal(checkpoint, &image); err != nil {
		t.Fatal(err)
	}
	electionWrite(t, leader, "suffix-after-snapshot", 2)
	state := leader.Status()
	entries, err := source.FetchEntries(context.Background(), r.FetchRequest{Group: "g", Configuration: state.Configuration, First: previous.LSN + 1, End: state.Last + 1})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := slow.AppendEntries(context.Background(), r.AppendRequest{Group: "g", Configuration: state.Configuration, Leader: id, Epoch: state.Epoch, PreviousIndex: previous.LSN, PreviousEpoch: previous.Epoch, PreviousDigest: previous.Digest, Entries: entries, Commit: previous.LSN})
	if err != nil || !reply.Success {
		t.Fatal(reply, err)
	}
	snapshot := r.ConsensusSnapshot{Group: "g", Configuration: state.Configuration, Leader: id, Epoch: state.Epoch, Checkpoint: r.Checkpoint{Index: image.Base, Epoch: image.BaseEpoch, Digest: image.BaseDigest, Checksum: image.BaseChecksum, State: image.BaseState}}
	reply, err = slow.InstallConsensusSnapshot(context.Background(), snapshot)
	if err != nil || !reply.Success {
		t.Fatal(reply, err)
	}
	if slow.Status().Last != state.Last {
		t.Fatal("delayed snapshot discarded an already acknowledged log suffix")
	}
}

func (l electionLink) RequestLeadership(ctx context.Context, in r.LeadershipTransfer) error {
	n, e := l.node(ctx)
	if e != nil {
		return e
	}
	return n.RequestLeadership(ctx, in)
}

func TestDefaultRuntimeElectsWithoutEnableConfiguration(t *testing.T) {
	log, err := r.OpenFileLog(r.FileLogOptions{Path: filepath.Join(t.TempDir(), "default.wal")})
	if err != nil {
		t.Fatal(err)
	}
	node, err := r.New(r.Options{ID: "single", Group: "g", LogStore: log, NewStateMachine: counter.New, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		_ = log.Close()
		t.Fatal(err)
	}
	defer node.Close()
	eventually(t, 3*time.Second, func() bool { return node.Status().Role == rivulet.Primary })
	electionWrite(t, node, "default", 1)
}

func TestControlledTransferAndSubsequentAutomaticFailover(t *testing.T) {
	c := newElectionCluster(t, 3, nil)
	old := c.leader(t, c.ids)
	oldID := old.Status().ID
	others := []string{}
	for _, id := range c.ids {
		if id != oldID {
			others = append(others, id)
		}
	}
	target := others[0]
	c.network.mu.Lock()
	c.network.blocked[oldID+">"+target] = true
	c.network.mu.Unlock()
	electionWrite(t, old, "before-transfer", 1)
	c.network.mu.Lock()
	delete(c.network.blocked, oldID+">"+target)
	c.network.mu.Unlock()
	epoch := old.Status().Epoch
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if err := old.TransferLeadership(ctx, target); err != nil {
		t.Fatal(err)
	}
	next := c.node(target)
	if next.Status().Role != rivulet.Primary || next.Status().Epoch <= epoch || old.Status().Role != rivulet.Follower {
		t.Fatal("controlled handoff did not complete", old.Status(), next.Status())
	}
	electionWrite(t, next, "after-transfer", 2)
	if _, err := old.Execute(ctx, payload("stale-primary", 100)); err == nil {
		t.Fatal("old primary accepted write after handoff")
	}
	if err := next.TransferLeadership(ctx, target); err != nil {
		t.Fatal("idempotent self handoff", err)
	}
	if err := next.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	survivors := []string{}
	for _, id := range c.ids {
		if id != target {
			survivors = append(survivors, id)
		}
	}
	c.partition([]string{target}, survivors)
	elected := c.leader(t, survivors)
	electionWrite(t, elected, "after-failure", 4)
	result, err := elected.Query(ctx, []byte("value"))
	if err != nil || string(result.Data) != "{\"Value\":7}" {
		t.Fatal(string(result.Data), err)
	}
	c.stop(target)
	restarted := c.start(t, target)
	c.partition(c.ids)
	eventually(t, 2*time.Second, func() bool { return restarted.Status().Committed >= elected.Status().Committed })

}

func TestFailedTransferDoesNotDisableAutomaticRuntime(t *testing.T) {
	c := newElectionCluster(t, 3, nil)
	leader := c.leader(t, c.ids)
	id := leader.Status().ID
	others := []string{}
	for _, v := range c.ids {
		if v != id {
			others = append(others, v)
		}
	}
	if err := leader.TransferLeadership(context.Background(), "missing"); err == nil {
		t.Fatal("unknown transfer target accepted")
	}
	target := others[0]
	alive := []string{id, others[1]}
	c.partition(alive, []string{target})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	if err := leader.TransferLeadership(ctx, target); err == nil {
		t.Fatal("offline transfer target became primary")
	}
	cancel()
	electionWrite(t, leader, "after-failed-transfer", 3)
	c.partition(c.ids)
	eventually(t, time.Second, func() bool { return c.node(target).Status().Epoch == leader.Status().Epoch })
	state := c.node(target).Status()
	forged := r.LeadershipTransfer{Group: "g", Configuration: state.Configuration, Leader: id, Target: target, Epoch: state.Epoch, Index: 999, Digest: "missing-proof"}
	if err := c.node(target).RequestLeadership(context.Background(), forged); err == nil {
		t.Fatal("uncommitted transfer forced an election")
	}
}

func TestControllerCanCancelWhileWaitingForProposalDrain(t *testing.T) {
	c := newElectionCluster(t, 3, func(_ string, o *r.Options) { o.AckPolicy = r.All{}; o.TimeoutPolicy = r.Wait{} })
	leader := c.leader(t, c.ids)
	id := leader.Status().ID
	others := []string{}
	for _, v := range c.ids {
		if v != id {
			others = append(others, v)
		}
	}
	c.partition([]string{id, others[0]}, []string{others[1]})
	before := leader.Status().Last
	writeCtx, cancelWrite := context.WithCancel(context.Background())
	defer cancelWrite()
	done := make(chan struct{})
	go func() { _, _ = leader.Execute(writeCtx, payload("waiting-fixed-ack", 1)); close(done) }()
	eventually(t, time.Second, func() bool { return leader.Status().Last > before })
	transferCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := leader.TransferLeadership(transferCtx, others[0]); err == nil {
		t.Fatal("transfer ignored a canceled drain wait")
	}
	if time.Since(started) > time.Second {
		t.Fatal("controller deadline did not interrupt proposal drain")
	}
	cancelWrite()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("proposal did not release its gate")
	}
	c.partition(c.ids)
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	if err := leader.TransferLeadership(ctx, others[0]); err != nil {
		t.Fatal("handoff did not recover after canceled controller", err)
	}
}
