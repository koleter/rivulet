// Command controllers demonstrates the root package against a small persistent
// application service. These adapters are NOT replication.Node instances:
// running consensus groups must use TransferLeadership and fixed voters.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"time"

	c "github.com/koleter/rivulet"
)

var replyLost = errors.New("demo: reply lost after durable effect")

// service persists both its write gate and application data. Fencing changes
// the gate checked by write; it is more than removing a node from routing.
type service struct {
	StatusImage c.Status
	Value       int
	Blocked     bool
	store       c.StateStore
	loseReply   bool
	topology    c.TopologyStore
}

func (s *service) save() error {
	b, e := json.Marshal(s)
	if e != nil {
		return e
	}
	return s.store.Save(b)
}
func (s *service) Status() c.Status { return s.StatusImage }
func (s *service) write(delta int) error {
	if s.Blocked || !s.StatusImage.Available || s.StatusImage.Role != c.Primary {
		return fmt.Errorf("writes fenced on %s", s.StatusImage.ID)
	}
	s.Value += delta
	s.StatusImage.Committed++
	return s.save()
}
func (s *service) ChangeRole(epoch uint64, role c.Role, required uint64) error {
	if epoch < s.StatusImage.Epoch || s.StatusImage.Committed < required {
		return fmt.Errorf("invalid role/commit transition")
	}
	s.StatusImage.Epoch = epoch
	s.StatusImage.Role = role
	if s.topology != nil {
		t, err := s.topology.Snapshot(context.Background())
		if err != nil {
			return err
		}
		ticket, err := t.Groups[s.StatusImage.Group].Ticket(s.StatusImage.ID)
		if err != nil {
			return err
		}
		s.StatusImage.Role = c.Maintenance
		s.StatusImage.ControlRole = role
		s.StatusImage.ControlReady = true
		s.StatusImage.SwitchID = ticket.ID()
		s.StatusImage.Available = false
		s.Blocked = true
	}
	if err := s.save(); err != nil {
		return err
	}
	if s.loseReply {
		s.loseReply = false
		return replyLost
	}
	return nil
}

func (s *service) ReleaseSwitch(ctx context.Context, t c.SwitchTicket) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.StatusImage.SwitchID != t.ID() || s.StatusImage.Epoch != t.Epoch || s.StatusImage.ControlRole != t.Role {
		return fmt.Errorf("switch ticket differs")
	}
	s.StatusImage.Role = t.Role
	s.StatusImage.Available = true
	s.StatusImage.SwitchID = ""
	s.StatusImage.ControlReady = false
	s.StatusImage.ControlRole = ""
	s.Blocked = false
	return s.save()
}

type application struct{ nodes map[string]*service }

// Discard live service state and read the durable images before resuming an
// operation whose effect was saved but whose reply was lost.
func (a application) reopen() error {
	for id, old := range a.nodes {
		b, err := old.store.Load()
		if err != nil {
			return err
		}
		s := &service{store: old.store, topology: old.topology}
		if err = json.Unmarshal(b, s); err != nil {
			return err
		}
		if s.StatusImage.ID != id {
			return fmt.Errorf("persisted service identity differs")
		}
		a.nodes[id] = s
	}
	return nil
}

func (a application) Fence(ctx context.Context, id string, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s := a.nodes[id]
	if s == nil || s.StatusImage.Epoch > epoch {
		return fmt.Errorf("invalid fence")
	}
	s.Blocked = true
	s.StatusImage.Available = false
	return s.save()
}
func (a application) Quarantine(_ context.Context, p c.RejoinPlan) error {
	s := a.nodes[p.Node]
	s.Blocked = true
	s.StatusImage.Role = c.Recovering
	s.StatusImage.Epoch = p.Epoch
	return s.save()
}
func (a application) Synchronize(_ context.Context, p c.RejoinPlan) (c.RejoinEvidence, error) {
	s, source := a.nodes[p.Node], a.nodes[p.Source]
	if !s.Blocked || source.StatusImage.Role != c.Primary {
		return c.RejoinEvidence{}, fmt.Errorf("unsafe recovery")
	}
	s.Value = source.Value
	s.StatusImage.Committed = source.StatusImage.Committed
	if e := s.save(); e != nil {
		return c.RejoinEvidence{}, e
	}
	return c.RejoinEvidence{Committed: s.StatusImage.Committed, Digest: fmt.Sprint(s.Value), Persistent: true}, nil
}
func (a application) Activate(_ context.Context, p c.RejoinPlan, e c.RejoinEvidence) error {
	s := a.nodes[p.Node]
	if s.StatusImage.Committed != e.Committed || fmt.Sprint(s.Value) != e.Digest {
		return fmt.Errorf("recovery evidence differs")
	}
	s.StatusImage.Role = c.Follower
	s.StatusImage.Available = true
	s.Blocked = false
	return s.save()
}

type placement struct {
	application
	store     c.TopologyStore
	loseReply bool
}

func (p *placement) Prepare(_ context.Context, o c.PlacementOperation) error {
	source := p.nodes[o.Before.Primary]
	for _, id := range o.Plan.Members() {
		if !c.Contains(o.OldMembers(), id) {
			s := p.nodes[id]
			s.Blocked = true
			s.StatusImage.Available = false
			s.Value = source.Value
			s.StatusImage.Committed = source.StatusImage.Committed
			if err := s.save(); err != nil {
				return err
			}
		}
	}
	return nil
}
func (*placement) Quiesce(context.Context, string) error { return nil } // synchronous example: no queued copy workers
func (p *placement) Freeze(_ context.Context, o c.PlacementOperation) (uint64, error) {
	source := p.nodes[o.Before.Primary]
	source.Blocked = true
	if err := source.save(); err != nil {
		return 0, err
	}
	for _, id := range o.Plan.Members() {
		s := p.nodes[id]
		s.Blocked = true
		s.Value = source.Value
		s.StatusImage.Committed = source.StatusImage.Committed
		if err := s.save(); err != nil {
			return 0, err
		}
	}
	return source.StatusImage.Committed, nil
}
func (p *placement) Configure(_ context.Context, o c.PlacementOperation) error {
	for _, id := range append(o.OldMembers(), o.Plan.Members()...) {
		s := p.nodes[id]
		s.Blocked = true
		s.StatusImage.Role = o.TargetRole(id)
		s.StatusImage.Epoch = o.Plan.ExpectedEpoch + 1
		if err := s.save(); err != nil {
			return err
		}
	}
	if p.loseReply {
		p.loseReply = false
		return replyLost
	}
	return nil
}
func (p *placement) Publish(ctx context.Context, o c.PlacementOperation) error {
	t, e := p.store.Snapshot(ctx)
	if e != nil {
		return e
	}
	if t.Groups[o.Plan.Group].LastChangeID != o.Plan.ID {
		return fmt.Errorf("publication receipt missing")
	}
	return nil
}
func (p *placement) Finish(_ context.Context, o c.PlacementOperation) error {
	for _, id := range o.Plan.Members() {
		s := p.nodes[id]
		s.Blocked = false
		s.StatusImage.Available = true
		if err := s.save(); err != nil {
			return err
		}
	}
	return nil
}

func newApplication(dir, group string) (application, error) {
	a := application{nodes: map[string]*service{}}
	for _, id := range []string{"n1", "n2", "n3", "n4"} {
		store, err := c.OpenFileStore(c.FileStoreOptions{Path: filepath.Join(dir, group+"-"+id+".state")})
		if err != nil {
			return a, err
		}
		role := c.Follower
		if id == "n1" {
			role = c.Primary
		}
		s := &service{store: store, StatusImage: c.Status{ID: id, Group: group, Role: role, Epoch: 1, Committed: 1, Persistent: true, Available: true}, Value: 42}
		if err = s.save(); err != nil {
			return a, err
		}
		a.nodes[id] = s
	}
	return a, nil
}
func openTopology(path string) (*c.StoredTopology, error) {
	f, e := c.OpenFileStore(c.FileStoreOptions{Path: path})
	if e != nil {
		return nil, e
	}
	return c.NewStoredTopology(c.TopologyOptions{Store: f})
}
func initialTopology() c.Topology {
	policy := c.ReplicationPolicy{Kind: "all", Condition: "durable"}
	t := c.Topology{Format: 1, Revision: 1, Nodes: map[string]c.NodeInfo{}, Groups: map[string]c.GroupInfo{"g": {ID: "g", Primary: "n1", Followers: []string{"n2", "n3"}, Epoch: 1, RequireDurable: true, Policy: &policy}}, Rejoins: map[string]c.RejoinOperation{}}
	for _, id := range []string{"n1", "n2", "n3", "n4"} {
		t.Nodes[id] = c.NodeInfo{ID: id, Endpoint: "application://" + id}
	}
	return t
}
func request(a application) c.Switch {
	return c.Switch{Group: "g", OldPrimary: "n1", Epoch: 1, Candidates: []c.Candidate{{ID: "n2", Committed: 1, Healthy: true, Priority: 0}, {ID: "n3", Committed: 1, Healthy: true, Priority: 1}}, Targets: map[string]c.Target{"n1": a.nodes["n1"], "n2": a.nodes["n2"], "n3": a.nodes["n3"]}}
}
func evidence(a application) c.AllSurvivors {
	return c.AllSurvivors{Followers: map[string]func(context.Context) (c.Status, error){"n2": func(context.Context) (c.Status, error) { return a.nodes["n2"].Status(), nil }, "n3": func(context.Context) (c.Status, error) { return a.nodes["n3"].Status(), nil }}}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "rivulet-controllers-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	// Demonstrate process-local ownership; the manager demo uses FileOwnership.
	ctx, release, err := c.AcquireManagement(ctx, c.NewMemoryOwnership())
	if err != nil {
		return err
	}
	defer release()
	for _, mode := range []string{"manual", "planned", "automatic"} {
		a, e := newApplication(dir, mode)
		if e != nil {
			return e
		}
		authorityFile, e := c.OpenFileStore(c.FileStoreOptions{Path: filepath.Join(dir, mode+"-authority")})
		if e != nil {
			return e
		}
		base := c.ManualFenced{Fencer: a, Authority: &c.DurableAuthority{Store: authorityFile}, Promotion: c.Priority{}, Evidence: evidence(a)}
		var controller c.FailoverController = base
		if mode == "planned" {
			controller = c.Planned{ManualFenced: base, Drain: func(_ context.Context, id string) error { s := a.nodes[id]; s.Blocked = true; return s.save() }, CatchUp: func(_ context.Context, s c.Switch) (c.Switch, error) { return s, nil }}
		}
		if mode == "automatic" {
			a.nodes["n1"].StatusImage.Available = false
			controller = c.AutomaticFenced{ManualFenced: base, Detector: c.Heartbeat{Attempts: 2, Timeout: time.Second, Probe: func(context.Context, string) error {
				if a.nodes["n1"].StatusImage.Available {
					return nil
				}
				return fmt.Errorf("offline")
			}}}
		}
		s := request(a)
		s.Group = mode
		for _, n := range a.nodes {
			n.StatusImage.Group = mode
		}
		id, e := controller.Switch(ctx, s)
		if e != nil {
			return e
		}
		if e = a.nodes["n1"].write(100); e == nil {
			return fmt.Errorf("old primary accepted a write")
		}
		if e = a.nodes[id].write(1); e != nil {
			return e
		}
		restarted := c.DurableAuthority{Store: authorityFile}
		if _, e = restarted.Acquire(ctx, mode, 1); e == nil {
			return fmt.Errorf("authority lost epoch")
		}
		fmt.Printf("%s primary=%s epoch=2 old-primary-write=rejected\n", mode, id)
	}
	// Managed switch persists its intent before role changes. Lose a reply after
	// the role was saved, reopen the store, and resume rather than start over.
	a, err := newApplication(dir, "g")
	if err != nil {
		return err
	}
	path := filepath.Join(dir, "topology.state")
	store, err := openTopology(path)
	if err != nil {
		return err
	}
	if err = store.CompareAndSwap(ctx, 0, initialTopology()); err != nil {
		return err
	}
	for _, id := range []string{"n2", "n3"} {
		a.nodes[id].topology = store
	}
	a.nodes["n2"].loseReply = true
	m := c.ManagedFailover{Store: store, Fencer: a, Promotion: c.CommittedPrefix{}, Evidence: evidence(a)}
	if _, err = m.Switch(ctx, request(a)); !errors.Is(err, replyLost) {
		return fmt.Errorf("expected durable role reply loss: %v", err)
	}
	if err = a.reopen(); err != nil {
		return err
	}
	store, err = openTopology(path)
	if err != nil {
		return err
	}
	m.Store = store
	for _, id := range []string{"n2", "n3"} {
		a.nodes[id].topology = store
	}
	if _, err = m.Resume(ctx, "g", request(a).Targets); err != nil {
		return err
	}
	if _, err = m.Resume(ctx, "g", request(a).Targets); err != nil {
		return err
	}
	rejoin := c.RejoinController{Store: store, Fencer: a, Backend: a}
	if op, e := rejoin.Begin(ctx, "return-n1", "g", "n1"); e != nil || op.Stage != c.RejoinDone {
		return fmt.Errorf("rejoin: %+v %v", op, e)
	}
	if _, err = rejoin.Resume(ctx, "return-n1"); err != nil {
		return err
	}
	if a.nodes["n1"].Value != 42 || a.nodes["n1"].Status().Role != c.Follower {
		return fmt.Errorf("rejoin lost state")
	}
	for _, s := range a.nodes {
		s.topology = nil
	}
	fmt.Println("managed switch=restored maintenance=released rejoin=done value=42")
	// Relocate one whole group, with a second lost reply at configuration.
	t, err := store.Snapshot(ctx)
	if err != nil {
		return err
	}
	g := t.Groups["g"]
	backend := &placement{application: a, store: store, loseReply: true}
	pc := c.PlacementController{Store: store, Backend: backend}
	plan := c.PlacementPlan{ID: "move-g", Group: "g", Primary: "n2", Followers: []string{"n3", "n4"}, ExpectedEpoch: g.Epoch, Policy: *g.Policy}
	if _, err = pc.Begin(ctx, plan); !errors.Is(err, replyLost) {
		return fmt.Errorf("expected configuration reply loss: %v", err)
	}
	if err = a.reopen(); err != nil {
		return err
	}
	store, err = openTopology(path)
	if err != nil {
		return err
	}
	pc.Store = store
	backend.store = store
	if op, e := pc.Resume(ctx, plan.ID); e != nil || op.Stage != c.PlacementDone {
		return fmt.Errorf("placement: %+v %v", op, e)
	}
	if a.nodes["n4"].Value != 42 || !a.nodes["n1"].Blocked {
		return fmt.Errorf("placement failed to copy/fence members")
	}
	if err = a.nodes["n2"].write(1); err != nil {
		return err
	}
	t, err = store.Snapshot(ctx)
	if err != nil {
		return err
	}
	static, err := c.NewStaticTopology(t)
	if err != nil {
		return err
	}
	view, err := static.Snapshot(ctx)
	if err != nil {
		return err
	}
	view.Nodes["n1"] = c.NodeInfo{}
	view, err = static.Snapshot(ctx)
	if err != nil || view.Nodes["n1"].ID != "n1" {
		return fmt.Errorf("static topology was mutated: %v", err)
	}
	stale := c.CloneTopology(t)
	stale.Revision++
	if err = store.CompareAndSwap(ctx, t.Revision-1, stale); !errors.Is(err, c.ErrTopologyConflict) {
		return fmt.Errorf("stale revision accepted")
	}
	// A separate imbalanced topology supplies multiple plans, which are actually
	// executed through the same backend, not merely printed as a dry run.
	balanced := initialTopology()
	policy := *balanced.Groups["g"].Policy
	for _, id := range []string{"h", "i"} {
		balanced.Groups[id] = c.GroupInfo{ID: id, Primary: "n1", Followers: []string{"n2", "n3"}, Epoch: 1, Policy: &policy, RequireDurable: true}
	}
	before := c.CloneTopology(balanced)
	plans, err := c.PlanBalance(balanced, c.BalanceOptions{MaxMoves: 2, Weights: map[string]float64{"n4": 2}})
	if err != nil {
		return err
	}
	if len(plans) == 0 || !reflect.DeepEqual(before, balanced) {
		return fmt.Errorf("balance planning failed")
	}
	// Each group has its own application service instances, including its data.
	bs, err := openTopology(filepath.Join(dir, "balance.state"))
	if err != nil {
		return err
	}
	if err = bs.CompareAndSwap(ctx, 0, balanced); err != nil {
		return err
	}
	apps := map[string]application{}
	for _, p := range plans {
		app, ok := apps[p.Group]
		if !ok {
			app, err = newApplication(dir, "balance-"+p.Group)
			if err != nil {
				return err
			}
			for _, s := range app.nodes {
				s.StatusImage.Group = p.Group
			}
			apps[p.Group] = app
		}
		controller := c.PlacementController{Store: bs, Backend: &placement{application: app, store: bs}}
		if _, err = controller.Begin(ctx, p); err != nil {
			return err
		}
	}
	fmt.Printf("placement=done new-replica-value=42 balance-moves=%d stale-CAS=rejected\n", len(plans))
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
