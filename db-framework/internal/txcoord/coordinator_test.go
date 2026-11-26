package txcoord_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	core "dbplan/framework/api"
	"dbplan/framework/internal/execution"
	txn "dbplan/framework/internal/txcoord"
	"dbplan/framework/internal/txcoord/native"
)

// This volatile executor is only a fault-injection test double; runtime uses the selected persistence and replication implementations.
type memory struct{ m *execution.Machine }

func (e memory) Execute(ctx context.Context, c core.Command) (core.Result, error) {
	if err := ctx.Err(); err != nil {
		return core.Result{}, err
	}
	return e.m.Apply(c), nil
}

type loseDecisionReply struct {
	core.Executor
	once sync.Once
}

func (e *loseDecisionReply) Execute(ctx context.Context, c core.Command) (core.Result, error) {
	r, err := e.Executor.Execute(ctx, c)
	if c.Op == "decide" {
		e.once.Do(func() { err = errors.New("lost reply AFTER durable decision") })
	}
	return r, err
}
func setup() (*txn.Coordinator, memory, memory, memory) {
	j, a, b := memory{execution.NewMachine()}, memory{execution.NewMachine()}, memory{execution.NewMachine()}
	c := &txn.Coordinator{Journal: j, Participants: map[string]txn.Participant{"a": &native.Participant{Name: "a", Backend: a}, "b": &native.Participant{Name: "b", Backend: b}}}
	return c, j, a, b
}
func request(id string) core.Request {
	return core.Request{ID: id, Branches: []core.Branch{{Participant: "b", Mutations: []core.Mutation{{Key: "b", Value: []byte("2")}}}, {Participant: "a", Mutations: []core.Mutation{{Key: "a", Value: []byte("1")}}}}}
}
func TestLostCommitDecisionReplyNeverRollsBack(t *testing.T) {
	c, j, a, b := setup()
	c.Journal = &loseDecisionReply{Executor: j}
	ctx := context.Background()
	_, err := c.Execute(ctx, request("lost"))
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.InDoubt {
		t.Fatalf("expected in_doubt, got %v", err)
	}
	for _, e := range []memory{a, b} {
		r := e.m.Apply(core.Command{Op: "get", Key: map[memory]string{a: "a", b: "b"}[e]})
		if r.Error == nil || r.Error.Code != core.Locked {
			t.Fatal("prepared lock released before decision recovery")
		}
	}
	recovered, err := c.Recover(ctx)
	if err != nil || len(recovered) != 1 || !recovered[0].Done || recovered[0].State != core.Committed {
		t.Fatalf("recovery: %+v %v", recovered, err)
	}
	if r := a.m.Apply(core.Command{Op: "get", Key: "a"}); r.Cell == nil || string(r.Cell.Value) != "1" {
		t.Fatal("commit lost")
	}
	if r := b.m.Apply(core.Command{Op: "get", Key: "b"}); r.Cell == nil || string(r.Cell.Value) != "2" {
		t.Fatal("commit lost")
	}
}
func TestConcurrentRecoveryCannotChangeDecision(t *testing.T) {
	c, j, a, b := setup()
	ctx := context.Background()
	r := request("race")
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%3 == 0 {
				_, _ = c.Recover(ctx)
			} else {
				_, _ = c.Execute(ctx, r)
			}
		}(i)
	}
	wg.Wait()
	if _, err := c.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := core.Call(ctx, j, core.Command{Op: "status", ID: r.ID})
	if err != nil {
		t.Fatal(err)
	}
	if !status.Record.Done || status.Record.State == core.Preparing {
		t.Fatal("recovery left transaction unresolved")
	}
	aCell := a.m.Apply(core.Command{Op: "get", Key: "a"})
	bCell := b.m.Apply(core.Command{Op: "get", Key: "b"})
	if aCell.Error != nil || bCell.Error != nil || aCell.Cell.Exists != bCell.Cell.Exists {
		t.Fatal("participants diverged")
	}
}

type rejecting struct {
	txn.Participant
	calls int
}

func (p *rejecting) Prepare(context.Context, string, core.Branch) error {
	p.calls++
	return core.E(core.Unsupported, "remote PREPARE not supported")
}
func TestOnDemandUnsupportedAndReusedID(t *testing.T) {
	c, j, a, _ := setup()
	ctx := context.Background()
	original := c.Participants["b"]
	remote := &rejecting{Participant: original}
	c.Participants["b"] = remote
	if remote.calls != 0 {
		t.Fatal("preflight call")
	}
	record, err := c.Execute(ctx, request("unsupported"))
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.Unsupported || remote.calls != 1 || !record.Done {
		t.Fatalf("on-demand unsupported: %+v %v calls=%d", record, err, remote.calls)
	}
	if r := a.m.Apply(core.Command{Op: "get", Key: "a"}); r.Error != nil || r.Cell.Exists {
		t.Fatal("prepared branch not rolled back")
	}
	if r := j.m.Apply(core.Command{Op: "status", ID: "unsupported"}); r.Record == nil || r.Record.State != core.RolledBack {
		t.Fatal("abort not recorded")
	}
	c.Participants["b"] = original
	r := request("once")
	if _, err = c.Execute(ctx, r); err != nil {
		t.Fatal(err)
	}
	r.Branches[0].Mutations[0].Value = []byte("different")
	_, err = c.Execute(ctx, r)
	if !errors.As(err, &ce) || ce.Code != core.Mismatch {
		t.Fatalf("ID reuse accepted: %v", err)
	}
}
