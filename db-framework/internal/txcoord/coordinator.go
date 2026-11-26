// Package txcoord coordinates durable two-phase commit. Participants must own their
// keyspace and preserve prepared state and locks across crashes.
package txcoord

import (
	"context"
	"errors"
	"fmt"

	core "dbplan/framework/api"
	txn "dbplan/framework/transaction"
)

type Participant = txn.Participant
type Coordinator struct {
	Journal      core.Executor
	Participants map[string]Participant
}

func (c *Coordinator) validate(r core.Request) error {
	if c.Journal == nil {
		return core.E(core.Invalid, "journal is required")
	}
	for _, b := range r.Branches {
		p, ok := c.Participants[b.Participant]
		if !ok || p == nil || p.ID() != b.Participant {
			return core.E(core.Invalid, "participant %q is not registered", b.Participant)
		}
	}
	return nil
}

// Execute returns a terminal decision only after all participants acknowledged
// it. On InDoubt, reuse this ID or call Recover; never compensate a COMMIT.
func (c *Coordinator) Execute(ctx context.Context, request core.Request) (core.Record, error) {
	r, err := core.Normalize(request)
	if err != nil {
		return core.Record{}, err
	}
	if err = c.validate(r); err != nil {
		return core.Record{}, err
	}
	result, err := c.Journal.Execute(ctx, core.Command{Op: "begin", Request: &r})
	if err != nil {
		return core.Record{}, uncertain(r.ID, err)
	}
	if result.Error != nil {
		return core.Record{}, result.Error
	}
	record := *result.Record
	if record.Done {
		return outcome(record)
	}
	if record.State != core.Preparing {
		return c.finish(ctx, record)
	}
	decision := core.Committed
	var prepareError error
	for _, b := range r.Branches {
		if err = c.Participants[b.Participant].Prepare(ctx, r.ID, b); err != nil {
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code == core.InDoubt || ce.Code == core.Unavailable || ce.Code == core.NotLeader {
				return record, uncertain(r.ID, err)
			}
			decision = core.RolledBack
			prepareError = err
			break
		}
	}
	result, err = core.Call(ctx, c.Journal, core.Command{Op: "decide", ID: r.ID, Decision: decision})
	if err != nil {
		return record, uncertain(r.ID, err)
	}
	// Use the actual persisted decision, which another coordinator may have won.
	record, err = c.finish(ctx, *result.Record)
	if record.Done && record.State == core.RolledBack && prepareError != nil {
		return record, fmt.Errorf("transaction %s aborted: %w", r.ID, prepareError)
	}
	return record, err
}
func (c *Coordinator) finish(ctx context.Context, r core.Record) (core.Record, error) {
	if r.State == core.Preparing {
		return r, core.E(core.Invalid, "cannot finalize without decision")
	}
	// Send abort even to participants whose prepare reply was lost or never sent.
	for _, b := range r.Request.Branches {
		if err := c.Participants[b.Participant].Finalize(ctx, r.Request.ID, r.State); err != nil {
			return r, uncertain(r.Request.ID, err)
		}
	}
	result, err := core.Call(ctx, c.Journal, core.Command{Op: "done", ID: r.Request.ID})
	if err != nil {
		return r, uncertain(r.Request.ID, err)
	}
	return outcome(*result.Record)
}
func outcome(r core.Record) (core.Record, error) {
	if r.State == core.RolledBack {
		return r, core.E(core.Aborted, "transaction %s aborted", r.Request.ID)
	}
	return r, nil
}
func uncertain(id string, err error) error {
	return core.E(core.InDoubt, "transaction %s requires retry/recovery: %v", id, err)
}

// Recover aborts undecided transactions and redelivers durable decisions. Run
// after stopping foreground writers; running it concurrently is safe but can
// abort an active transaction. Missing participants leave recovery incomplete.
func (c *Coordinator) Recover(ctx context.Context) ([]core.Record, error) {
	result, err := core.Call(ctx, c.Journal, core.Command{Op: "pending"})
	if err != nil {
		return nil, err
	}
	var recovered []core.Record
	for _, r := range result.Records {
		if err = c.validate(r.Request); err != nil {
			return recovered, err
		}
		if r.State == core.Preparing {
			result, err = core.Call(ctx, c.Journal, core.Command{Op: "decide", ID: r.Request.ID, Decision: core.RolledBack})
			if err != nil {
				return recovered, uncertain(r.Request.ID, err)
			}
			r = *result.Record
		}
		r, err = c.finish(ctx, r)
		if !r.Done {
			return recovered, err
		}
		recovered = append(recovered, r)
	}
	return recovered, nil
}

var _ txn.Coordinator = (*Coordinator)(nil)
