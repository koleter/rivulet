package native_test

import (
	"context"
	"testing"

	core "dbplan/framework/api"
	"dbplan/framework/internal/txcoord/native"
)

type emptyResponse struct{}

func (emptyResponse) Execute(context.Context, core.Command) (core.Result, error) {
	return core.Result{}, nil
}
func TestEmptySuccessfulResponseCannotConfirmParticipantState(t *testing.T) {
	p := &native.Participant{Name: "a", Backend: emptyResponse{}}
	if err := p.Prepare(context.Background(), "tx", core.Branch{Participant: "a", Mutations: []core.Mutation{{Key: "k"}}}); err == nil {
		t.Fatal("empty response accepted as PREPARE")
	}
	if err := p.Finalize(context.Background(), "tx", core.Committed); err == nil {
		t.Fatal("empty response accepted as COMMIT")
	}
	if err := p.Finalize(context.Background(), "tx", core.RolledBack); err == nil {
		t.Fatal("empty response accepted as ROLLBACK")
	}
}
