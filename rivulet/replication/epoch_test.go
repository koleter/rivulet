package replication_test

import (
	"context"
	"github.com/koleter/rivulet"
	"testing"

	r "github.com/koleter/rivulet/replication"
)

func TestCoordinatorEpochCannotAppendOrQueryAfterGenerationChange(t *testing.T) {
	ctx := context.Background()
	n := walNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary})
	if _, err := n.ExecuteAtEpoch(ctx, payload("one", 3), 1); err != nil {
		t.Fatal(err)
	}
	if err := n.ChangeRole(2, rivulet.Primary, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := n.ExecuteAtEpoch(ctx, payload("stale", 100), 1); err == nil {
		t.Fatal("stale coordinator appended")
	}
	if _, err := n.QueryAtEpoch(ctx, []byte("value"), 1); err == nil {
		t.Fatal("stale coordinator queried new generation")
	}
	if n.Status().Last != 1 || value(t, n) != 3 {
		t.Fatal("stale request changed state")
	}
	if _, err := n.ExecuteAtEpoch(ctx, payload("two", 4), 2); err != nil {
		t.Fatal(err)
	}
	if value(t, n) != 7 {
		t.Fatal("new generation rejected")
	}
}
