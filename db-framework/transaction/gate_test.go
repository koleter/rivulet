package txn_test

import (
	"context"
	"errors"
	"testing"
	"time"

	txn "dbplan/framework/transaction"
)

func TestRecoveryWaitsForExecutionAndHonorsCancellation(t *testing.T) {
	g := &txn.RecoveryGate{}
	leave, err := g.EnterExecution(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err = g.EnterRecovery(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("recovery entered during live execution", err)
	}
	leave()
	leave() // release is idempotent
	finish, err := g.EnterRecovery(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	if _, err = g.EnterExecution(ctx2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("writer entered during recovery", err)
	}
	finish()
	leave, err = g.EnterExecution(context.Background())
	if err != nil {
		t.Fatal("cancellation leaked an exclusive waiter", err)
	}
	leave()
}
