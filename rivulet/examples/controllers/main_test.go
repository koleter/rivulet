package main

import "testing"

func TestControllerRecoveryPlacementAndBalanceDemo(t *testing.T) {
	if err := run(); err != nil {
		t.Fatal(err)
	}
}
