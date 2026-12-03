package main

import "testing"

func TestMembershipLifecycleAndRestartDemo(t *testing.T) {
	if err := run(); err != nil {
		t.Fatal(err)
	}
}
