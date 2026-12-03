package main

import "testing"

func TestSegmentedCheckpointAndRestartDemo(t *testing.T) {
	if err := run(); err != nil {
		t.Fatal(err)
	}
}
