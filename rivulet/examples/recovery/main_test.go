package main

import "testing"

func TestStreamedSnapshotCatchupAndArchiveDemo(t *testing.T) {
	if err := run(); err != nil {
		t.Fatal(err)
	}
}
