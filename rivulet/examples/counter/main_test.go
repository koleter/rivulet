package main

import "testing"

func TestTCPHandoffAndIdempotencyDemo(t *testing.T) {
	if err := run(); err != nil {
		t.Fatal(err)
	}
}
