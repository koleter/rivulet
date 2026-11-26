package kv_test

import (
	"dbplan/framework/model"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	"strings"
	"testing"
)

func TestKeyEncodingAndPlan(t *testing.T) {
	if kv.Key("a/b", "c") == kv.Key("a", "b/c") {
		t.Fatal("namespace collision")
	}
	if kv.Key(strings.Repeat("x", 128), "c") == kv.Key(strings.Repeat("x", 129), "c") {
		t.Fatal("binary tuple length lost")
	}
	router, err := routing.New([]string{"a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	revision := uint64(0)
	r, err := (kv.Model{}).Plan("t", []model.Write{{Namespace: "ns", Key: "k", Value: []byte("v"), ExpectedRevision: &revision}}, router)
	if err != nil || len(r.Branches) != 1 || len(r.Branches[0].Checks) != 1 {
		t.Fatalf("invalid plan: %+v %v", r, err)
	}
}
