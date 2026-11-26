package model_test

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	core "dbplan/framework/api"
	"dbplan/framework/model"
	"dbplan/framework/model/kv"
)

type routerFunc func(string) string

func (f routerFunc) Route(key string) string { return f(key) }

type plannerFunc func(string, []model.Write, model.Router) (core.Request, error)

func (f plannerFunc) Name() string { return "test" }
func (f plannerFunc) Plan(id string, w []model.Write, r model.Router) (core.Request, error) {
	return f(id, w, r)
}

func catalog(t *testing.T) *model.Catalog {
	t.Helper()
	c, err := model.NewCatalog(model.CatalogOptions{Default: "accounts", Models: []model.Registration{{Name: "accounts", Plugin: kv.Model{}}, {Name: "index", Plugin: kv.Model{}}}})
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func TestCatalogScopesKeysAndMergesOneNativeTransaction(t *testing.T) {
	c := catalog(t)
	revision := uint64(0)
	var routed []string
	router := routerFunc(func(key string) string { routed = append(routed, key); return "a" })
	writes := []model.Write{{Namespace: "same", Key: "key", Value: []byte("account"), ExpectedRevision: &revision}, {Model: "index", Namespace: "same", Key: "key", Value: []byte("index")}}
	r, err := c.Plan("one-tx", writes, router)
	if err != nil {
		t.Fatal(err)
	}
	if r.ID != "one-tx" || len(r.Branches) != 1 || len(r.Branches[0].Mutations) != 2 {
		t.Fatal(r)
	}
	a, _ := c.KeyFor("accounts", "same", "key")
	b, _ := c.KeyFor("index", "same", "key")
	if a == b || a == kv.Key("same", "key") {
		t.Fatal("catalog keyspaces overlap")
	}
	if !reflect.DeepEqual(routed, []string{a, b}) {
		t.Fatal("router did not receive final physical keys", routed, a, b)
	}
	if r.Branches[0].Checks[0].Key != a || r.Branches[0].Mutations[0].Key != a || r.Branches[0].Mutations[1].Key != b {
		t.Fatal(r)
	}
	defaultKey, err := model.ResolveKey(c, "", "same", "key")
	if err != nil || defaultKey != a {
		t.Fatal(defaultKey, err)
	}
	legacy, err := model.ResolveKey(kv.Model{}, "kv", "same", "key")
	if err != nil || legacy != kv.Key("same", "key") {
		t.Fatal("legacy key changed", legacy, err)
	}
	writes[0].Value[0] = 'X'
	if !bytes.Equal(r.Branches[0].Mutations[0].Value, []byte("account")) {
		t.Fatal("plan aliases caller memory")
	}
	names := c.Names()
	names[0] = "changed"
	if c.Names()[0] != "accounts" {
		t.Fatal("caller changed catalog")
	}
}
func TestCatalogValidatesSelectorsBeforePlanningAndOwnsInputs(t *testing.T) {
	calls := 0
	p := plannerFunc(func(id string, w []model.Write, r model.Router) (core.Request, error) {
		calls++
		w[0].Value[0] = 'Z'
		*w[0].ExpectedRevision = 99
		return (kv.Model{}).Plan(id, w, r)
	})
	registrations := []model.Registration{{Name: "x", Plugin: p}}
	c, err := model.NewCatalog(model.CatalogOptions{Default: "x", Models: registrations})
	if err != nil {
		t.Fatal(err)
	}
	registrations[0].Name = "changed"
	revision := uint64(0)
	writes := []model.Write{{Namespace: "n", Key: "k", Value: []byte("v"), ExpectedRevision: &revision}, {Model: "missing", Namespace: "n", Key: "k2"}}
	router := routerFunc(func(string) string { return "a" })
	if _, err = c.Plan("unknown", writes, router); err == nil || calls != 0 {
		t.Fatal("unknown selector invoked planner", calls, err)
	}
	if _, err = c.Plan("owned", writes[:1], router); err != nil {
		t.Fatal(err)
	}
	if writes[0].Value[0] != 'v' || revision != 0 {
		t.Fatal("planner modified caller inputs")
	}
	if _, err = model.ResolveKey(c, "x", "n", "k"); err == nil {
		t.Fatal("planner without point lookup accepted")
	}
	if _, err = model.ResolveKey(kv.Model{}, "other", "n", "k"); err == nil {
		t.Fatal("single model ignored selector")
	}
}
func TestCatalogRejectsInvalidRegistrationAndPlans(t *testing.T) {
	for _, o := range []model.CatalogOptions{
		{},
		{Default: "missing", Models: []model.Registration{{Name: "x", Plugin: kv.Model{}}}},
		{Default: "x", Models: []model.Registration{{Name: "x", Plugin: kv.Model{}}, {Name: "x", Plugin: kv.Model{}}}},
		{Default: "x", Models: []model.Registration{{Name: "x"}}},
	} {
		if _, err := model.NewCatalog(o); err == nil {
			t.Fatal("invalid catalog accepted", o)
		}
	}
	router := routerFunc(func(string) string { return "a" })
	for _, p := range []plannerFunc{
		func(id string, _ []model.Write, _ model.Router) (core.Request, error) {
			return core.Request{ID: "changed", Branches: []core.Branch{{Participant: "a", Mutations: []core.Mutation{{Key: "k"}}}}}, nil
		},
		func(id string, _ []model.Write, _ model.Router) (core.Request, error) {
			return core.Request{ID: id, Branches: []core.Branch{{Participant: "a", Mutations: []core.Mutation{{Key: strings.Repeat("k", 4096)}}}}}, nil
		},
	} {
		c, _ := model.NewCatalog(model.CatalogOptions{Default: "x", Models: []model.Registration{{Name: "x", Plugin: p}}})
		if _, err := c.Plan("t", []model.Write{{Key: "k"}}, router); err == nil {
			t.Fatal("unsafe plan accepted")
		}
	}
	c := catalog(t)
	if _, err := c.Plan("duplicate", []model.Write{{Namespace: "n", Key: "k"}, {Namespace: "n", Key: "k"}}, router); err == nil {
		t.Fatal("duplicate writes accepted")
	}
	if _, err := c.Plan("empty", nil, router); err == nil {
		t.Fatal("empty transaction accepted")
	}
}
