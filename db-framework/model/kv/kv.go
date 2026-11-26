package kv

import (
	core "dbplan/framework/api"
	"dbplan/framework/model"
	"dbplan/framework/policy/routing"
	"encoding/base64"
)

type Model struct{}

func (Model) Name() string { return "kv" }
func Key(namespace, key string) string {
	return "kv/" + base64.RawURLEncoding.EncodeToString(routing.Tuple(namespace, key))
}

func (Model) Key(namespace, key string) (string, error) {
	if namespace == "" || key == "" {
		return "", core.E(core.Invalid, "namespace and key required")
	}
	return Key(namespace, key), nil
}
func (Model) Plan(id string, writes []model.Write, router model.Router) (core.Request, error) {
	if router == nil {
		return core.Request{}, core.E(core.Invalid, "router required")
	}
	branches := map[string]*core.Branch{}
	for _, w := range writes {
		if w.Model != "" && w.Model != (Model{}).Name() {
			return core.Request{}, core.E(core.Unsupported, "KV model cannot plan %q", w.Model)
		}
		if w.Namespace == "" || w.Key == "" {
			return core.Request{}, core.E(core.Invalid, "namespace and key required")
		}
		key := Key(w.Namespace, w.Key)
		group := router.Route(key)
		b := branches[group]
		if b == nil {
			b = &core.Branch{Participant: group}
			branches[group] = b
		}
		b.Mutations = append(b.Mutations, core.Mutation{Key: key, Value: w.Value, Delete: w.Delete})
		if w.ExpectedRevision != nil {
			b.Checks = append(b.Checks, core.Check{Key: key, Revision: *w.ExpectedRevision})
		}
	}
	r := core.Request{ID: id}
	for _, b := range branches {
		r.Branches = append(r.Branches, *b)
	}
	return core.Normalize(r)
}
