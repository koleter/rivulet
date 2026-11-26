// Package model is the extension point for data models. A model compiles its
// atomic changes and declared point-read dependencies into transaction branches.
package model

import core "dbplan/framework/api"

type Router interface{ Route(string) string }
type Write struct {
	Model            string  `json:"model,omitempty"` // catalog binding; empty selects its default
	Namespace        string  `json:"namespace"`
	Key              string  `json:"key"`
	Value            []byte  `json:"value,omitempty"`
	Delete           bool    `json:"delete,omitempty"`
	ExpectedRevision *uint64 `json:"expected_revision,omitempty"`
}

// Plugin is a pure planner: Plan must not perform I/O or commit independent
// transactions. Models compile their records and indexes into one native plan.
type Plugin interface {
	Name() string
	Plan(id string, writes []Write, router Router) (core.Request, error)
}

// Keyer supports a model's simple point lookup. Models requiring query planning
// need not implement it. Implementations must encode the same key as Plan.
type Keyer interface {
	Key(namespace, key string) (string, error)
}

// NamedKeyer resolves point lookups in a model catalog.
type NamedKeyer interface {
	KeyFor(name, namespace, key string) (string, error)
}

// ResolveKey preserves single-model keys and delegates catalog names explicitly.
func ResolveKey(p Plugin, name, namespace, key string) (string, error) {
	if named, ok := p.(NamedKeyer); ok {
		return named.KeyFor(name, namespace, key)
	}
	if p == nil || (name != "" && name != p.Name()) {
		return "", core.E(core.Unsupported, "model is not registered")
	}
	lookup, ok := p.(Keyer)
	if !ok {
		return "", core.E(core.Unsupported, "model does not support simple point lookup")
	}
	return lookup.Key(namespace, key)
}
