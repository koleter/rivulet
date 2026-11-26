package model

import (
	"bytes"
	"encoding/base64"
	"sort"
	"unicode/utf8"

	core "dbplan/framework/api"
)

// Registration gives a model a stable catalog name and isolated physical keyspace.
// Multiple registrations may reuse a plugin, provided that plugin is concurrency-safe.
type Registration struct {
	Name   string
	Plugin Plugin
}
type CatalogOptions struct {
	Default string
	Models  []Registration
}

// Catalog compiles multiple model plans into one native transaction. It neither
// opens independent databases nor creates another coordinator or decision log.
// Registrations are immutable; plugin implementations must also be immutable or
// concurrency-safe. Catalog names are part of the persistent key layout.
type Catalog struct {
	defaultModel string
	models       map[string]Plugin
}

func NewCatalog(o CatalogOptions) (*Catalog, error) {
	c := &Catalog{defaultModel: o.Default, models: map[string]Plugin{}}
	for _, r := range o.Models {
		if r.Name == "" || len(r.Name) > 128 || !utf8.ValidString(r.Name) || r.Plugin == nil || c.models[r.Name] != nil {
			return nil, core.E(core.Invalid, "unique model names and plugins required")
		}
		c.models[r.Name] = r.Plugin
	}
	if c.models[o.Default] == nil {
		return nil, core.E(core.Invalid, "registered default model required")
	}
	return c, nil
}
func (*Catalog) Name() string { return "catalog" }
func (c *Catalog) Names() []string {
	names := make([]string, 0, len(c.models))
	for name := range c.models {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
func (c *Catalog) resolve(name string) (string, Plugin, error) {
	if name == "" {
		name = c.defaultModel
	}
	p := c.models[name]
	if p == nil {
		return "", nil, core.E(core.Unsupported, "model %q is not registered", name)
	}
	return name, p, nil
}
func modelPrefix(name string) string {
	return "model/" + base64.RawURLEncoding.EncodeToString([]byte(name)) + "/"
}

// EncodeKey scopes an already encoded model key. Custom queries use this same
// encoding before calling the framework's low-level Read API.
func (c *Catalog) EncodeKey(name, key string) (string, error) {
	name, _, err := c.resolve(name)
	if err != nil {
		return "", err
	}
	encoded := modelPrefix(name) + key
	if key == "" || len(encoded) > 4096 {
		return "", core.E(core.Invalid, "empty or oversized model key")
	}
	return encoded, nil
}
func (c *Catalog) Key(namespace, key string) (string, error) {
	return c.KeyFor("", namespace, key)
}
func (c *Catalog) KeyFor(name, namespace, key string) (string, error) {
	name, p, err := c.resolve(name)
	if err != nil {
		return "", err
	}
	lookup, ok := p.(Keyer)
	if !ok {
		return "", core.E(core.Unsupported, "model %q requires its own query planner", name)
	}
	encoded, err := lookup.Key(namespace, key)
	if err != nil {
		return "", err
	}
	return c.EncodeKey(name, encoded)
}

type catalogRouter struct {
	prefix string
	base   Router
}

func (r catalogRouter) Route(key string) string { return r.base.Route(r.prefix + key) }

func (c *Catalog) Plan(id string, writes []Write, router Router) (core.Request, error) {
	if router == nil {
		return core.Request{}, core.E(core.Invalid, "router required")
	}
	groups := map[string][]Write{}
	// Validate every selector before invoking any planner. Planners are pure:
	// no I/O, writes, locks, or independent transaction commits are allowed here.
	for _, w := range writes {
		name, _, err := c.resolve(w.Model)
		if err != nil {
			return core.Request{}, err
		}
		w.Model = ""
		w.Value = bytes.Clone(w.Value)
		if w.ExpectedRevision != nil {
			revision := *w.ExpectedRevision
			w.ExpectedRevision = &revision
		}
		groups[name] = append(groups[name], w)
	}
	names := make([]string, 0, len(groups))
	for name := range groups {
		names = append(names, name)
	}
	sort.Strings(names)
	merged := map[string]*core.Branch{}
	for _, name := range names {
		plan, err := c.models[name].Plan(id, groups[name], catalogRouter{prefix: modelPrefix(name), base: router})
		if err != nil {
			return core.Request{}, err
		}
		if plan.ID != id {
			return core.Request{}, core.E(core.Invalid, "model changed transaction ID")
		}
		plan, err = core.Normalize(plan)
		if err != nil {
			return core.Request{}, err
		}
		for _, branch := range plan.Branches {
			b := merged[branch.Participant]
			if b == nil {
				b = &core.Branch{Participant: branch.Participant}
				merged[branch.Participant] = b
			}
			for _, check := range branch.Checks {
				check.Key, err = c.EncodeKey(name, check.Key)
				if err != nil {
					return core.Request{}, err
				}
				b.Checks = append(b.Checks, check)
			}
			for _, mutation := range branch.Mutations {
				mutation.Key, err = c.EncodeKey(name, mutation.Key)
				if err != nil {
					return core.Request{}, err
				}
				b.Mutations = append(b.Mutations, mutation)
			}
		}
	}
	r := core.Request{ID: id}
	for _, b := range merged {
		r.Branches = append(r.Branches, *b)
	}
	return core.Normalize(r)
}

var _ Plugin = (*Catalog)(nil)
var _ Keyer = (*Catalog)(nil)
var _ NamedKeyer = (*Catalog)(nil)
