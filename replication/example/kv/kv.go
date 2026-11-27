// Package kv is a small example state machine for exercising cluster recovery.
package kv

import (
	"encoding/json"
	"fmt"

	r "github.com/koleter/rivulet/replication"
)

type Command struct {
	ID, Op, Key, Value string
}
type Result struct {
	Found bool
	Known bool
	Value string
	Error string `json:",omitempty"`
}
type outcome struct {
	Command Command
	Result  Result
}
type state struct {
	Version int
	Values  map[string]string
	Results map[string]outcome
}
type Machine struct{ state state }

func New() r.StateMachine {
	return &Machine{state: state{Version: 1, Values: map[string]string{}, Results: map[string]outcome{}}}
}
func (m *Machine) Apply(b []byte) ([]byte, error) {
	var c Command
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	if c.ID == "" || c.Key == "" || (c.Op != "put" && c.Op != "delete") {
		return json.Marshal(Result{Error: "ID, key and put/delete operation required"})
	}
	if old, ok := m.state.Results[c.ID]; ok {
		if old.Command != c {
			return json.Marshal(Result{Error: "request ID reused with different command"})
		}
		return json.Marshal(old.Result)
	}
	if c.Op == "put" {
		m.state.Values[c.Key] = c.Value
	} else {
		delete(m.state.Values, c.Key)
	}
	v, ok := m.state.Values[c.Key]
	result := Result{Known: true, Found: ok, Value: v}
	m.state.Results[c.ID] = outcome{Command: c, Result: result}
	return json.Marshal(result)
}
func (m *Machine) Query(b []byte) ([]byte, error) {
	var c Command
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	switch c.Op {
	case "get":
		v, ok := m.state.Values[c.Key]
		return json.Marshal(Result{Found: ok, Value: v})
	case "result":
		if old, ok := m.state.Results[c.ID]; ok {
			return json.Marshal(old.Result)
		}
		return json.Marshal(Result{})
	default:
		return nil, fmt.Errorf("unknown query")
	}
}
func (m *Machine) Snapshot() ([]byte, error) { return json.Marshal(m.state) }
func (m *Machine) Restore(b []byte) error {
	var next state
	if err := json.Unmarshal(b, &next); err != nil {
		return err
	}
	if next.Version != 1 || next.Values == nil || next.Results == nil {
		return fmt.Errorf("invalid KV snapshot")
	}
	m.state = next
	return nil
}
