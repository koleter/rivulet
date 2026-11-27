// Package counter is an example application state machine, not a database codec.
package counter

import (
	"encoding/json"
	"fmt"

	"github.com/koleter/rivulet/replication"
)

type Command struct {
	ID    string
	Delta int64
}
type Result struct {
	Value int64
	Error string `json:",omitempty"`
}
type image struct {
	Version int
	Value   int64
	Seen    map[string]int64
}
type Machine struct{ state image }

func New() replication.StateMachine {
	return &Machine{state: image{Version: 1, Seen: map[string]int64{}}}
}
func (m *Machine) Apply(b []byte) ([]byte, error) {
	var command Command
	if err := json.Unmarshal(b, &command); err != nil {
		return nil, err
	}
	if command.ID == "" {
		return json.Marshal(Result{Value: m.state.Value, Error: "id required"})
	}
	if delta, ok := m.state.Seen[command.ID]; ok {
		if delta != command.Delta {
			return json.Marshal(Result{Value: m.state.Value, Error: "id reused"})
		}
		return json.Marshal(Result{Value: m.state.Value})
	}
	m.state.Seen[command.ID] = command.Delta
	m.state.Value += command.Delta
	return json.Marshal(Result{Value: m.state.Value})
}
func (m *Machine) Query(b []byte) ([]byte, error) {
	if string(b) != "value" {
		return nil, fmt.Errorf("unknown query")
	}
	return json.Marshal(Result{Value: m.state.Value})
}
func (m *Machine) Snapshot() ([]byte, error) { return json.Marshal(m.state) }
func (m *Machine) Restore(b []byte) error {
	var state image
	if err := json.Unmarshal(b, &state); err != nil {
		return err
	}
	if state.Version != 1 || state.Seen == nil {
		return fmt.Errorf("invalid counter snapshot")
	}
	m.state = state
	return nil
}
