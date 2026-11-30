// Package counter is an example application state machine, not a database codec.
package counter

import (
	"encoding/json"
	"fmt"

	"github.com/koleter/rivulet/replication"
)

// Command increments the counter by Delta, deduplicated by ID.
type Command struct {
	ID    string
	Delta int64
}

// Result reports the counter value or an application error.
type Result struct {
	Value int64
	Error string `json:",omitempty"`
}

// image is the counter's durable state: the value and seen command IDs.
type image struct {
	Version int
	Value   int64
	Seen    map[string]int64
}

// Machine is a counter state machine.
type Machine struct{ state image }

// New returns a fresh counter state machine.
func New() replication.StateMachine {
	return &Machine{state: image{Version: 1, Seen: map[string]int64{}}}
}

// Apply deduplicates by ID and applies the delta.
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

// Query returns the current value.
func (m *Machine) Query(b []byte) ([]byte, error) {
	if string(b) != "value" {
		return nil, fmt.Errorf("unknown query")
	}
	return json.Marshal(Result{Value: m.state.Value})
}

// Snapshot returns the canonical JSON state.
func (m *Machine) Snapshot() ([]byte, error) { return json.Marshal(m.state) }

// Restore replaces the state from a validated snapshot.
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
