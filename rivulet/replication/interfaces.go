package replication

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/koleter/rivulet"
)

// StateMachine must be deterministic and isolated per node. Apply failures are
// fatal; encode ordinary application rejections in result bytes instead. Query
// must not mutate state. Snapshot must be canonical and cover all applied state.
type StateMachine interface {
	Apply(command []byte) ([]byte, error)
	Query(query []byte) ([]byte, error)
	Snapshot() ([]byte, error)
	Restore([]byte) error
}

// MachineFactory constructs a fresh, empty state machine.
type MachineFactory func() StateMachine

// PositionedStateMachine may atomically persist the application delta and its
// log position. Startup must still honor the authoritative committed boundary.
type PositionedStateMachine interface{ ApplyEntry(Entry) ([]byte, error) }

// DisposableStateMachine may release resources when its machine is discarded.
type DisposableStateMachine interface{ Discard() error }

// applyEntry applies one entry, preferring the positioned variant that can see
// the entry's log position.
func applyEntry(m StateMachine, e Entry) ([]byte, error) {
	if e.Noop {
		return nil, nil
	}
	if p, ok := m.(PositionedStateMachine); ok {
		return p.ApplyEntry(e)
	}
	return m.Apply(append([]byte(nil), e.Data...))
}

// discardMachine releases a state machine that is no longer in use.
func discardMachine(m StateMachine) {
	if d, ok := m.(DisposableStateMachine); ok {
		_ = d.Discard()
	}
}

// StateStore atomically replaces the complete replication image. One owner
// uses each store. Persistent requires Save to cross a durability barrier.
type StateStore = rivulet.StateStore

// Result is an Execute/Query response; Degraded marks an explicitly weakened
// replication confirmation.
type Result struct {
	Data     []byte
	Degraded bool
}

// Code classifies replication errors.
type Code string

// Error codes returned by the replication package.
const (
	Invalid     Code = "invalid"     // malformed request or state
	Conflict    Code = "conflict"    // request conflicts with durable state
	NotPrimary  Code = "not_leader"  // operation requires the primary role
	Unavailable Code = "unavailable" // replica cannot currently serve
	InDoubt     Code = "in_doubt"    // outcome cannot be determined
)

// Error is a coded replication error.
type Error struct {
	Code    Code
	Message string
}

// Error implements the error interface.
func (e *Error) Error() string { return string(e.Code) + ": " + e.Message }

// E builds a coded replication error with a formatted message.
func E(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// digest returns the hex SHA-256 of v's JSON encoding.
func digest(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
