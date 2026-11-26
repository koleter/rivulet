package replication

import (
	"crypto/sha256"
	"dbplan/cluster"
	"encoding/hex"
	"encoding/json"
	"fmt"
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
type MachineFactory func() StateMachine

// StateStore atomically replaces the complete replication image. One owner
// uses each store. Persistent requires Save to cross a durability barrier.
type StateStore = cluster.StateStore
type Result struct {
	Data     []byte
	Degraded bool
}
type Code string

const (
	Invalid     Code = "invalid"
	Conflict    Code = "conflict"
	NotPrimary  Code = "not_leader"
	Unavailable Code = "unavailable"
	InDoubt     Code = "in_doubt"
)

type Error struct {
	Code    Code
	Message string
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Message }
func E(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}
func digest(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
