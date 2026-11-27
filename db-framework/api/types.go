// Package api defines the deterministic command protocol shared by storage,
// replication, RPC and transaction modules. It has no third-party dependencies.
package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
)

type Code string

const (
	Invalid     Code = "invalid"
	Conflict    Code = "conflict"
	Locked      Code = "locked"
	NotFound    Code = "not_found"
	Aborted     Code = "aborted"
	Mismatch    Code = "id_reused"
	Unsupported Code = "unsupported"
	NotLeader   Code = "not_leader"
	Unavailable Code = "unavailable"
	InDoubt     Code = "in_doubt"
	Disabled    Code = "feature_disabled"
)

type Error struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Message }
func E(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

type State string

const (
	Preparing  State = "preparing"
	Prepared   State = "prepared"
	Committed  State = "committed"
	RolledBack State = "aborted"
)

// Revision is per replica group, not a global timestamp. Deleted keys retain a
// tombstone revision so compare-and-set detects insert/delete (ABA) histories.
type Cell struct {
	Value    []byte `json:"value,omitempty"`
	Revision uint64 `json:"revision"`
	Exists   bool   `json:"exists"`
}
type Check struct {
	Key      string `json:"key"`
	Revision uint64 `json:"revision"`
}
type Mutation struct {
	Key    string `json:"key"`
	Value  []byte `json:"value,omitempty"`
	Delete bool   `json:"delete,omitempty"`
}
type Branch struct {
	Participant string     `json:"participant"`
	Checks      []Check    `json:"checks,omitempty"`
	Mutations   []Mutation `json:"mutations,omitempty"`
}
type Request struct {
	ID       string   `json:"id"`
	Branches []Branch `json:"branches"`
}
type Record struct {
	Request Request `json:"request"`
	Digest  string  `json:"digest"`
	State   State   `json:"state"`
	Done    bool    `json:"done"`
}

// Normalize both validates and copies caller-owned slices before sorting.
func Normalize(r Request) (Request, error) {
	if r.ID == "" || len(r.ID) > 128 || len(r.Branches) == 0 || len(r.Branches) > 64 {
		return r, E(Invalid, "id must be 1..128 bytes and branches 1..64")
	}
	b, err := json.Marshal(r)
	if err != nil {
		return r, err
	}
	if len(b) > 512*1024 {
		return r, E(Invalid, "transaction exceeds 512 KiB")
	}
	var out Request
	if err := json.Unmarshal(b, &out); err != nil {
		return r, err
	}
	sort.Slice(out.Branches, func(i, j int) bool { return out.Branches[i].Participant < out.Branches[j].Participant })
	for i := range out.Branches {
		branch := &out.Branches[i]
		if err := ValidateBranch(*branch); err != nil {
			return r, err
		}
		if i > 0 && out.Branches[i-1].Participant == branch.Participant {
			return r, E(Invalid, "duplicate participant")
		}
		sort.Slice(branch.Checks, func(i, j int) bool { return branch.Checks[i].Key < branch.Checks[j].Key })
		sort.Slice(branch.Mutations, func(i, j int) bool { return branch.Mutations[i].Key < branch.Mutations[j].Key })
	}
	return out, nil
}

func ValidateBranch(b Branch) error {
	if b.Participant == "" || len(b.Participant) > 128 || len(b.Checks)+len(b.Mutations) == 0 || len(b.Checks)+len(b.Mutations) > 1024 {
		return E(Invalid, "participant and 1..1024 operations required")
	}
	for _, keys := range [][]string{checkKeys(b.Checks), mutationKeys(b.Mutations)} {
		seen := map[string]bool{}
		for _, k := range keys {
			if k == "" || len(k) > 4096 || seen[k] {
				return E(Invalid, "empty, oversized or duplicate key")
			}
			seen[k] = true
		}
	}
	return nil
}
func checkKeys(c []Check) []string {
	keys := make([]string, len(c))
	for i, v := range c {
		keys[i] = v.Key
	}
	return keys
}
func mutationKeys(c []Mutation) []string {
	keys := make([]string, len(c))
	for i, v := range c {
		keys[i] = v.Key
	}
	return keys
}
func Digest(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func BranchID(id, participant string) string { return Digest([]string{id, participant}) }

type Command struct {
	Op       string            `json:"op"`
	ID       string            `json:"id,omitempty"`
	Key      string            `json:"key,omitempty"`
	Branch   *Branch           `json:"branch,omitempty"`
	Request  *Request          `json:"request,omitempty"`
	Decision State             `json:"decision,omitempty"`
	Version  uint64            `json:"version,omitempty"`
	Cuts     map[string]uint64 `json:"cuts,omitempty"`
	Limit    int               `json:"limit,omitempty"`
}

// Snapshot is a durable, coordinated consistent cut, not a wall-clock time.
type Snapshot struct {
	ID    string            `json:"id"`
	Cuts  map[string]uint64 `json:"cuts,omitempty"`
	State string            `json:"state"` // building, ready, closed
}
type Result struct {
	More      bool       `json:"more,omitempty"`
	Degraded  bool       `json:"degraded,omitempty"`
	Error     *Error     `json:"error,omitempty"`
	Cell      *Cell      `json:"cell,omitempty"`
	Snapshot  *Snapshot  `json:"snapshot,omitempty"`
	Snapshots []Snapshot `json:"snapshots,omitempty"`
	Version   uint64     `json:"version,omitempty"`
	Count     int        `json:"count,omitempty"`
	Record    *Record    `json:"record,omitempty"`
	Records   []Record   `json:"records,omitempty"`
	State     State      `json:"state,omitempty"`
}

// An execution transport error may mean a command committed but its reply was
// lost. State-changing commands must be idempotent under the same transaction ID.
type Executor interface {
	Execute(context.Context, Command) (Result, error)
}

func Call(ctx context.Context, e Executor, c Command) (Result, error) {
	r, err := e.Execute(ctx, c)
	if err != nil {
		return r, err
	}
	if r.Error != nil {
		return r, r.Error
	}
	return r, nil
}
