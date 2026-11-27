package execution

import (
	. "dbplan/framework/api"
	"encoding/json"
	"sort"
	"sync"
)

type branchRecord struct {
	Branch Branch `json:"branch"`
	Digest string `json:"digest"`
	State  State  `json:"state"`
}
type image struct {
	Version     int                     `json:"version"`
	Revision    uint64                  `json:"revision"`
	Cells       map[string]Cell         `json:"cells"`
	Locks       map[string]string       `json:"locks"`
	Branches    map[string]branchRecord `json:"branches"`
	Journal     map[string]Record       `json:"journal"`
	Direct      map[string]string       `json:"direct,omitempty"`
	Maintenance string                  `json:"maintenance,omitempty"`
}

// Machine is a deterministic, memory-resident reference engine. Durability is
// supplied by the selected storage engine and replication module; it is not an LSM engine or MVCC store.
type Machine struct {
	mu   sync.Mutex
	data image
}

func NewMachine() *Machine {
	return &Machine{data: image{Version: 1, Cells: map[string]Cell{}, Locks: map[string]string{}, Branches: map[string]branchRecord{}, Journal: map[string]Record{}}}
}
func (m *Machine) Apply(c Command) Result {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Ownership copy: callers and the FSM must never share mutable slices/maps.
	b, err := json.Marshal(c)
	if err != nil {
		return Result{Error: E(Invalid, "%v", err)}
	}
	var command Command
	if err = json.Unmarshal(b, &command); err != nil {
		return Result{Error: E(Invalid, "%v", err)}
	}
	r := m.apply(command)
	b, _ = json.Marshal(r)
	var out Result
	_ = json.Unmarshal(b, &out)
	return out
}
func (m *Machine) apply(c Command) Result {
	s := &m.data
	switch c.Op {
	case "maintenance_start":
		if c.ID == "" || len(c.ID) > 128 {
			return Result{Error: E(Invalid, "maintenance ID required")}
		}
		if s.Maintenance != "" && s.Maintenance != c.ID {
			return Result{Error: E(Conflict, "another maintenance operation is active")}
		}
		for _, r := range s.Journal {
			if !r.Done {
				return Result{Error: E(InDoubt, "pending transactions prevent maintenance")}
			}
		}
		s.Maintenance = c.ID
		return Result{}
	case "maintenance_end":
		if c.ID == "" {
			return Result{Error: E(Invalid, "maintenance ID required")}
		}
		if s.Maintenance != "" && s.Maintenance != c.ID {
			return Result{Error: E(Conflict, "maintenance ID differs")}
		}
		s.Maintenance = ""
		return Result{}
	case "direct":
		if s.Maintenance != "" {
			return Result{Error: E(InDoubt, "cluster maintenance is active")}
		}
		if c.ID == "" || len(c.ID) > 128 || c.Branch == nil {
			return Result{Error: E(Invalid, "direct ID and branch required")}
		}
		if err := ValidateBranch(*c.Branch); err != nil {
			return Result{Error: err.(*Error)}
		}
		digest := Digest(c.Branch)
		if previous, ok := s.Direct[c.ID]; ok {
			if previous != digest {
				return Result{Error: E(Mismatch, "direct ID reused")}
			}
			return Result{State: Committed}
		}
		for _, key := range append(checkKeys(c.Branch.Checks), mutationKeys(c.Branch.Mutations)...) {
			if s.Locks[key] != "" {
				return Result{Error: E(Conflict, "key is locked")}
			}
		}
		for _, check := range c.Branch.Checks {
			if s.Cells[check.Key].Revision != check.Revision {
				return Result{Error: E(Conflict, "revision changed")}
			}
		}
		if uint64(len(c.Branch.Mutations)) > ^uint64(0)-s.Revision {
			return Result{Error: E(Unavailable, "revision exhausted")}
		}
		for _, op := range c.Branch.Mutations {
			s.Revision++
			cell := Cell{Value: op.Value, Revision: s.Revision, Exists: !op.Delete}
			if op.Delete {
				cell.Value = nil
			}
			s.Cells[op.Key] = cell
		}
		if s.Direct == nil {
			s.Direct = map[string]string{}
		}
		s.Direct[c.ID] = digest
		return Result{State: Committed}
	case "snapshot_building":
		if s.Maintenance != "" {
			return Result{Snapshot: &Snapshot{ID: s.Maintenance, State: "maintenance"}}
		}
		return Result{Snapshot: &Snapshot{}}
	case "active_snapshots":
		return Result{}
	case "snapshot_start", "snapshot_ready", "snapshot_close", "snapshot_status", "pin", "unpin", "get_at", "gc":
		return Result{Error: E(Unsupported, "stored execution with RangeScanner is required")}
	case "get":
		if c.Key == "" {
			return Result{Error: E(Invalid, "key required")}
		}
		if owner := s.Locks[c.Key]; owner != "" {
			return Result{Error: E(Locked, "key has an unresolved prepared transaction")}
		}
		cell := s.Cells[c.Key]
		return Result{Cell: &cell}
	case "prepare":
		if c.ID == "" || c.Branch == nil {
			return Result{Error: E(Invalid, "branch and id required")}
		}
		if err := ValidateBranch(*c.Branch); err != nil {
			return Result{Error: err.(*Error)}
		}
		digest := Digest(c.Branch)
		if prev, ok := s.Branches[c.ID]; ok {
			if prev.State == RolledBack {
				return Result{Error: E(Aborted, "branch already aborted"), State: prev.State}
			}
			if prev.Digest != digest {
				return Result{Error: E(Mismatch, "branch id reused with different operations")}
			}
			return Result{State: prev.State}
		}
		keys := append(checkKeys(c.Branch.Checks), mutationKeys(c.Branch.Mutations)...)
		for _, k := range keys {
			if owner := s.Locks[k]; owner != "" && owner != c.ID {
				return Result{Error: E(Conflict, "key %q is locked", k)}
			}
		}
		for _, check := range c.Branch.Checks {
			if s.Cells[check.Key].Revision != check.Revision {
				return Result{Error: E(Conflict, "revision changed for %q", check.Key)}
			}
		}
		for _, k := range keys {
			s.Locks[k] = c.ID
		}
		s.Branches[c.ID] = branchRecord{Branch: *c.Branch, Digest: digest, State: Prepared}
		return Result{State: Prepared}
	case "commit", "rollback":
		if c.ID == "" {
			return Result{Error: E(Invalid, "id required")}
		}
		previous, ok := s.Branches[c.ID]
		target := Committed
		if c.Op == "rollback" {
			target = RolledBack
		}
		if !ok {
			if target == Committed {
				return Result{Error: E(NotFound, "branch not prepared")}
			}
			// Abort tombstones prevent a delayed prepare from resurrecting a branch.
			s.Branches[c.ID] = branchRecord{State: RolledBack}
			return Result{State: RolledBack}
		}
		if previous.State == target {
			return Result{State: target}
		}
		if previous.State != Prepared {
			return Result{Error: E(Conflict, "terminal decision cannot change")}
		}
		if target == Committed {
			for _, op := range previous.Branch.Mutations {
				s.Revision++
				value := op.Value
				if op.Delete {
					value = nil
				}
				s.Cells[op.Key] = Cell{Value: value, Revision: s.Revision, Exists: !op.Delete}
			}
		}
		for _, k := range append(checkKeys(previous.Branch.Checks), mutationKeys(previous.Branch.Mutations)...) {
			delete(s.Locks, k)
		}
		previous.State = target
		s.Branches[c.ID] = previous
		return Result{State: target}
	case "branch_status":
		b, ok := s.Branches[c.ID]
		if !ok {
			return Result{Error: E(NotFound, "branch not found")}
		}
		return Result{State: b.State}
	case "begin":
		if s.Maintenance != "" {
			return Result{Error: E(InDoubt, "cluster maintenance is active")}
		}
		if c.Request == nil {
			return Result{Error: E(Invalid, "request required")}
		}
		r, err := Normalize(*c.Request)
		if err != nil {
			return Result{Error: err.(*Error)}
		}
		digest := Digest(r)
		if previous, ok := s.Journal[r.ID]; ok {
			if previous.Digest != digest {
				return Result{Error: E(Mismatch, "transaction id reused with different request")}
			}
			return Result{Record: &previous}
		}
		record := Record{Request: r, Digest: digest, State: Preparing}
		s.Journal[r.ID] = record
		return Result{Record: &record}
	case "decide":
		if c.Decision != Committed && c.Decision != RolledBack {
			return Result{Error: E(Invalid, "invalid decision")}
		}
		r, ok := s.Journal[c.ID]
		if !ok {
			return Result{Error: E(NotFound, "transaction not found")}
		}
		// First durable decision wins, including concurrent execute/recover races.
		if r.State == Preparing {
			r.State = c.Decision
			s.Journal[c.ID] = r
		}
		return Result{Record: &r}
	case "done":
		r, ok := s.Journal[c.ID]
		if !ok {
			return Result{Error: E(NotFound, "transaction not found")}
		}
		if r.State == Preparing {
			return Result{Error: E(Conflict, "decision not durable yet")}
		}
		r.Done = true
		s.Journal[c.ID] = r
		return Result{Record: &r}
	case "status":
		r, ok := s.Journal[c.ID]
		if !ok {
			return Result{Error: E(NotFound, "transaction not found")}
		}
		return Result{Record: &r}
	case "pending":
		var records []Record
		for _, r := range s.Journal {
			if !r.Done {
				records = append(records, r)
			}
		}
		sort.Slice(records, func(i, j int) bool { return records[i].Request.ID < records[j].Request.ID })
		return Result{Records: records}
	default:
		return Result{Error: E(Invalid, "unknown command %q", c.Op)}
	}
}
func (m *Machine) Snapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return json.Marshal(m.data)
}
func (m *Machine) Restore(b []byte) error {
	var s image
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	if s.Version != 1 || s.Cells == nil || s.Locks == nil || s.Branches == nil || s.Journal == nil {
		return E(Invalid, "incompatible or incomplete snapshot")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data = s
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
