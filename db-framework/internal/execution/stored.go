package execution

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	. "dbplan/framework/api"
	"dbplan/storage"
)

// Stored materializes a deterministic state machine in engine records. Its
// generation is a rebuildable cache of the authoritative replication history.
// A restart rebuilds it from the committed checkpoint/log, never from possibly
// ahead-of-commit cache writes. No user data or version map is retained in Go.
type Stored struct {
	mu     sync.Mutex
	engine storage.Engine
	scan   storage.RangeScanner
	prefix string
	legacy []byte
}
type storedMeta struct {
	Revision, Applied uint64
	ApplyDigest       string
	Result            []byte
	Building          string
	Pins              int
	GCCursor, GCGroup string
	GCAnchor          bool
	GCSafe            uint64
	Maintenance       string `json:",omitempty"`
}
type recordTxn struct {
	s       *Stored
	meta    storedMeta
	updates map[string]storage.Update
	err     error
}

var ErrCorruptState = errors.New("corrupt execution record")

type storedRecord struct {
	Data     json.RawMessage
	Checksum string
}

func encodeStored(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	return json.Marshal(storedRecord{Data: b, Checksum: hex.EncodeToString(sum[:])})
}
func decodeStored(b []byte, v any) error {
	var record storedRecord
	if err := json.Unmarshal(b, &record); err != nil {
		return fmt.Errorf("%w: %v", ErrCorruptState, err)
	}
	sum := sha256.Sum256(record.Data)
	if record.Data == nil || hex.EncodeToString(sum[:]) != record.Checksum {
		return ErrCorruptState
	}
	if err := json.Unmarshal(record.Data, v); err != nil {
		return fmt.Errorf("%w: %v", ErrCorruptState, err)
	}
	return nil
}

func cacheRoot(shard string) string { return "execution/v2/" + hex.EncodeToString([]byte(shard)) + "/" }
func rangeEnd(b []byte) []byte {
	x := bytes.Clone(b)
	for i := len(x) - 1; i >= 0; i-- {
		if x[i] != 255 {
			x[i]++
			return x[:i+1]
		}
	}
	return nil
}
func deleteRecords(e storage.Engine, scan storage.RangeScanner, start, end []byte) error {
	if d, ok := e.(storage.RangeDeleter); ok {
		return d.DeleteRange(start, end)
	}
	for {
		pairs, err := scan.ScanRange(start, end, 64)
		if err != nil {
			return err
		}
		if len(pairs) == 0 {
			return nil
		}
		updates := make([]storage.Update, 0, len(pairs))
		for _, p := range pairs {
			updates = append(updates, storage.Update{Key: p.Key, Delete: true})
		}
		if err = e.Write(updates); err != nil {
			return err
		}
		start = append(bytes.Clone(pairs[len(pairs)-1].Key), 0)
	}
}
func ResetCache(e storage.Engine, shard string) error {
	scan, ok := e.(storage.RangeScanner)
	if !ok {
		return nil
	}
	p := []byte(cacheRoot(shard))
	return deleteRecords(e, scan, p, rangeEnd(p))
}
func NewStored(e storage.Engine, shard string) (*Stored, error) {
	scan, ok := e.(storage.RangeScanner)
	if !ok {
		return nil, fmt.Errorf("stored execution requires RangeScanner")
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	s := &Stored{engine: e, scan: scan, prefix: cacheRoot(shard) + hex.EncodeToString(id[:]) + "/"}
	b, _ := encodeStored(storedMeta{})
	if err := e.Write([]storage.Update{{Key: []byte(s.prefix + "m"), Value: b}}); err != nil {
		return nil, err
	}
	return s, nil
}
func (s *Stored) Discard() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := []byte(s.prefix)
	return deleteRecords(s.engine, s.scan, p, rangeEnd(p))
}
func recordKey(kind, key string) string { return kind + "/" + hex.EncodeToString([]byte(key)) }
func versionPrefix(key string) string   { return recordKey("v", key) + "/" }
func versionKey(key string, rev uint64) string {
	return fmt.Sprintf("%s%016x", versionPrefix(key), ^rev)
}
func (t *recordTxn) get(key string, out any) bool {
	if t.err != nil {
		return false
	}
	var b []byte
	if u, ok := t.updates[key]; ok {
		if u.Delete {
			return false
		}
		b = u.Value
	} else {
		b, t.err = t.s.engine.Get([]byte(t.s.prefix + key))
	}
	if t.err != nil || b == nil {
		return false
	}
	t.err = decodeStored(b, out)
	return t.err == nil
}
func (t *recordTxn) put(key string, value any) {
	if t.err != nil {
		return
	}
	b, err := encodeStored(value)
	if err != nil {
		t.err = err
		return
	}
	t.updates[key] = storage.Update{Key: []byte(t.s.prefix + key), Value: b}
}
func (t *recordTxn) del(key string) {
	t.updates[key] = storage.Update{Key: []byte(t.s.prefix + key), Delete: true}
}
func (t *recordTxn) page(prefix, after string, limit int) []storage.Pair {
	start := []byte(t.s.prefix + prefix)
	if after != "" {
		start = append([]byte(t.s.prefix+after), 0)
	}
	rows, err := t.s.scan.ScanRange(start, rangeEnd([]byte(t.s.prefix+prefix)), limit)
	if err != nil {
		t.err = err
	}
	return rows
}
func (s *Stored) Apply(c Command) (Result, error) { return s.ApplyAt(0, "", c) }
func (s *Stored) ApplyAt(index uint64, digest string, c Command) (Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := &recordTxn{s: s, updates: map[string]storage.Update{}}
	if !t.get("m", &t.meta) && t.err == nil {
		t.err = ErrCorruptState
	}
	if t.err != nil {
		return Result{}, t.err
	}
	if index > 0 && t.meta.Applied > 0 {
		if index == t.meta.Applied {
			if digest != t.meta.ApplyDigest {
				return Result{}, fmt.Errorf("applied log digest mismatch")
			}
			var r Result
			err := json.Unmarshal(t.meta.Result, &r)
			return r, err
		}
		if index != t.meta.Applied+1 {
			return Result{}, fmt.Errorf("noncontiguous application position")
		}
	}
	before := t.meta
	r := s.apply(t, c)
	if t.err != nil {
		return Result{}, t.err
	}
	if r.Error != nil {
		t.updates = map[string]storage.Update{}
		t.meta = before
	}
	if index > 0 {
		t.meta.Applied = index
		t.meta.ApplyDigest = digest
		t.meta.Result, _ = json.Marshal(r)
	}
	if len(t.updates) > 0 || index > 0 {
		t.put("m", t.meta)
		keys := make([]string, 0, len(t.updates))
		for key := range t.updates {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		updates := make([]storage.Update, 0, len(keys))
		for _, key := range keys {
			updates = append(updates, t.updates[key])
		}
		if err := s.engine.Write(updates); err != nil {
			return Result{}, err
		}
		s.legacy = nil
	}
	return r, nil
}
func (s *Stored) apply(t *recordTxn, c Command) Result {
	switch c.Op {
	case "maintenance_start":
		if c.ID == "" || len(c.ID) > 128 {
			return Result{Error: E(Invalid, "maintenance ID required")}
		}
		if t.meta.Maintenance != "" && t.meta.Maintenance != c.ID {
			return Result{Error: E(Conflict, "another maintenance operation is active")}
		}
		if t.meta.Building != "" || len(t.page("p/", "", 1)) > 0 {
			return Result{Error: E(InDoubt, "finish snapshot construction and pending transactions first")}
		}
		t.meta.Maintenance = c.ID
		return Result{}
	case "maintenance_end":
		if c.ID == "" {
			return Result{Error: E(Invalid, "maintenance ID required")}
		}
		if t.meta.Maintenance != "" && t.meta.Maintenance != c.ID {
			return Result{Error: E(Conflict, "maintenance ID differs")}
		}
		t.meta.Maintenance = ""
		return Result{}
	case "direct":
		if c.ID == "" || len(c.ID) > 128 || c.Branch == nil {
			return Result{Error: E(Invalid, "direct ID and branch required")}
		}
		if err := ValidateBranch(*c.Branch); err != nil {
			return Result{Error: err.(*Error)}
		}
		digest := Digest(c.Branch)
		var previous string
		if t.get(recordKey("d", c.ID), &previous) {
			if previous != digest {
				return Result{Error: E(Mismatch, "direct ID reused")}
			}
			return Result{State: Committed}
		}
		if t.meta.Building != "" || t.meta.Maintenance != "" {
			return Result{Error: E(InDoubt, "snapshot is building")}
		}
		for _, key := range append(checkKeys(c.Branch.Checks), mutationKeys(c.Branch.Mutations)...) {
			var owner string
			t.get(recordKey("l", key), &owner)
			if owner != "" {
				return Result{Error: E(Conflict, "key is locked")}
			}
		}
		for _, check := range c.Branch.Checks {
			var cell Cell
			t.get(recordKey("c", check.Key), &cell)
			if cell.Revision != check.Revision {
				return Result{Error: E(Conflict, "revision changed")}
			}
		}
		if uint64(len(c.Branch.Mutations)) > ^uint64(0)-t.meta.Revision {
			return Result{Error: E(Unavailable, "revision exhausted")}
		}
		for _, op := range c.Branch.Mutations {
			t.meta.Revision++
			cell := Cell{Value: op.Value, Revision: t.meta.Revision, Exists: !op.Delete}
			if op.Delete {
				cell.Value = nil
			}
			t.put(recordKey("c", op.Key), cell)
			t.put(versionKey(op.Key, cell.Revision), cell)
		}
		t.put(recordKey("d", c.ID), digest)
		return Result{State: Committed}
	case "get", "get_at":
		if c.Key == "" {
			return Result{Error: E(Invalid, "key required")}
		}
		var cell Cell
		if c.Op == "get" {
			var owner string
			t.get(recordKey("l", c.Key), &owner)
			if owner != "" {
				return Result{Error: E(Locked, "key has an unresolved prepared transaction")}
			}
			t.get(recordKey("c", c.Key), &cell)
		} else {
			var cut uint64
			if !t.get(recordKey("q", c.ID), &cut) || cut != c.Version {
				return Result{Error: E(NotFound, "snapshot pin unavailable")}
			}
			prefix := versionPrefix(c.Key)
			rows, err := s.scan.ScanRange([]byte(s.prefix+versionKey(c.Key, cut)), rangeEnd([]byte(s.prefix+prefix)), 1)
			if err != nil {
				t.err = err
				return Result{}
			}
			if len(rows) > 0 {
				t.err = decodeStored(rows[0].Value, &cell)
			}
		}
		return Result{Cell: &cell}
	case "prepare":
		if c.ID == "" || c.Branch == nil {
			return Result{Error: E(Invalid, "branch and id required")}
		}
		if err := ValidateBranch(*c.Branch); err != nil {
			return Result{Error: err.(*Error)}
		}
		var prev branchRecord
		if t.get(recordKey("b", c.ID), &prev) {
			if prev.State == RolledBack {
				return Result{Error: E(Aborted, "branch already aborted"), State: prev.State}
			}
			if prev.Digest != Digest(c.Branch) {
				return Result{Error: E(Mismatch, "branch id reused")}
			}
			return Result{State: prev.State}
		}
		keys := append(checkKeys(c.Branch.Checks), mutationKeys(c.Branch.Mutations)...)
		for _, key := range keys {
			var owner string
			t.get(recordKey("l", key), &owner)
			if owner != "" && owner != c.ID {
				return Result{Error: E(Conflict, "key is locked")}
			}
		}
		for _, check := range c.Branch.Checks {
			var cell Cell
			t.get(recordKey("c", check.Key), &cell)
			if cell.Revision != check.Revision {
				return Result{Error: E(Conflict, "revision changed")}
			}
		}
		for _, key := range keys {
			t.put(recordKey("l", key), c.ID)
		}
		t.put(recordKey("b", c.ID), branchRecord{Branch: *c.Branch, Digest: Digest(c.Branch), State: Prepared})
		return Result{State: Prepared}
	case "commit", "rollback":
		if c.ID == "" {
			return Result{Error: E(Invalid, "id required")}
		}
		target := Committed
		if c.Op == "rollback" {
			target = RolledBack
		}
		var prev branchRecord
		if !t.get(recordKey("b", c.ID), &prev) {
			if target == Committed {
				return Result{Error: E(NotFound, "branch not prepared")}
			}
			t.put(recordKey("b", c.ID), branchRecord{State: RolledBack})
			return Result{State: RolledBack}
		}
		if prev.State == target {
			return Result{State: target}
		}
		if prev.State != Prepared {
			return Result{Error: E(Conflict, "terminal decision cannot change")}
		}
		if target == Committed {
			if uint64(len(prev.Branch.Mutations)) > ^uint64(0)-t.meta.Revision {
				return Result{Error: E(Unavailable, "revision exhausted")}
			}
			for _, op := range prev.Branch.Mutations {
				t.meta.Revision++
				cell := Cell{Value: op.Value, Revision: t.meta.Revision, Exists: !op.Delete}
				if op.Delete {
					cell.Value = nil
				}
				t.put(recordKey("c", op.Key), cell)
				t.put(versionKey(op.Key, cell.Revision), cell)
			}
		}
		for _, key := range append(checkKeys(prev.Branch.Checks), mutationKeys(prev.Branch.Mutations)...) {
			t.del(recordKey("l", key))
		}
		prev.State = target
		// The digest and terminal state suffice for retries. Prepared payloads
		// remain complete until finalization; terminal branches release them.
		prev.Branch = Branch{}
		t.put(recordKey("b", c.ID), prev)
		return Result{State: target}
	case "branch_status":
		var b branchRecord
		if !t.get(recordKey("b", c.ID), &b) {
			return Result{Error: E(NotFound, "branch not found")}
		}
		return Result{State: b.State}
	case "begin":
		if c.Request == nil {
			return Result{Error: E(Invalid, "request required")}
		}
		r, err := Normalize(*c.Request)
		if err != nil {
			return Result{Error: err.(*Error)}
		}
		var prev Record
		if t.get(recordKey("j", r.ID), &prev) {
			if prev.Digest != Digest(r) {
				return Result{Error: E(Mismatch, "transaction id reused")}
			}
			return Result{Record: &prev}
		}
		if t.meta.Building != "" || t.meta.Maintenance != "" {
			return Result{Error: E(InDoubt, "snapshot %s is building", t.meta.Building)}
		}
		record := Record{Request: r, Digest: Digest(r), State: Preparing}
		t.put(recordKey("j", r.ID), record)
		t.put(recordKey("p", r.ID), r.ID)
		return Result{Record: &record}
	case "decide", "done", "status":
		var r Record
		if !t.get(recordKey("j", c.ID), &r) {
			return Result{Error: E(NotFound, "transaction not found")}
		}
		if c.Op == "decide" {
			if c.Decision != Committed && c.Decision != RolledBack {
				return Result{Error: E(Invalid, "invalid decision")}
			}
			if r.State == Preparing {
				r.State = c.Decision
				t.put(recordKey("j", c.ID), r)
			}
		}
		if c.Op == "done" {
			if r.State == Preparing {
				return Result{Error: E(Conflict, "decision not durable yet")}
			}
			r.Done = true
			t.put(recordKey("j", c.ID), r)
			t.del(recordKey("p", c.ID))
		}
		return Result{Record: &r}
	case "pending":
		var records []Record
		after := ""
		for {
			rows := t.page("p/", after, 64)
			if len(rows) == 0 {
				break
			}
			for _, row := range rows {
				var id string
				if err := decodeStored(row.Value, &id); err != nil {
					t.err = err
					return Result{}
				}
				var r Record
				t.get(recordKey("j", id), &r)
				records = append(records, r)
			}
			after = strings.TrimPrefix(string(rows[len(rows)-1].Key), s.prefix)
		}
		sort.Slice(records, func(i, j int) bool { return records[i].Request.ID < records[j].Request.ID })
		return Result{Records: records}
	case "pin":
		if c.ID == "" || len(c.ID) > 128 {
			return Result{Error: E(Invalid, "snapshot id required")}
		}
		var cut uint64
		if t.get(recordKey("q", c.ID), &cut) {
			return Result{Version: cut}
		}
		if t.meta.Pins >= 128 {
			return Result{Error: E(Unavailable, "snapshot pin limit reached")}
		}
		t.put(recordKey("q", c.ID), t.meta.Revision)
		t.meta.Pins++
		return Result{Version: t.meta.Revision}
	case "unpin":
		var cut uint64
		if t.get(recordKey("q", c.ID), &cut) {
			t.del(recordKey("q", c.ID))
			t.meta.Pins--
		}
		return Result{}
	case "snapshot_building":
		if t.meta.Maintenance != "" {
			return Result{Snapshot: &Snapshot{ID: t.meta.Maintenance, State: "maintenance"}}
		}
		return Result{Snapshot: &Snapshot{ID: t.meta.Building, State: "building"}}
	case "active_snapshots":
		out := Result{}
		for _, row := range t.page("q/", "", 129) {
			key := strings.TrimPrefix(string(row.Key), s.prefix+"q/")
			id, err := hex.DecodeString(key)
			if err != nil {
				t.err = ErrCorruptState
				return Result{}
			}
			out.Snapshots = append(out.Snapshots, Snapshot{ID: string(id), State: "ready"})
		}
		if t.meta.Building != "" {
			out.Snapshots = append(out.Snapshots, Snapshot{ID: t.meta.Building, State: "building"})
		}
		return out
	case "snapshot_start", "snapshot_ready", "snapshot_close", "snapshot_status":
		return s.snapshotCommand(t, c)
	case "gc":
		return s.gc(t, c.Limit)
	default:
		return Result{Error: E(Invalid, "unknown command %q", c.Op)}
	}
}
func (s *Stored) snapshotCommand(t *recordTxn, c Command) Result {
	if c.ID == "" || len(c.ID) > 128 {
		return Result{Error: E(Invalid, "snapshot id required")}
	}
	var snap Snapshot
	exists := t.get(recordKey("s", c.ID), &snap)
	if c.Op == "snapshot_status" {
		if !exists {
			return Result{Error: E(NotFound, "snapshot not found")}
		}
		return Result{Snapshot: &snap}
	}
	if c.Op == "snapshot_start" {
		if t.meta.Maintenance != "" {
			return Result{Error: E(InDoubt, "cluster maintenance is active")}
		}
		if exists {
			return Result{Snapshot: &snap}
		}
		if t.meta.Building != "" {
			return Result{Error: E(InDoubt, "another snapshot is building")}
		}
		if len(t.page("p/", "", 1)) > 0 {
			return Result{Error: E(InDoubt, "pending transactions prevent a snapshot barrier")}
		}
		snap = Snapshot{ID: c.ID, State: "building"}
		t.meta.Building = c.ID
	}
	if c.Op == "snapshot_ready" {
		if !exists || snap.State == "closed" {
			return Result{Error: E(Aborted, "snapshot is closed or missing")}
		}
		if snap.State == "ready" {
			if Digest(snap.Cuts) != Digest(c.Cuts) {
				return Result{Error: E(Mismatch, "snapshot cut changed")}
			}
			return Result{Snapshot: &snap}
		}
		if len(c.Cuts) == 0 || t.meta.Building != c.ID {
			return Result{Error: E(Invalid, "snapshot cuts required")}
		}
		snap.Cuts = c.Cuts
		snap.State = "ready"
		t.meta.Building = ""
	}
	if c.Op == "snapshot_close" {
		snap.ID = c.ID
		snap.State = "closed"
		if t.meta.Building == c.ID {
			t.meta.Building = ""
		}
	}
	t.put(recordKey("s", c.ID), snap)
	return Result{Snapshot: &snap}
}
func (s *Stored) gc(t *recordTxn, limit int) Result {
	if limit <= 0 || limit > 256 {
		limit = 128
	}
	if t.meta.GCCursor == "" {
		t.meta.GCSafe = t.meta.Revision
		for _, row := range t.page("q/", "", 129) {
			var cut uint64
			if err := decodeStored(row.Value, &cut); err != nil {
				t.err = err
				return Result{}
			}
			if cut < t.meta.GCSafe {
				t.meta.GCSafe = cut
			}
		}
		t.meta.GCGroup = ""
		t.meta.GCAnchor = false
	}
	rows := t.page("v/", t.meta.GCCursor, limit)
	removed := 0
	for _, row := range rows {
		key := strings.TrimPrefix(string(row.Key), s.prefix)
		at := strings.LastIndex(key, "/")
		if at < 0 {
			t.err = fmt.Errorf("invalid version key")
			return Result{}
		}
		group := key[:at]
		if group != t.meta.GCGroup {
			t.meta.GCGroup = group
			t.meta.GCAnchor = false
		}
		var cell Cell
		if err := decodeStored(row.Value, &cell); err != nil {
			t.err = err
			return Result{}
		}
		if cell.Revision <= t.meta.GCSafe {
			if t.meta.GCAnchor {
				t.del(key)
				removed++
			} else {
				t.meta.GCAnchor = true
			}
		}
		t.meta.GCCursor = key
	}
	if len(rows) < limit {
		t.meta.GCCursor = ""
		t.meta.GCGroup = ""
		t.meta.GCAnchor = false
	}
	// Persist cursor even on an empty page.
	t.put("m", t.meta)
	return Result{Count: removed, Version: t.meta.GCSafe, More: len(rows) == limit}
}
