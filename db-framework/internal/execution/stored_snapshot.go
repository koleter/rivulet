package execution

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	. "dbplan/framework/api"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"dbplan/storage"
)

type snapshotRow struct {
	Key    string
	Value  []byte
	Count  uint64
	Digest string
}

// WriteSnapshot emits one bounded record at a time under the machine lock.
// The final count/hash detects truncation, missing rows and reordered records.
func (s *Stored) WriteSnapshot(w io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.legacy != nil {
		_, err := w.Write(s.legacy)
		return err
	}
	if _, err := io.WriteString(w, "{\"version\":2}\n"); err != nil {
		return err
	}
	h := sha256.New()
	after := []byte(s.prefix)
	end := rangeEnd(after)
	var count uint64
	for {
		rows, err := s.scan.ScanRange(after, end, 1)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			break
		}
		p := rows[0]
		var payload json.RawMessage
		if err := decodeStored(p.Value, &payload); err != nil {
			return err
		}
		row := snapshotRow{Key: strings.TrimPrefix(string(p.Key), s.prefix), Value: p.Value}
		b, err := json.Marshal(row)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		if _, err = w.Write(b); err != nil {
			return err
		}
		_, _ = h.Write(b)
		count++
		after = append(bytes.Clone(p.Key), 0)
	}
	b, err := json.Marshal(snapshotRow{Count: count, Digest: hex.EncodeToString(h.Sum(nil))})
	if err != nil {
		return err
	}
	_, err = w.Write(append(b, '\n'))
	return err
}
func (s *Stored) Snapshot() ([]byte, error) {
	var b bytes.Buffer
	err := s.WriteSnapshot(&b)
	return b.Bytes(), err
}
func (s *Stored) Restore(b []byte) error {
	if bytes.HasPrefix(b, []byte("{\"version\":2}\n")) {
		return s.ReadSnapshot(bytes.NewReader(b))
	}
	// Legacy v1 is a one-time full-image import; preserve canonical bytes until
	// the first new command, so old checkpoint validation remains meaningful.
	var old image
	if err := json.Unmarshal(b, &old); err != nil {
		return err
	}
	if old.Version != 1 || old.Cells == nil || old.Locks == nil || old.Branches == nil || old.Journal == nil {
		return fmt.Errorf("incompatible execution snapshot")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p := []byte(s.prefix)
	if err := deleteRecords(s.engine, s.scan, p, rangeEnd(p)); err != nil {
		return err
	}
	t := &recordTxn{s: s, updates: map[string]storage.Update{}, meta: storedMeta{Revision: old.Revision, Maintenance: old.Maintenance}}
	flush := func() error {
		var ops []storage.Update
		for _, u := range t.updates {
			ops = append(ops, u)
		}
		if t.err != nil {
			return t.err
		}
		if err := s.engine.Write(ops); err != nil {
			return err
		}
		t.updates = map[string]storage.Update{}
		return nil
	}
	for key, cell := range old.Cells {
		t.put(recordKey("c", key), cell)
		t.put(versionKey(key, cell.Revision), cell)
		if len(t.updates) >= 64 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	for key, owner := range old.Locks {
		t.put(recordKey("l", key), owner)
		if len(t.updates) >= 64 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	for key, branch := range old.Branches {
		t.put(recordKey("b", key), branch)
		if len(t.updates) >= 64 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	for key, digest := range old.Direct {
		t.put(recordKey("d", key), digest)
		if len(t.updates) >= 64 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	for key, r := range old.Journal {
		t.put(recordKey("j", key), r)
		if !r.Done {
			t.put(recordKey("p", key), key)
		}
		if len(t.updates) >= 64 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	t.put("m", t.meta)
	if err := flush(); err != nil {
		return err
	}
	s.legacy, _ = json.Marshal(old)
	return nil
}
func (s *Stored) ReadSnapshot(r io.Reader) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 4096), 4<<20)
	if !scanner.Scan() || scanner.Text() != "{\"version\":2}" {
		return fmt.Errorf("unsupported execution stream")
	}
	p := []byte(s.prefix)
	if err := deleteRecords(s.engine, s.scan, p, rangeEnd(p)); err != nil {
		return err
	}
	h := sha256.New()
	previous := ""
	var count uint64
	metaSeen := false
	for scanner.Scan() {
		b := bytes.Clone(scanner.Bytes())
		var row snapshotRow
		if err := json.Unmarshal(b, &row); err != nil {
			return err
		}
		if row.Digest != "" {
			if row.Key != "" || row.Value != nil || row.Count != count || row.Digest != hex.EncodeToString(h.Sum(nil)) || !metaSeen {
				return fmt.Errorf("invalid execution stream trailer")
			}
			if scanner.Scan() {
				return fmt.Errorf("trailing execution stream data")
			}
			if err := scanner.Err(); err != nil {
				return err
			}
			s.legacy = nil
			return nil
		}
		if row.Key == "" || row.Key <= previous || row.Value == nil || !validRecordKey(row.Key) {
			return fmt.Errorf("invalid execution stream row")
		}
		var payload json.RawMessage
		if err := decodeStored(row.Value, &payload); err != nil {
			return err
		}
		if row.Key == "m" {
			var m storedMeta
			if err := decodeStored(row.Value, &m); err != nil {
				return err
			}
			if m.Pins < 0 || m.Pins > 128 {
				return fmt.Errorf("invalid pin count")
			}
			metaSeen = true
		}
		if err := s.engine.Write([]storage.Update{{Key: []byte(s.prefix + row.Key), Value: row.Value}}); err != nil {
			return err
		}
		_, _ = h.Write(append(b, '\n'))
		previous = row.Key
		count++
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return fmt.Errorf("incomplete execution stream")
}
func validRecordKey(key string) bool {
	if key == "m" {
		return true
	}
	if len(key) < 3 || key[1] != '/' || !strings.Contains("cvlbjpqsd", key[:1]) {
		return false
	}
	parts := strings.Split(key[2:], "/")
	if key[0] == 'v' {
		if len(parts) != 2 || len(parts[1]) != 16 {
			return false
		}
		if _, err := hex.DecodeString(parts[1]); err != nil {
			return false
		}
	} else if len(parts) != 1 {
		return false
	}
	_, err := hex.DecodeString(parts[0])
	return err == nil
}

// ValidateSnapshot handles the old v1 state image independently of the new
// materialization's physical encoding and applied-position records.
func (s *Stored) ValidateSnapshot(b []byte) error {
	var header struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(b, &header); err != nil { // v2 is NDJSON
		current, e := s.Snapshot()
		if e != nil {
			return e
		}
		if !bytes.Equal(current, b) {
			return fmt.Errorf("snapshot state mismatch")
		}
		return nil
	}
	if header.Version != 1 {
		current, e := s.Snapshot()
		if e != nil {
			return e
		}
		if !bytes.Equal(current, b) {
			return fmt.Errorf("snapshot state mismatch")
		}
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	i := image{Version: 1, Cells: map[string]Cell{}, Locks: map[string]string{}, Branches: map[string]branchRecord{}, Journal: map[string]Record{}}
	t := &recordTxn{s: s, updates: map[string]storage.Update{}}
	t.get("m", &t.meta)
	i.Revision = t.meta.Revision
	i.Maintenance = t.meta.Maintenance
	for _, kind := range []string{"c", "l", "b", "j", "d"} {
		after := ""
		for {
			rows := t.page(kind+"/", after, 64)
			if len(rows) == 0 {
				break
			}
			for _, p := range rows {
				logical := strings.TrimPrefix(string(p.Key), s.prefix)
				key, err := hex.DecodeString(logical[2:])
				if err != nil {
					return err
				}
				switch kind {
				case "d":
					var v string
					if err = decodeStored(p.Value, &v); err != nil {
						return err
					}
					if i.Direct == nil {
						i.Direct = map[string]string{}
					}
					i.Direct[string(key)] = v
				case "c":
					var v Cell
					if err = decodeStored(p.Value, &v); err != nil {
						return err
					}
					i.Cells[string(key)] = v
				case "l":
					var v string
					if err = decodeStored(p.Value, &v); err != nil {
						return err
					}
					i.Locks[string(key)] = v
				case "b":
					var v branchRecord
					if err = decodeStored(p.Value, &v); err != nil {
						return err
					}
					i.Branches[string(key)] = v
				case "j":
					var v Record
					if err = decodeStored(p.Value, &v); err != nil {
						return err
					}
					i.Journal[string(key)] = v
				}
			}
			after = strings.TrimPrefix(string(rows[len(rows)-1].Key), s.prefix)
		}
	}
	if t.err != nil {
		return t.err
	}
	var expected image
	if err := json.Unmarshal(b, &expected); err != nil {
		return err
	}
	for id, branch := range i.Branches {
		if branch.State == Committed || branch.State == RolledBack {
			branch.Branch = Branch{}
			i.Branches[id] = branch
		}
	}
	for id, branch := range expected.Branches {
		if branch.State == Committed || branch.State == RolledBack {
			branch.Branch = Branch{}
			expected.Branches[id] = branch
		}
	}
	b, err := json.Marshal(expected)
	if err != nil {
		return err
	}
	canonical, err := json.Marshal(i)
	if err != nil {
		return err
	}
	if !bytes.Equal(canonical, b) {
		return fmt.Errorf("legacy snapshot state mismatch")
	}
	return nil
}
