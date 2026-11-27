// Package kv implements KV SQL sessions independently of the wire protocol.
package kv

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"unicode/utf8"

	core "dbplan/framework/api"
	"dbplan/framework/frontend"
	"dbplan/framework/model"
	"dbplan/framework/query/kvsql"
	"dbplan/framework/session"
)

const Version = "8.0.0-dbplan-kv"

type Session struct {
	env               session.Environment
	autocommit        bool
	view              session.View
	writes            map[string]model.Write
	reads             map[string]bool
	closed, uncertain bool
}

func NewFactory(e session.Environment) (frontend.SessionFactory, error) {
	if e.Store == nil || e.Compiler == nil || e.Database == "" {
		return nil, fmt.Errorf("KV store, compiler and database required")
	}
	return func() frontend.Session { return &Session{env: e, autocommit: true} }, nil
}
func (s *Session) UseDatabase(name string) error {
	if name != s.env.Database {
		return frontend.E(1049, "42000", "unknown database %q", name)
	}
	return nil
}
func (s *Session) Prepare(sql string) (frontend.Statement, error) { return s.env.Compiler.Compile(sql) }
func (s *Session) State() frontend.State {
	return frontend.State{Autocommit: s.autocommit, InTransaction: s.view != nil}
}
func id() (string, error) {
	var b [16]byte
	_, err := rand.Read(b[:])
	return "sql-" + hex.EncodeToString(b[:]), err
}
func unsupported() error {
	return frontend.E(1235, "42000", "transactions are disabled by this profile")
}
func (s *Session) begin(ctx context.Context) error {
	if s.env.Transactions == nil {
		return unsupported()
	}
	if s.view != nil {
		return frontend.E(1235, "42000", "nested BEGIN is outside the mysql-kv subset")
	}
	name, err := id()
	if err != nil {
		return err
	}
	v, err := s.env.Transactions.Begin(ctx, name)
	if err != nil {
		return sqlError(err)
	}
	s.view = v
	s.writes = map[string]model.Write{}
	s.reads = map[string]bool{}
	return nil
}
func (s *Session) release(ctx context.Context) error {
	if s.view == nil {
		return nil
	}
	if err := s.view.Close(ctx); err != nil {
		s.uncertain = true
		return sqlError(err)
	}
	s.view = nil
	s.writes = nil
	s.reads = nil
	return nil
}
func (s *Session) finish(ctx context.Context, commit bool) error {
	if s.env.Transactions == nil {
		return unsupported()
	}
	if s.view == nil {
		return nil
	}
	var err error
	if commit && len(s.writes) > 0 {
		name, e := id()
		if e != nil {
			return e
		}
		keys := make([]string, 0, len(s.writes))
		for k := range s.writes {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		writes := make([]model.Write, 0, len(keys))
		for _, k := range keys {
			writes = append(writes, s.writes[k])
		}
		_, err = s.view.Write(ctx, name, writes)
		if err != nil && !knownRejection(err) {
			s.uncertain = true
			err = frontend.E(1105, "HY000", "commit outcome requires recovery; request %s: %v", name, err)
		}
	}
	closeErr := s.release(ctx)
	if err != nil {
		return sqlError(err)
	}
	return closeErr
}
func knownRejection(err error) bool {
	var e *core.Error
	return errors.As(err, &e) && (e.Code == core.Conflict || e.Code == core.Aborted || e.Code == core.Invalid || e.Code == core.Disabled || e.Code == core.Unsupported)
}
func (s *Session) Close(ctx context.Context) error { s.closed = true; return s.release(ctx) }
func (s *Session) Execute(ctx context.Context, statement frontend.Statement, args []any) (frontend.Result, error) {
	if s.closed || s.uncertain {
		return frontend.Result{}, frontend.E(1105, "HY000", "session unavailable; reconnect and check the reported request outcome")
	}
	p, ok := statement.(*kvsql.Plan)
	if !ok {
		return frontend.Result{}, frontend.E(1235, "42000", "incompatible query plan")
	}
	if len(args) != p.Count {
		return frontend.Result{}, frontend.E(1210, "HY000", "expected %d parameters, got %d", p.Count, len(args))
	}
	if p.Database != "" {
		if err := s.UseDatabase(p.Database); err != nil {
			return frontend.Result{}, err
		}
	}
	result := frontend.Result{Columns: p.Columns()}
	switch p.Op {
	case "use", "noop":
		return result, nil
	case "one":
		result.Rows = [][]any{{int64(1)}}
		return result, nil
	case "version":
		result.Rows = [][]any{{Version}}
		return result, nil
	case "database":
		result.Rows = [][]any{{s.env.Database}}
		return result, nil
	case "autocommit":
		v := int64(0)
		if s.autocommit {
			v = 1
		}
		result.Rows = [][]any{{v}}
		return result, nil
	case "begin":
		return result, s.begin(ctx)
	case "commit":
		return result, s.finish(ctx, true)
	case "rollback":
		return result, s.finish(ctx, false)
	case "isolation":
		if s.env.Transactions == nil {
			return result, unsupported()
		}
		if s.view != nil {
			return result, frontend.E(1568, "25001", "transaction already active")
		}
		return result, nil
	case "set_autocommit":
		if !p.Flag && s.env.Transactions == nil {
			return result, unsupported()
		}
		if p.Flag && !s.autocommit {
			if err := s.finish(ctx, true); err != nil {
				return result, err
			}
		}
		s.autocommit = p.Flag
		return result, nil
	}
	if p.Op != "select" && p.Op != "insert" && p.Op != "update" && p.Op != "delete" {
		return result, frontend.E(1235, "42000", "unsupported KV execution plan")
	}
	k, err := bind(p.Key, args)
	if err != nil {
		return result, err
	}
	if len(k) == 0 || len(k) > 1024 || !utf8.Valid(k) {
		return result, frontend.E(1406, "22001", "key must be 1..1024 UTF-8 bytes")
	}
	var value []byte
	if p.Op == "insert" || p.Op == "update" {
		value, err = bind(p.Value, args)
		if err != nil {
			return result, err
		}
		if len(value) > 256*1024 {
			return result, frontend.E(1406, "22001", "value exceeds 256 KiB")
		}
	}
	// Each enabled autocommit DML statement uses the same transaction module as
	// an explicit transaction. A plain autocommit SELECT is one latest read.
	temporary := false
	if s.view == nil && s.env.Transactions != nil && (!s.autocommit || p.Op != "select") {
		if err = s.begin(ctx); err != nil {
			return result, err
		}
		temporary = s.autocommit
	}
	result, err = s.data(ctx, p, string(k), value)
	if temporary {
		if err == nil {
			err = s.finish(ctx, true)
		} else {
			_ = s.release(ctx)
		}
	}
	return result, sqlError(err)
}
func bind(v kvsql.Value, args []any) ([]byte, error) {
	if v.Slot < 0 {
		return bytes.Clone(v.Literal), nil
	}
	if v.Slot >= len(args) {
		return nil, frontend.E(1210, "HY000", "invalid parameter slot")
	}
	switch value := args[v.Slot].(type) {
	case []byte:
		return bytes.Clone(value), nil
	case string:
		return []byte(value), nil
	case nil:
		return nil, frontend.E(1048, "23000", "key and value cannot be NULL")
	default:
		return nil, frontend.E(1210, "HY000", "key and value parameters must be strings or bytes")
	}
}
func (s *Session) read(ctx context.Context, key string) (core.Cell, error) {
	if s.view != nil {
		if w, ok := s.writes[key]; ok {
			return core.Cell{Value: bytes.Clone(w.Value), Exists: !w.Delete}, nil
		}
		if !s.reads[key] && len(s.reads) >= 256 {
			return core.Cell{}, frontend.E(1235, "42000", "transaction exceeds 256 distinct point reads")
		}
		s.reads[key] = true
		r, err := s.view.Get(ctx, s.env.Database, key)
		if err != nil {
			return core.Cell{}, err
		}
		if r.Error != nil {
			return core.Cell{}, r.Error
		}
		if r.Cell == nil {
			return core.Cell{}, core.E(core.Unavailable, "missing cell")
		}
		return *r.Cell, nil
	}
	r, err := s.env.Store.Get(ctx, s.env.Database, key)
	if err != nil {
		return core.Cell{}, err
	}
	if r.Error != nil {
		return core.Cell{}, r.Error
	}
	if r.Cell == nil {
		return core.Cell{}, core.E(core.Unavailable, "missing cell")
	}
	return *r.Cell, nil
}
func (s *Session) data(ctx context.Context, p *kvsql.Plan, key string, value []byte) (frontend.Result, error) {
	for attempt := 0; attempt < 8; attempt++ {
		r := frontend.Result{Columns: p.Columns()}
		cell, err := s.read(ctx, key)
		if err != nil {
			return r, err
		}
		if p.Op == "select" {
			if cell.Exists {
				row := make([]any, len(p.Names))
				for i, n := range p.Names {
					if n == "key" {
						row[i] = key
					} else {
						row[i] = append([]byte{}, cell.Value...)
					}
				}
				r.Rows = [][]any{row}
			}
			return r, nil
		}
		if p.Op == "insert" && cell.Exists {
			return r, frontend.E(1062, "23000", "duplicate key")
		}
		if (p.Op == "update" || p.Op == "delete") && !cell.Exists {
			return r, nil
		}
		if p.Op == "update" && bytes.Equal(cell.Value, value) {
			return r, nil
		}
		w := model.Write{Namespace: s.env.Database, Key: key, Value: bytes.Clone(value), Delete: p.Op == "delete"}
		if s.view != nil {
			if _, ok := s.writes[key]; !ok && len(s.writes) >= 256 {
				return r, frontend.E(1235, "42000", "transaction exceeds 256 keys")
			}
			size := len(key) + len(value)
			for k, old := range s.writes {
				if k != key {
					size += len(k) + len(old.Value)
				}
			}
			if size > 256*1024 {
				return r, frontend.E(1235, "42000", "transaction write payload exceeds 256 KiB")
			}
			s.writes[key] = w
			r.Affected = 1
			return r, nil
		}
		name, e := id()
		if e != nil {
			return r, e
		}
		w.ExpectedRevision = &cell.Revision
		_, err = s.env.Store.WriteDirect(ctx, name, []model.Write{w})
		if err == nil {
			r.Affected = 1
			return r, nil
		}
		var ce *core.Error
		if errors.As(err, &ce) && ce.Code == core.Conflict {
			continue
		}
		if !knownRejection(err) {
			s.uncertain = true
			return r, frontend.E(1105, "HY000", "write outcome requires recovery; request %s: %v", name, err)
		}
		return r, err
	}
	return frontend.Result{}, core.E(core.Conflict, "concurrent modification; retry statement")
}
func sqlError(err error) error {
	if err == nil {
		return nil
	}
	var se *frontend.Error
	if errors.As(err, &se) {
		return se
	}
	var e *core.Error
	if errors.As(err, &e) {
		switch e.Code {
		case core.Conflict, core.Aborted:
			return frontend.E(1213, "40001", "transaction conflict: %v", err)
		case core.Disabled, core.Unsupported:
			return frontend.E(1235, "42000", "%v", err)
		case core.Invalid:
			return frontend.E(1210, "HY000", "%v", err)
		}
	}
	return frontend.E(1105, "HY000", "%v", err)
}
