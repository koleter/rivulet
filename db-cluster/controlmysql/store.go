// Package controlmysql implements a shared control plane using one authoritative
// MySQL writer. The application registers its database/sql driver. GET_LOCK is
// scoped to that writer's session; the backing database's HA/fencing is external.
package controlmysql

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"dbplan/cluster"
)

type Options struct {
	DB                          *sql.DB
	Namespace                   string
	CheckInterval, CheckTimeout time.Duration
}
type Store struct {
	options  Options
	lockName string
}

func New(o Options) (*Store, error) {
	if o.DB == nil || o.Namespace == "" || len(o.Namespace) > 128 {
		return nil, fmt.Errorf("control database and namespace (1..128 bytes) required")
	}
	if o.CheckInterval == 0 {
		o.CheckInterval = time.Second
	}
	if o.CheckTimeout == 0 {
		o.CheckTimeout = 2 * time.Second
	}
	if o.CheckInterval < 0 || o.CheckTimeout < 0 {
		return nil, fmt.Errorf("invalid ownership check intervals")
	}
	hash := sha256.Sum256([]byte(o.Namespace))
	return &Store{options: o, lockName: "dbplan:" + hex.EncodeToString(hash[:28])}, nil
}

// Initialize is explicit: construction and configuration validation perform no
// database calls. DDL and the initial slot are created only by this operation.
func (s *Store) Initialize(ctx context.Context) error {
	_, err := s.options.DB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS dbplan_control (namespace VARBINARY(128) PRIMARY KEY, revision BIGINT UNSIGNED NOT NULL, generation BIGINT UNSIGNED NOT NULL, payload LONGBLOB NOT NULL, checksum CHAR(64) CHARACTER SET ascii NOT NULL) ENGINE=InnoDB`)
	if err != nil {
		return err
	}
	_, err = s.options.DB.ExecContext(ctx, `INSERT IGNORE INTO dbplan_control(namespace,revision,generation,payload,checksum) VALUES (?,0,0,?,?)`, []byte(s.options.Namespace), []byte{}, checksum(nil))
	return err
}
func checksum(b []byte) string { hash := sha256.Sum256(b); return hex.EncodeToString(hash[:]) }
func decode(revision uint64, b []byte, digest string) (cluster.Topology, error) {
	if checksum(b) != digest {
		return cluster.Topology{}, fmt.Errorf("control metadata checksum mismatch")
	}
	if revision == 0 {
		if len(b) != 0 {
			return cluster.Topology{}, fmt.Errorf("invalid initial control state")
		}
		return cluster.Topology{}, nil
	}
	var t cluster.Topology
	if err := json.Unmarshal(b, &t); err != nil {
		return t, err
	}
	if t.Revision != revision {
		return t, fmt.Errorf("control metadata revision mismatch")
	}
	return t, cluster.ValidateTopology(t)
}
func (s *Store) Snapshot(ctx context.Context) (cluster.Topology, error) {
	var revision uint64
	var data []byte
	var digest string
	err := s.options.DB.QueryRowContext(ctx, `SELECT revision,payload,checksum FROM dbplan_control WHERE namespace=?`, []byte(s.options.Namespace)).Scan(&revision, &data, &digest)
	if err != nil {
		return cluster.Topology{}, err
	}
	return decode(revision, data, digest)
}
func (*Store) Persistent() bool { return true }

type leaseKey struct{}
type lease struct {
	store *Store
	conn  *sql.Conn
	token cluster.ManagementToken
	mu    sync.Mutex
}

func (l *lease) check(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.checkLocked(ctx)
}
func (l *lease) checkLocked(ctx context.Context) error {
	var session, generation uint64
	var holder sql.NullInt64
	if err := l.conn.QueryRowContext(ctx, `SELECT CONNECTION_ID(),IS_USED_LOCK(?),generation FROM dbplan_control WHERE namespace=?`, l.store.lockName, []byte(l.store.options.Namespace)).Scan(&session, &holder, &generation); err != nil {
		return err
	}
	if !holder.Valid || uint64(holder.Int64) != session || session != l.token.Session || generation != l.token.Generation {
		return fmt.Errorf("management ownership lost")
	}
	return nil
}
func (s *Store) Acquire(ctx context.Context) (func() error, error) {
	_, release, err := s.AcquireScoped(ctx)
	return release, err
}
func (s *Store) AcquireScoped(ctx context.Context) (context.Context, func() error, error) {
	conn, err := s.options.DB.Conn(ctx)
	if err != nil {
		return ctx, nil, err
	}
	success := false
	defer func() {
		if !success {
			_ = conn.Close()
		}
	}()
	for {
		var result sql.NullInt64
		if err = conn.QueryRowContext(ctx, `SELECT GET_LOCK(?,0)`, s.lockName).Scan(&result); err != nil {
			return ctx, nil, err
		}
		if result.Valid && result.Int64 == 1 {
			break
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx, nil, ctx.Err()
		case <-timer.C:
		}
	}
	// Drop the dedicated session on any failure; a pooled connection must never
	// retain a named ownership lock after Acquire returns an error.
	drop := func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }
	defer func() {
		if !success {
			drop()
		}
	}()
	result, err := conn.ExecContext(ctx, `UPDATE dbplan_control SET generation=generation+1 WHERE namespace=? AND generation<18446744073709551615`, []byte(s.options.Namespace))
	if err != nil {
		return ctx, nil, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return ctx, nil, err
	}
	if changed != 1 {
		return ctx, nil, fmt.Errorf("control namespace absent or ownership generation exhausted")
	}
	l := &lease{store: s, conn: conn, token: cluster.ManagementToken{Domain: s.options.Namespace}}
	if err = conn.QueryRowContext(ctx, `SELECT CONNECTION_ID(),generation FROM dbplan_control WHERE namespace=?`, []byte(s.options.Namespace)).Scan(&l.token.Session, &l.token.Generation); err != nil {
		return ctx, nil, err
	}
	owned, cancel := context.WithCancel(ctx)
	owned = context.WithValue(owned, leaseKey{}, l)
	owned = cluster.WithManagementToken(owned, l.token, l.check)
	done := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(s.options.CheckInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-owned.Done():
				return
			case <-ticker.C:
				check, finish := context.WithTimeout(owned, s.options.CheckTimeout)
				err := l.check(check)
				finish()
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	var once sync.Once
	var releaseErr error
	release := func() error {
		once.Do(func() {
			close(stop)
			cancel()
			<-done
			l.mu.Lock()
			defer l.mu.Unlock()
			cleanup, finish := context.WithTimeout(context.Background(), s.options.CheckTimeout)
			defer finish()
			var released sql.NullInt64
			releaseErr = conn.QueryRowContext(cleanup, `SELECT RELEASE_LOCK(?)`, s.lockName).Scan(&released)
			if releaseErr == nil && (!released.Valid || released.Int64 != 1) {
				releaseErr = fmt.Errorf("management lock was already lost")
			}
			drop()
		})
		return releaseErr
	}
	success = true
	return owned, release, nil
}
func (s *Store) CompareAndSwap(ctx context.Context, expected uint64, next cluster.Topology) error {
	l, ok := ctx.Value(leaseKey{}).(*lease)
	if !ok || l.store != s {
		return fmt.Errorf("control mutation requires this store's scoped ownership")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkLocked(ctx); err != nil {
		return err
	}
	tx, err := l.conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var revision, generation uint64
	var b []byte
	var digest string
	if err = tx.QueryRowContext(ctx, `SELECT revision,generation,payload,checksum FROM dbplan_control WHERE namespace=? FOR UPDATE`, []byte(s.options.Namespace)).Scan(&revision, &generation, &b, &digest); err != nil {
		return err
	}
	if generation != l.token.Generation {
		return fmt.Errorf("stale management generation")
	}
	old, err := decode(revision, b, digest)
	if err != nil {
		return err
	}
	if err = cluster.ValidateTopologyTransition(old, expected, next); err != nil {
		return err
	}
	b, err = json.Marshal(next)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE dbplan_control SET revision=?,payload=?,checksum=? WHERE namespace=? AND revision=? AND generation=?`, next.Revision, b, checksum(b), []byte(s.options.Namespace), expected, generation)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return cluster.ErrTopologyConflict
	}
	return tx.Commit()
}

// Verify is used by platform agents before serializing an effect on a node.
func (s *Store) Verify(ctx context.Context, token cluster.ManagementToken) error {
	if token.Domain != s.options.Namespace || token.Generation == 0 || token.Session == 0 {
		return fmt.Errorf("invalid management token")
	}
	var generation uint64
	var holder sql.NullInt64
	if err := s.options.DB.QueryRowContext(ctx, `SELECT generation,IS_USED_LOCK(?) FROM dbplan_control WHERE namespace=?`, s.lockName, []byte(s.options.Namespace)).Scan(&generation, &holder); err != nil {
		return err
	}
	if generation != token.Generation || !holder.Valid || uint64(holder.Int64) != token.Session {
		return fmt.Errorf("stale management token")
	}
	return nil
}

var _ cluster.TopologyStore = (*Store)(nil)
var _ cluster.ScopedOwnership = (*Store)(nil)
