package profile

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	core "dbplan/framework/api"
	mysqldriver "github.com/go-sql-driver/mysql"
)

func testConfig(t *testing.T, module string, transactions bool) Config {
	t.Helper()
	c := Config{Version: 1, Profile: "mysql-kv", Storage: StorageConfig{Mode: "memory", Module: module}, Transactions: TransactionConfig{Enabled: transactions}, MySQL: MySQLConfig{Address: "127.0.0.1:0", User: "app", Password: "test-password", Database: "app"}}
	if module != "memory" {
		c.Storage.Mode = "disk"
		c.Storage.Path = filepath.Join(t.TempDir(), "store")
	}
	return c
}
func start(t *testing.T, c Config) *Runtime {
	t.Helper()
	r, err := New(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeRuntime(t, r) })
	return r
}
func closeRuntime(t *testing.T, r *Runtime) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := r.Close(ctx); err != nil {
		t.Error(err)
	}
}
func connect(t *testing.T, r *Runtime) *sql.DB {
	t.Helper()
	c := mysqldriver.NewConfig()
	c.User = "app"
	c.Passwd = "test-password"
	c.Net = "tcp"
	c.Addr = r.Address()
	c.DBName = "app"
	c.Timeout = testControlTimeout(3 * time.Second)
	c.ReadTimeout = testControlTimeout(30 * time.Second)
	c.WriteTimeout = testControlTimeout(30 * time.Second)
	db, err := sql.Open("mysql", c.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(8)
	t.Cleanup(func() { _ = db.Close() })
	if err = db.Ping(); err != nil {
		t.Fatal(err)
	}
	return db
}
func exec(t *testing.T, db interface {
	Exec(string, ...any) (sql.Result, error)
}, query string, args ...any) sql.Result {
	t.Helper()
	r, err := db.Exec(query, args...)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return r
}
func get(t *testing.T, db interface{ QueryRow(string, ...any) *sql.Row }, key string) ([]byte, error) {
	t.Helper()
	var value []byte
	err := db.QueryRow("SELECT value FROM kv WHERE `key` = ?", key).Scan(&value)
	return value, err
}
func want(t *testing.T, db interface{ QueryRow(string, ...any) *sql.Row }, key string, value []byte) {
	t.Helper()
	actual, err := get(t, db, key)
	if err != nil || !bytes.Equal(actual, value) {
		t.Fatalf("key %q = %q, %v; want %q", key, actual, err, value)
	}
}
func missing(t *testing.T, db interface{ QueryRow(string, ...any) *sql.Row }, key string) {
	t.Helper()
	_, err := get(t, db, key)
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("key %q should be absent: %v", key, err)
	}
}
func errorCode(t *testing.T, err error, code uint16) {
	t.Helper()
	var e *mysqldriver.MySQLError
	if !errors.As(err, &e) || e.Number != code {
		t.Fatalf("error = %v, want MySQL code %d", err, code)
	}
}
func TestMySQLKVConformance(t *testing.T) {
	for _, module := range []string{"memory", "bolt", "pebble"} {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/transactions=%v", module, enabled), func(t *testing.T) {
				c := testConfig(t, module, enabled)
				r := start(t, c)
				db := connect(t, r)
				var one int
				if err := db.QueryRow("SELECT 1").Scan(&one); err != nil || one != 1 {
					t.Fatalf("SELECT 1: %d %v", one, err)
				}
				value := []byte{0, 1, 255, '\'', '"', '\\', '\n'}
				key := "中文-key'; DROP TABLE kv; --"
				exec(t, db, "INSERT INTO kv (`key`, value) VALUES (?, ?)", key, value)
				want(t, db, key, value)
				_, err := db.Exec("INSERT INTO kv (`key`,value) VALUES (?,?)", key, "duplicate")
				errorCode(t, err, 1062)
				_, err = db.Exec("INSERT INTO kv (`key`,value) VALUES (?,?)", "null", nil)
				errorCode(t, err, 1048)
				exec(t, db, "INSERT INTO kv (`key`,value) VALUES ('empty','')")
				var empty sql.NullString
				if err = db.QueryRow("SELECT value FROM kv WHERE `key`='empty'").Scan(&empty); err != nil || !empty.Valid || empty.String != "" {
					t.Fatalf("empty value was NULL: %+v %v", empty, err)
				}
				missing(t, db, "absent")
				st, err := db.Prepare("SELECT `key`, value FROM kv WHERE `key` = ?")
				if err != nil {
					t.Fatal(err)
				}
				var gotKey string
				var got []byte
				if err = st.QueryRow(key).Scan(&gotKey, &got); err != nil || gotKey != key || !bytes.Equal(got, value) {
					t.Fatalf("prepared binary result: %q %x %v", gotKey, got, err)
				}
				_ = st.Close()
				changed := exec(t, db, "UPDATE kv SET value=? WHERE `key`=?", value, key)
				if n, _ := changed.RowsAffected(); n != 0 {
					t.Fatalf("unchanged UPDATE affected %d", n)
				}
				for _, query := range []string{"SELECT * FROM kv", "CREATE TABLE t (id INT)", "SELECT * FROM kv WHERE `key`='empty'; DELETE FROM kv WHERE `key`='empty'", "SELECT * FROM kv JOIN other ON 1=1"} {
					_, err = db.Exec(query)
					errorCode(t, err, 1235)
				}
				want(t, db, "empty", []byte{})
				if enabled {
					transactional(t, db, r)
				} else {
					_, err = db.Begin()
					errorCode(t, err, 1235)
					_, err = db.Exec("SET autocommit=0")
					errorCode(t, err, 1235)
					pending, e := core.Call(context.Background(), r.kernel.Backend("kv"), core.Command{Op: "pending"})
					if e != nil || len(pending.Records) != 0 {
						t.Fatalf("direct write created transaction journal: %+v %v", pending, e)
					}
				}
				exec(t, db, "DELETE FROM kv WHERE `key`=?", key)
				missing(t, db, key)
				exec(t, db, "INSERT INTO kv (`key`,value) VALUES (?,?)", key, value)
				_ = db.Close()
				closeRuntime(t, r)
				// Both modes can change the transaction setting on restart without
				// changing the physical data identity or adopting an old format.
				c.Transactions.Enabled = !enabled
				r2 := start(t, c)
				db2 := connect(t, r2)
				if module == "memory" {
					missing(t, db2, key)
				} else {
					want(t, db2, key, value)
				}
			})
		}
	}
}
func transactional(t *testing.T, db *sql.DB, r *Runtime) {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	exec(t, tx, "INSERT INTO kv (`key`,value) VALUES ('tx-a','first')")
	want(t, tx, "tx-a", []byte("first"))
	missing(t, db, "tx-a")
	exec(t, tx, "UPDATE kv SET value='second' WHERE `key`='tx-a'")
	exec(t, tx, "INSERT INTO kv (`key`,value) VALUES ('tx-b','both')")
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	want(t, db, "tx-a", []byte("second"))
	want(t, db, "tx-b", []byte("both"))
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	exec(t, tx, "DELETE FROM kv WHERE `key`='tx-a'")
	missing(t, tx, "tx-a")
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	want(t, db, "tx-a", []byte("second"))
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	want(t, tx, "tx-a", []byte("second"))
	exec(t, db, "UPDATE kv SET value='outside' WHERE `key`='tx-a'")
	want(t, tx, "tx-a", []byte("second"))
	exec(t, tx, "INSERT INTO kv (`key`,value) VALUES ('must-abort','x')")
	errorCode(t, tx.Commit(), 1213)
	missing(t, db, "must-abort")
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = conn.ExecContext(context.Background(), "SET autocommit=0"); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.ExecContext(context.Background(), "INSERT INTO kv (`key`,value) VALUES ('implicit','saved')"); err != nil {
		t.Fatal(err)
	}
	missing(t, db, "implicit")
	if _, err = conn.ExecContext(context.Background(), "SET autocommit=1"); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	want(t, db, "implicit", []byte("saved"))
	conn, err = db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.ExecContext(context.Background(), "BEGIN")
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.ExecContext(context.Background(), "INSERT INTO kv (`key`,value) VALUES ('disconnected','discarded')")
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
	missing(t, db, "disconnected")
	deadline := time.Now().Add(3 * time.Second)
	for {
		active, e := core.Call(context.Background(), r.kernel.Backend("kv"), core.Command{Op: "active_snapshots"})
		if e == nil && len(active.Snapshots) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("disconnect leaked snapshot pins: %+v %v", active, e)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
func TestConfigValidationHasNoSideEffects(t *testing.T) {
	c := testConfig(t, "bolt", true)
	c.Modules.Language = "missing"
	if _, err := New(c, nil); err == nil {
		t.Fatal("unknown module accepted")
	}
	if _, err := os.Stat(c.Storage.Path); !os.IsNotExist(err) {
		t.Fatalf("validation created storage: %v", err)
	}
	c.Storage.Module = "memory"
	c.Modules.Language = ""
	if _, err := New(c, nil); err == nil {
		t.Fatal("disk mode accepted memory provider")
	}
	for _, config := range []string{`{"version":1,"typo":true}`, `{"version":1} {"version":1}`, strings.Repeat(" ", 64*1024) + `{}`} {
		if _, err := Decode(strings.NewReader(config)); err == nil {
			t.Fatal("invalid config accepted")
		}
	}
}

func TestAuthenticationAndDatabaseRejection(t *testing.T) {
	r := start(t, testConfig(t, "memory", true))
	for _, test := range []struct {
		password, database string
		code               uint16
	}{{"wrong", "app", 1045}, {"test-password", "missing", 1049}} {
		c := mysqldriver.NewConfig()
		c.Net = "tcp"
		c.Addr = r.Address()
		c.User = "app"
		c.Passwd = test.password
		c.DBName = test.database
		db, err := sql.Open("mysql", c.FormatDSN())
		if err != nil {
			t.Fatal(err)
		}
		errorCode(t, db.Ping(), test.code)
		_ = db.Close()
	}
	db := connect(t, r)
	var version string
	if err := db.QueryRow("SELECT VERSION()").Scan(&version); err != nil || !strings.Contains(version, "dbplan-kv") {
		t.Fatal(version, err)
	}
}
