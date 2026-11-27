package kvsql

import (
	"strings"
	"testing"
)

func TestCompilePointStatementsAndRejectPartialGrammar(t *testing.T) {
	for _, query := range []string{"SELECT `key`,value FROM app.kv WHERE `key`=?;", "INSERT INTO kv (value,`key`) VALUES (?,?)", "UPDATE kv SET value=? WHERE `key`=?", "DELETE FROM kv WHERE `key`='quoted''key'", "BEGIN", "START TRANSACTION", "COMMIT", "ROLLBACK", "SET SESSION autocommit=0", "SET NAMES utf8mb4", "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"} {
		if _, err := (Compiler{}).Compile(query); err != nil {
			t.Errorf("%s: %v", query, err)
		}
	}
	for _, query := range []string{"", "SELECT * FROM kv", "SELECT * FROM kv WHERE `key`=? OR 1=1", "INSERT INTO kv (`key`,value) VALUES (?,?),(?,?)", "SELECT * FROM kv WHERE `key`=?;DELETE FROM kv WHERE `key`=?", "UPDATE kv SET value=?", "SET sql_mode='ANSI_QUOTES'", "SELECT * FROM kv WHERE `key`='unterminated", strings.Repeat("x", 64*1024+1)} {
		if _, err := (Compiler{}).Compile(query); err == nil {
			t.Errorf("accepted unsupported SQL: %s", query)
		}
	}
	st, err := (Compiler{}).Compile(`INSERT INTO kv (value,key) VALUES ('a\0b\n\'c',?)`)
	if err != nil {
		t.Fatal(err)
	}
	p := st.(*Plan)
	if p.Count != 1 || p.Key.Slot != 0 || string(p.Value.Literal) != "a\x00b\n'c" {
		t.Fatalf("literal/slot mapping: %+v", p)
	}
}
func FuzzCompile(f *testing.F) {
	for _, q := range []string{"SELECT * FROM kv WHERE key=?", "INSERT INTO kv (key,value) VALUES ('','')", "SELECT 1", "'", "`key`", "SET autocommit=0"} {
		f.Add(q)
	}
	f.Fuzz(func(t *testing.T, q string) {
		st, err := (Compiler{}).Compile(q)
		if err == nil {
			p := st.(*Plan)
			if p.Count < 0 || p.Count > 2 {
				t.Fatal("unbounded parameter count")
			}
			if len(p.Columns()) > 3 {
				t.Fatal("unbounded result shape")
			}
		}
	})
}
