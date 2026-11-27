package mysql

import (
	"bytes"
	"testing"

	"dbplan/framework/query/kvsql"
	wire "github.com/go-mysql-org/go-mysql/mysql"
)

func TestPreparedParameterTypesAreRetainedAndMalformedLengthsRejected(t *testing.T) {
	st := &prepared{plan: &kvsql.Plan{Count: 1}}
	args, err := parameters(st, []byte{0, 1, wire.MYSQL_TYPE_VAR_STRING, 0, 3, 'a', 0, 'b'})
	if err != nil || !bytes.Equal(args[0].([]byte), []byte{'a', 0, 'b'}) {
		t.Fatal(args, err)
	}
	args, err = parameters(st, []byte{0, 0, 0})
	if err != nil || len(args[0].([]byte)) != 0 {
		t.Fatal("reused types/empty value", args, err)
	}
	for _, bad := range [][]byte{{}, {0}, {0, 0, 0xfe}, {0, 0, 0xfc}, {0, 0, 0xfe, 255, 255, 255, 255, 255, 255, 255, 255}, {0, 0, 3, 'a'}, {0, 0, 0xff}} {
		if _, err = parameters(st, bad); err == nil {
			t.Fatalf("accepted malformed parameter: %x", bad)
		}
	}
}
func FuzzPreparedParameters(f *testing.F) {
	for _, seed := range [][]byte{{0, 1, wire.MYSQL_TYPE_VAR_STRING, 0, 0}, {0, 1, wire.MYSQL_TYPE_VAR_STRING, 0, 0xfe}, {1, 1, wire.MYSQL_TYPE_NULL, 0}, {}} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		st := &prepared{plan: &kvsql.Plan{Count: 1}}
		args, err := parameters(st, data)
		if err == nil && len(args) != 1 {
			t.Fatal("invalid argument shape")
		}
	})
}
