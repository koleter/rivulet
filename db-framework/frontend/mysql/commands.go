package mysql

import (
	"encoding/binary"
	"fmt"

	"dbplan/framework/frontend"
	wire "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
)

// The command adapter deliberately exposes only this profile's command set.
// It also preserves MySQL diagnostics for prepared execution: the upstream
// default dispatcher wraps handler errors before its concrete error type check.
type prepared struct {
	plan  frontend.Statement
	types []byte
}
type commandLoop struct {
	handler    *handler
	statements map[uint32]*prepared
	nextID     uint32
}

func (l *commandLoop) next() error {
	h := l.handler
	data, err := h.conn.ReadPacket()
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return fmt.Errorf("empty command")
	}
	command, payload := data[0], data[1:]
	var response any
	switch command {
	case wire.COM_QUIT:
		return fmt.Errorf("client quit")
	case wire.COM_PING:
		if len(payload) != 0 {
			response = wire.NewError(1835, "malformed PING")
		}
	case wire.COM_INIT_DB:
		response = h.UseDB(string(payload))
	case wire.COM_QUERY:
		result, e := h.HandleQuery(string(payload))
		if e != nil {
			response = e
		} else {
			response = result
		}
	case wire.COM_STMT_PREPARE:
		params, columns, value, e := h.HandleStmtPrepare(string(payload))
		if e != nil {
			response = e
			break
		}
		if l.nextID == ^uint32(0) {
			_ = h.HandleStmtClose(value)
			response = wire.NewError(1461, "statement ID exhausted; reconnect")
			break
		}
		l.nextID++
		plan := value.(frontend.Statement)
		l.statements[l.nextID] = &prepared{plan: plan}
		st := &server.Stmt{}
		st.ID = l.nextID
		st.Rest(params, columns, value)
		for i := 0; i < params; i++ {
			st.RawParamFields = append(st.RawParamFields, (&wire.Field{Name: []byte("?"), Type: wire.MYSQL_TYPE_VAR_STRING, Charset: 63, Flag: wire.BINARY_FLAG}).Dump())
		}
		for _, name := range plan.Columns() {
			field := &wire.Field{Name: []byte(name), Type: wire.MYSQL_TYPE_VAR_STRING, Charset: 63, Flag: wire.BINARY_FLAG}
			if name == "1" || name == "@@autocommit" {
				field.Type = wire.MYSQL_TYPE_LONGLONG
				field.Flag = wire.NOT_NULL_FLAG | wire.BINARY_FLAG
			}
			st.RawColumnFields = append(st.RawColumnFields, field.Dump())
		}
		response = st
	case wire.COM_STMT_EXECUTE:
		if len(payload) < 9 {
			response = wire.NewError(1835, "malformed EXECUTE")
			break
		}
		id := binary.LittleEndian.Uint32(payload)
		st := l.statements[id]
		if st == nil {
			response = wire.NewError(1243, "unknown prepared statement")
			break
		}
		if payload[4] != 0 || binary.LittleEndian.Uint32(payload[5:9]) != 1 {
			response = wire.NewError(1235, "prepared cursors and iterations are unsupported")
			break
		}
		args, e := parameters(st, payload[9:])
		if e != nil {
			response = e
			break
		}
		result, e := h.execute(st.plan, args, true)
		if e != nil {
			response = e
		} else {
			response = result
		}
	case wire.COM_STMT_CLOSE:
		if len(payload) != 4 {
			return fmt.Errorf("malformed CLOSE")
		}
		id := binary.LittleEndian.Uint32(payload)
		if st := l.statements[id]; st != nil {
			_ = h.HandleStmtClose(st.plan)
			delete(l.statements, id)
		}
		h.conn.ResetSequence()
		return nil
	case wire.COM_STMT_RESET:
		if len(payload) != 4 {
			response = wire.NewError(1835, "malformed RESET")
			break
		}
		if l.statements[binary.LittleEndian.Uint32(payload)] == nil {
			response = wire.NewError(1243, "unknown prepared statement")
		}
	default:
		response = wire.NewError(1235, "command is outside the mysql-kv subset")
	}
	if err = h.conn.WriteValue(response); err != nil {
		return err
	}
	h.conn.ResetSequence()
	return nil
}
func parameters(st *prepared, data []byte) ([]any, error) {
	n := st.plan.Parameters()
	args := make([]any, n)
	bad := func() ([]any, error) { return nil, wire.NewError(1835, "malformed prepared parameters") }
	if n == 0 {
		if len(data) != 0 {
			return bad()
		}
		return args, nil
	}
	bitmapLen := (n + 7) / 8
	if len(data) < bitmapLen+1 {
		return bad()
	}
	bitmap := data[:bitmapLen]
	flag := data[bitmapLen]
	data = data[bitmapLen+1:]
	if flag == 1 {
		if len(data) < 2*n {
			return bad()
		}
		st.types = append(st.types[:0], data[:2*n]...)
		data = data[2*n:]
	} else if flag != 0 || len(st.types) != 2*n {
		return bad()
	}
	for i := 0; i < n; i++ {
		if bitmap[i/8]&(1<<uint(i%8)) != 0 || st.types[2*i] == wire.MYSQL_TYPE_NULL {
			continue
		}
		switch st.types[2*i] {
		case wire.MYSQL_TYPE_STRING, wire.MYSQL_TYPE_VAR_STRING, wire.MYSQL_TYPE_VARCHAR, wire.MYSQL_TYPE_BLOB, wire.MYSQL_TYPE_TINY_BLOB, wire.MYSQL_TYPE_MEDIUM_BLOB, wire.MYSQL_TYPE_LONG_BLOB:
			value, consumed, err := parameterString(data)
			if err != nil {
				return bad()
			}
			args[i] = append([]byte{}, value...)
			data = data[consumed:]
		default:
			return nil, wire.NewError(1210, "key and value parameters must be strings or bytes")
		}
	}
	if len(data) != 0 {
		return bad()
	}
	return args, nil
}

func parameterString(data []byte) ([]byte, int, error) {
	bad := func() ([]byte, int, error) { return nil, 0, fmt.Errorf("invalid length-encoded parameter") }
	if len(data) == 0 {
		return bad()
	}
	header := 1
	var size uint64
	switch data[0] {
	case 0xfb, 0xff:
		return bad()
	case 0xfc:
		header = 3
	case 0xfd:
		header = 4
	case 0xfe:
		header = 9
	default:
		size = uint64(data[0])
	}
	if len(data) < header {
		return bad()
	}
	switch header {
	case 3:
		size = uint64(binary.LittleEndian.Uint16(data[1:3]))
	case 4:
		size = uint64(data[1]) | uint64(data[2])<<8 | uint64(data[3])<<16
	case 9:
		size = binary.LittleEndian.Uint64(data[1:9])
	}
	if size > uint64(len(data)-header) {
		return bad()
	}
	end := header + int(size)
	return data[header:end], end, nil
}
