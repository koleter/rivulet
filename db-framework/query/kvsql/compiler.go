// Package kvsql compiles a deliberately bounded point-key SQL language. It
// never substitutes parameters into SQL text or performs storage operations.
package kvsql

import (
	"strings"
	"unicode/utf8"

	"dbplan/framework/frontend"
)

type Value struct {
	Literal []byte
	Slot    int
}
type Plan struct {
	Op, Database string
	Key, Value   Value
	Names        []string
	Count        int
	Flag         bool
}

func (p *Plan) Parameters() int   { return p.Count }
func (p *Plan) Columns() []string { return append([]string(nil), p.Names...) }

type Compiler struct{}
type token struct {
	kind byte
	text string
}
type parser struct {
	tokens     []token
	pos, slots int
	err        error
}

func syntax() error {
	return frontend.E(1235, "42000", "unsupported mysql-kv SQL; use the documented point-key subset")
}
func (Compiler) Compile(sql string) (frontend.Statement, error) {
	if len(sql) > 64*1024 || !utf8.ValidString(sql) {
		return nil, frontend.E(1064, "42000", "SQL must be UTF-8 and at most 64 KiB; bind large values")
	}
	ts, err := lex(sql)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: ts}
	out := p.parse()
	p.take(";")
	if p.err != nil {
		return nil, p.err
	}
	if out == nil || p.pos != len(ts) {
		return nil, syntax()
	}
	out.Count = p.slots
	return out, nil
}
func lex(s string) ([]token, error) {
	var out []token
	for i := 0; i < len(s); {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			i++
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote := c
			i++
			var b strings.Builder
			closed := false
			for i < len(s) {
				c = s[i]
				i++
				if c == quote {
					if i < len(s) && s[i] == quote {
						b.WriteByte(c)
						i++
						continue
					}
					closed = true
					break
				}
				if c == '\\' && quote != '`' {
					if i == len(s) {
						return nil, syntax()
					}
					c = s[i]
					i++
					switch c {
					case '0':
						c = 0
					case 'b':
						c = '\b'
					case 'n':
						c = '\n'
					case 'r':
						c = '\r'
					case 't':
						c = '\t'
					case 'Z':
						c = 26
					}
				}
				b.WriteByte(c)
			}
			if !closed {
				return nil, syntax()
			}
			kind := byte('s')
			if quote == '`' {
				kind = 'q'
			}
			out = append(out, token{kind, b.String()})
			continue
		}
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' {
			start := i
			i++
			for i < len(s) && ((s[i] >= 'a' && s[i] <= 'z') || (s[i] >= 'A' && s[i] <= 'Z') || (s[i] >= '0' && s[i] <= '9') || s[i] == '_') {
				i++
			}
			out = append(out, token{'i', s[start:i]})
			continue
		}
		if c >= '0' && c <= '9' {
			start := i
			i++
			for i < len(s) && s[i] >= '0' && s[i] <= '9' {
				i++
			}
			out = append(out, token{'n', s[start:i]})
			continue
		}
		if strings.ContainsRune("?,=()*;.@", rune(c)) {
			out = append(out, token{'p', string(c)})
			i++
			continue
		}
		return nil, syntax()
	}
	return out, nil
}
func (p *parser) take(s string) bool {
	if p.pos < len(p.tokens) && p.tokens[p.pos].kind != 's' && p.tokens[p.pos].kind != 'q' && strings.EqualFold(p.tokens[p.pos].text, s) {
		p.pos++
		return true
	}
	return false
}
func (p *parser) need(s string) {
	if !p.take(s) {
		p.err = syntax()
	}
}
func (p *parser) ident() string {
	if p.pos >= len(p.tokens) || p.tokens[p.pos].kind != 'i' && p.tokens[p.pos].kind != 'q' {
		p.err = syntax()
		return ""
	}
	s := p.tokens[p.pos].text
	p.pos++
	return s
}
func (p *parser) value() Value {
	if p.take("?") {
		s := p.slots
		p.slots++
		return Value{Slot: s}
	}
	if p.pos < len(p.tokens) && p.tokens[p.pos].kind == 's' {
		s := p.tokens[p.pos].text
		p.pos++
		return Value{Literal: []byte(s), Slot: -1}
	}
	p.err = syntax()
	return Value{Slot: -1}
}
func (p *parser) table(out *Plan) {
	name := p.ident()
	if p.take(".") {
		out.Database = name
		name = p.ident()
	}
	if !strings.EqualFold(name, "kv") {
		p.err = frontend.E(1146, "42S02", "mysql-kv exposes only table kv")
	}
}
func (p *parser) where(out *Plan) {
	p.need("where")
	if !strings.EqualFold(p.ident(), "key") {
		p.err = syntax()
	}
	p.need("=")
	out.Key = p.value()
}
func (p *parser) parse() *Plan {
	o := &Plan{}
	switch {
	case p.take("select"):
		o.Op = "select"
		if p.take("1") {
			o.Op = "one"
			o.Names = []string{"1"}
			return o
		}
		if p.take("@") {
			p.need("@")
			p.need("autocommit")
			o.Op = "autocommit"
			o.Names = []string{"@@autocommit"}
			return o
		}
		if p.take("version") {
			p.need("(")
			p.need(")")
			o.Op = "version"
			o.Names = []string{"VERSION()"}
			return o
		}
		if p.take("database") {
			p.need("(")
			p.need(")")
			o.Op = "database"
			o.Names = []string{"DATABASE()"}
			return o
		}
		if p.take("*") {
			o.Names = []string{"key", "value"}
		} else {
			for {
				name := strings.ToLower(p.ident())
				if name != "key" && name != "value" {
					p.err = syntax()
				}
				o.Names = append(o.Names, name)
				if !p.take(",") {
					break
				}
				if len(o.Names) > 2 {
					p.err = syntax()
					return o
				}
			}
		}
		p.need("from")
		p.table(o)
		p.where(o)
	case p.take("insert"):
		o.Op = "insert"
		p.need("into")
		p.table(o)
		p.need("(")
		first := strings.ToLower(p.ident())
		p.need(",")
		second := strings.ToLower(p.ident())
		p.need(")")
		p.need("values")
		p.need("(")
		a := p.value()
		p.need(",")
		b := p.value()
		p.need(")")
		if first == "key" && second == "value" {
			o.Key = a
			o.Value = b
		} else if first == "value" && second == "key" {
			o.Key = b
			o.Value = a
		} else {
			p.err = syntax()
		}
	case p.take("update"):
		o.Op = "update"
		p.table(o)
		p.need("set")
		if !strings.EqualFold(p.ident(), "value") {
			p.err = syntax()
		}
		p.need("=")
		o.Value = p.value()
		p.where(o)
	case p.take("delete"):
		o.Op = "delete"
		p.need("from")
		p.table(o)
		p.where(o)
	case p.take("begin"):
		o.Op = "begin"
		p.take("work")
	case p.take("start"):
		p.need("transaction")
		o.Op = "begin"
	case p.take("commit"):
		o.Op = "commit"
		p.take("work")
	case p.take("rollback"):
		o.Op = "rollback"
		p.take("work")
	case p.take("use"):
		o.Op = "use"
		o.Database = p.ident()
	case p.take("set"):
		p.take("session")
		switch {
		case p.take("autocommit"):
			o.Op = "set_autocommit"
			p.need("=")
			if p.take("1") {
				o.Flag = true
			} else if !p.take("0") {
				p.err = syntax()
			}
		case p.take("names"):
			p.need("utf8mb4")
			o.Op = "noop"
		case p.take("transaction"):
			p.need("isolation")
			p.need("level")
			p.need("repeatable")
			p.need("read")
			o.Op = "isolation"
		default:
			p.err = syntax()
		}
	default:
		p.err = syntax()
	}
	return o
}
