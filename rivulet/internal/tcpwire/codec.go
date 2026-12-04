package tcpwire

import (
	"encoding/binary"
	"fmt"
	"io"
	"reflect"
	"sort"
	"sync"
)

// RVT1 is a positional schema: exported struct fields in declaration order,
// big-endian 64-bit integers, one-byte booleans/pointer presence, and uint32
// lengths. Collection lengths include one (zero means nil); string lengths do
// not. Bytes are raw, never Base64. Changing a DTO's layout requires a new wire
// version. Layouts are compiled once per Go type, without per-message field
// discovery, field names, or dynamic type descriptors on the wire.
type layout struct {
	minimum int
	size    func(reflect.Value) int // nil for fixed-width values
	put     func(*encoder, reflect.Value)
	get     func(*decoder, reflect.Value)
}

func (l *layout) sizeOf(v reflect.Value) int {
	if l.size != nil {
		return l.size(v)
	}
	return l.minimum
}

type layoutResult struct {
	l   *layout
	err error
}

var layouts sync.Map // reflect.Type -> layoutResult

func layoutFor(t reflect.Type) (*layout, error) {
	if cached, ok := layouts.Load(t); ok {
		r := cached.(layoutResult)
		return r.l, r.err
	}
	l, err := compileLayout(t, make(map[reflect.Type]bool))
	actual, _ := layouts.LoadOrStore(t, layoutResult{l, err})
	r := actual.(layoutResult)
	return r.l, r.err
}

type encoder struct {
	b     []byte
	limit int
	err   error
}

func (e *encoder) grow(n int) []byte {
	if e.err != nil {
		return nil
	}
	if n < 0 || n > e.limit-len(e.b) {
		e.err = fmt.Errorf("TCP message exceeds %d bytes", e.limit)
		return nil
	}
	start := len(e.b)
	e.b = append(e.b, make([]byte, n)...)
	return e.b[start:]
}

func (e *encoder) number(n uint64, width int) {
	b := e.grow(width)
	if b == nil {
		return
	}
	switch width {
	case 1:
		b[0] = byte(n)
	case 4:
		binary.BigEndian.PutUint32(b, uint32(n))
	case 8:
		binary.BigEndian.PutUint64(b, n)
	}
}

// Encode is the shared binary payload encoding for the TCP adapters. It is
// intentionally internal to this module, not a persistent-state encoding.
func Encode(v any) ([]byte, error) { return encode(v, 1<<30) }

func encode(v any, limit int) ([]byte, error) {
	if v == nil {
		if limit < 1 {
			return nil, fmt.Errorf("TCP message exceeds %d bytes", limit)
		}
		return []byte{0}, nil // absent *struct{} for parameterless RPCs
	}
	l, err := layoutFor(reflect.TypeOf(v))
	if err != nil {
		return nil, err
	}
	value := reflect.ValueOf(v)
	size := l.sizeOf(value)
	if size < 0 || size > limit {
		return nil, fmt.Errorf("TCP message exceeds %d bytes", limit)
	}
	// Allocate once, including large replication batches, rather than growing
	// and repeatedly copying the payload as each entry is appended.
	e := encoder{b: make([]byte, 0, size), limit: limit}
	l.put(&e, value)
	return e.b, e.err
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if n < 0 || n > len(d.b) {
		d.err = io.ErrUnexpectedEOF
		return nil
	}
	b := d.b[:n:n]
	d.b = d.b[n:]
	return b
}

func (d *decoder) number(width int) uint64 {
	b := d.take(width)
	if b == nil {
		return 0
	}
	switch width {
	case 1:
		return uint64(b[0])
	case 4:
		return uint64(binary.BigEndian.Uint32(b))
	default:
		return binary.BigEndian.Uint64(b)
	}
}

func (d *decoder) presence() bool {
	n := d.number(1)
	if n > 1 {
		d.err = fmt.Errorf("invalid TCP boolean/presence byte")
	}
	return n == 1
}

// count validates against bytes actually received BEFORE allocating a slice or
// map. Even a forged uint32 length cannot amplify a short frame into a huge
// allocation. Collection elements must have a nonzero minimum wire size.
func (d *decoder) count(minimum int) (int, bool) {
	n := d.number(4)
	if d.err != nil || n == 0 {
		return 0, false
	}
	n--
	if n > uint64(len(d.b)/minimum) {
		d.err = io.ErrUnexpectedEOF
		return 0, false
	}
	return int(n), true
}

// Decode requires the complete schema and rejects truncation, invalid lengths,
// invalid booleans and trailing bytes. Raw byte slices borrow the input frame;
// frames are owned by the request/response and are never pooled or reused.
func Decode(b []byte, v any) error {
	out := reflect.ValueOf(v)
	if !out.IsValid() || out.Kind() != reflect.Pointer || out.IsNil() {
		return fmt.Errorf("TCP decode requires a non-nil pointer")
	}
	l, err := layoutFor(out.Type().Elem())
	if err != nil {
		return err
	}
	d := decoder{b: b}
	l.get(&d, out.Elem())
	if d.err != nil {
		return d.err
	}
	if len(d.b) != 0 {
		return fmt.Errorf("trailing bytes in TCP message")
	}
	return nil
}

func compileLayout(t reflect.Type, visiting map[reflect.Type]bool) (*layout, error) {
	if visiting[t] {
		return nil, fmt.Errorf("recursive TCP schema: %s", t)
	}
	visiting[t] = true
	defer delete(visiting, t)
	l := &layout{}
	switch t.Kind() {
	case reflect.Bool:
		l.minimum = 1
		l.put = func(e *encoder, v reflect.Value) {
			var n uint64
			if v.Bool() {
				n = 1
			}
			e.number(n, 1)
		}
		l.get = func(d *decoder, v reflect.Value) { v.SetBool(d.presence()) }
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		l.minimum = 8
		l.put = func(e *encoder, v reflect.Value) { e.number(uint64(v.Int()), 8) }
		l.get = func(d *decoder, v reflect.Value) {
			n := int64(d.number(8))
			if v.OverflowInt(n) {
				d.err = fmt.Errorf("TCP integer overflow: %s", t)
				return
			}
			v.SetInt(n)
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		l.minimum = 8
		l.put = func(e *encoder, v reflect.Value) { e.number(v.Uint(), 8) }
		l.get = func(d *decoder, v reflect.Value) {
			n := d.number(8)
			if v.OverflowUint(n) {
				d.err = fmt.Errorf("TCP integer overflow: %s", t)
				return
			}
			v.SetUint(n)
		}
	case reflect.String:
		l.minimum = 4
		l.size = func(v reflect.Value) int { return 4 + v.Len() }
		l.put = func(e *encoder, v reflect.Value) {
			s := v.String()
			e.number(uint64(len(s)), 4)
			copy(e.grow(len(s)), s)
		}
		l.get = func(d *decoder, v reflect.Value) {
			n := d.number(4)
			if n > uint64(len(d.b)) {
				d.err = io.ErrUnexpectedEOF
				return
			}
			v.SetString(string(d.take(int(n))))
		}
	case reflect.Pointer:
		child, err := compileLayout(t.Elem(), visiting)
		if err != nil {
			return nil, err
		}
		l.minimum = 1
		l.size = func(v reflect.Value) int {
			if v.IsNil() {
				return 1
			}
			return 1 + child.sizeOf(v.Elem())
		}
		l.put = func(e *encoder, v reflect.Value) {
			if v.IsNil() {
				e.number(0, 1)
				return
			}
			e.number(1, 1)
			child.put(e, v.Elem())
		}
		l.get = func(d *decoder, v reflect.Value) {
			if !d.presence() {
				v.SetZero()
				return
			}
			if d.err != nil {
				return
			}
			v.Set(reflect.New(t.Elem()))
			child.get(d, v.Elem())
		}
	case reflect.Struct:
		fields := make([]*layout, t.NumField())
		for i := range fields {
			if !t.Field(i).IsExported() {
				return nil, fmt.Errorf("unexported TCP field: %s.%s", t, t.Field(i).Name)
			}
			child, err := compileLayout(t.Field(i).Type, visiting)
			if err != nil {
				return nil, err
			}
			fields[i] = child
			l.minimum += child.minimum
		}
		l.size = func(v reflect.Value) int {
			size := l.minimum
			for i, child := range fields {
				if child.size != nil {
					size += child.size(v.Field(i)) - child.minimum
				}
			}
			return size
		}
		l.put = func(e *encoder, v reflect.Value) {
			for i, child := range fields {
				if e.err != nil {
					return
				}
				child.put(e, v.Field(i))
			}
		}
		l.get = func(d *decoder, v reflect.Value) {
			for i, child := range fields {
				if d.err != nil {
					return
				}
				child.get(d, v.Field(i))
			}
		}
	case reflect.Slice:
		l.minimum = 4
		if t.Elem().Kind() == reflect.Uint8 {
			l.size = func(v reflect.Value) int { return 4 + v.Len() }
			l.put = func(e *encoder, v reflect.Value) {
				if v.IsNil() {
					e.number(0, 4)
					return
				}
				e.number(uint64(v.Len())+1, 4)
				copy(e.grow(v.Len()), v.Bytes())
			}
			l.get = func(d *decoder, v reflect.Value) {
				n, present := d.count(1)
				if !present {
					v.SetZero()
					return
				}
				v.SetBytes(d.take(n))
			}
			break
		}
		child, err := compileLayout(t.Elem(), visiting)
		if err != nil {
			return nil, err
		}
		if child.minimum == 0 {
			return nil, fmt.Errorf("zero-width TCP collection element: %s", t)
		}
		l.size = func(v reflect.Value) int {
			if child.size == nil {
				return 4 + v.Len()*child.minimum
			}
			size := 4
			for i := 0; i < v.Len(); i++ {
				size += child.size(v.Index(i))
			}
			return size
		}
		l.put = func(e *encoder, v reflect.Value) {
			if v.IsNil() {
				e.number(0, 4)
				return
			}
			e.number(uint64(v.Len())+1, 4)
			for i := 0; i < v.Len() && e.err == nil; i++ {
				child.put(e, v.Index(i))
			}
		}
		l.get = func(d *decoder, v reflect.Value) {
			n, present := d.count(child.minimum)
			if !present {
				v.SetZero()
				return
			}
			v.Set(reflect.MakeSlice(t, n, n))
			for i := 0; i < n && d.err == nil; i++ {
				child.get(d, v.Index(i))
			}
		}
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return nil, fmt.Errorf("TCP map keys must be strings: %s", t)
		}
		key, err := compileLayout(t.Key(), visiting)
		if err != nil {
			return nil, err
		}
		value, err := compileLayout(t.Elem(), visiting)
		if err != nil {
			return nil, err
		}
		l.minimum = 4
		l.size = func(v reflect.Value) int {
			size := 4
			iter := v.MapRange()
			for iter.Next() {
				size += key.sizeOf(iter.Key()) + value.sizeOf(iter.Value())
			}
			return size
		}
		l.put = func(e *encoder, v reflect.Value) {
			if v.IsNil() {
				e.number(0, 4)
				return
			}
			e.number(uint64(v.Len())+1, 4)
			keys := v.MapKeys()
			sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
			for _, k := range keys {
				if e.err != nil {
					return
				}
				key.put(e, k)
				value.put(e, v.MapIndex(k))
			}
		}
		l.get = func(d *decoder, v reflect.Value) {
			n, present := d.count(key.minimum + value.minimum)
			if !present {
				v.SetZero()
				return
			}
			v.Set(reflect.MakeMapWithSize(t, n))
			for i := 0; i < n && d.err == nil; i++ {
				k, item := reflect.New(t.Key()).Elem(), reflect.New(t.Elem()).Elem()
				key.get(d, k)
				value.get(d, item)
				if d.err != nil {
					return
				}
				if v.MapIndex(k).IsValid() {
					d.err = fmt.Errorf("duplicate TCP map key")
					return
				}
				v.SetMapIndex(k, item)
			}
		}
	default:
		return nil, fmt.Errorf("unsupported TCP schema: %s", t)
	}
	return l, nil
}
