// Package mysql implements MySQL framing and authentication around generic
// sessions. SQL semantics and transaction state belong to the session module.
package mysql

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"dbplan/framework/frontend"
	wire "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
)

type Server struct {
	options     frontend.Options
	wire        *server.Server
	auth        *server.InMemoryAuthenticationHandler
	mu          sync.Mutex
	closed      bool
	connections map[net.Conn]context.CancelFunc
	wg          sync.WaitGroup
	done        chan struct{}
}

func New(o frontend.Options) (frontend.Server, error) {
	if o.Listener == nil || o.Sessions == nil || o.User == "" {
		return nil, fmt.Errorf("MySQL listener, session factory and user required")
	}
	s := &Server{options: o, wire: server.NewServer("8.0.0-dbplan-kv", wire.DEFAULT_COLLATION_ID, wire.AUTH_NATIVE_PASSWORD, nil, nil), connections: map[net.Conn]context.CancelFunc{}, done: make(chan struct{})}
	s.auth = server.NewInMemoryAuthenticationHandler(wire.AUTH_NATIVE_PASSWORD)
	if err := s.auth.AddUser(o.User, o.Password); err != nil {
		return nil, err
	}
	s.wire.UnsetCapability(wire.CLIENT_MULTI_RESULTS | wire.CLIENT_PS_MULTI_RESULTS | wire.CLIENT_LOCAL_FILES)
	s.wg.Add(1)
	go s.accept()
	return s, nil
}
func (s *Server) Address() string { return s.options.Listener.Addr().String() }
func (s *Server) accept() {
	defer s.wg.Done()
	for {
		c, err := s.options.Listener.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed || len(s.connections) >= 128 {
			s.mu.Unlock()
			_ = c.Close()
			continue
		}
		ctx, cancel := context.WithCancel(context.Background())
		s.connections[c] = cancel
		s.wg.Add(1)
		s.mu.Unlock()
		go s.serve(ctx, c)
	}
}
func (s *Server) serve(ctx context.Context, c net.Conn) {
	session := s.options.Sessions()
	defer s.wg.Done()
	defer func() {
		// A malformed client packet must terminate its own connection even if a
		// decoder in the wire library panics.
		_ = recover()
		_ = c.Close()
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = session.Close(cleanup)
		s.mu.Lock()
		s.connections[c]()
		delete(s.connections, c)
		s.mu.Unlock()
	}()
	timeout := s.options.CommandTimeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	h := &handler{session: session, ctx: ctx, timeout: timeout}
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	conn, err := s.wire.NewCustomizedConn(&boundedConn{Conn: c}, authentication{s.auth}, h)
	if err != nil {
		return
	}
	h.conn = conn
	h.status()
	_ = c.SetDeadline(time.Time{})
	commands := commandLoop{handler: h, statements: map[uint32]*prepared{}}
	for !conn.Closed() {
		if err = commands.next(); err != nil {
			return
		}
	}
}
func (s *Server) Close(ctx context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		_ = s.options.Listener.Close()
		for c, cancel := range s.connections {
			cancel()
			_ = c.Close()
		}
		go func() { s.wg.Wait(); close(s.done) }()
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type handler struct {
	session  frontend.Session
	ctx      context.Context
	conn     *server.Conn
	prepared int
	timeout  time.Duration
}
type authentication struct {
	*server.InMemoryAuthenticationHandler
}

func (a authentication) OnAuthSuccess(c *server.Conn) error {
	if c.HasCapability(wire.CLIENT_FOUND_ROWS) {
		return wire.NewError(1235, "CLIENT_FOUND_ROWS is outside the mysql-kv subset")
	}
	return nil
}

func diagnostic(err error) error {
	if err == nil {
		return nil
	}
	var e *frontend.Error
	if errors.As(err, &e) {
		return &wire.MyError{Code: e.Number, State: e.SQLState, Message: e.Message}
	}
	return wire.NewError(1105, err.Error())
}
func (h *handler) status() {
	if h.conn == nil {
		return
	}
	s := h.session.State()
	h.conn.UnsetStatus(wire.SERVER_STATUS_AUTOCOMMIT | wire.SERVER_STATUS_IN_TRANS)
	if s.Autocommit {
		h.conn.SetStatus(wire.SERVER_STATUS_AUTOCOMMIT)
	}
	if s.InTransaction {
		h.conn.SetInTransaction()
	}
}
func (h *handler) UseDB(name string) error { return diagnostic(h.session.UseDatabase(name)) }
func (h *handler) HandleQuery(sql string) (*wire.Result, error) {
	p, err := h.session.Prepare(sql)
	if err != nil {
		return nil, diagnostic(err)
	}
	return h.execute(p, nil, false)
}
func (h *handler) execute(p frontend.Statement, args []any, binary bool) (*wire.Result, error) {
	timeout := h.timeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(h.ctx, timeout)
	defer cancel()
	r, err := h.session.Execute(ctx, p, args)
	h.status()
	if err != nil {
		return nil, diagnostic(err)
	}
	out := &wire.Result{AffectedRows: r.Affected}
	if len(r.Columns) > 0 {
		out.Resultset, err = wire.BuildSimpleResultset(r.Columns, r.Rows, binary)
		if err != nil {
			return nil, diagnostic(err)
		}
		// The helper has no binary metadata for an empty result. KV metadata is
		// stable regardless of whether the requested key currently exists.
		for i, f := range out.Fields {
			if f == nil || f.Type == wire.MYSQL_TYPE_NULL {
				out.Fields[i] = &wire.Field{Name: []byte(r.Columns[i]), Type: wire.MYSQL_TYPE_VAR_STRING, Charset: 63}
			}
		}
		for _, f := range out.Fields {
			if f.Type == wire.MYSQL_TYPE_VAR_STRING {
				f.Charset = 63
				f.Flag |= wire.BINARY_FLAG
			}
		}
	}
	return out, nil
}
func (h *handler) HandleFieldList(string, string) ([]*wire.Field, error) {
	return nil, wire.NewError(1235, "FIELD_LIST is outside the mysql-kv subset")
}
func (h *handler) HandleStmtPrepare(sql string) (int, int, any, error) {
	if h.prepared >= 128 {
		return 0, 0, nil, wire.NewError(1461, "prepared statement limit is 128 per session")
	}
	p, err := h.session.Prepare(sql)
	if err != nil {
		return 0, 0, nil, diagnostic(err)
	}
	h.prepared++
	return p.Parameters(), len(p.Columns()), p, nil
}
func (h *handler) HandleStmtExecute(value any, _ string, args []any) (*wire.Result, error) {
	p, ok := value.(frontend.Statement)
	if !ok {
		return nil, wire.NewError(1243, "invalid prepared statement")
	}
	return h.execute(p, args, true)
}
func (h *handler) HandleStmtClose(any) error {
	if h.prepared > 0 {
		h.prepared--
	}
	return nil
}
func (h *handler) HandleOtherCommand(byte, []byte) error {
	return wire.NewError(1235, "command is outside the mysql-kv subset")
}

// Bound packet allocation before the library decodes it. Large values fit in a
// single bound parameter; streaming long-data accumulation is not supported.
type boundedConn struct {
	net.Conn
	header              [4]byte
	position, remaining int
	first               bool
}

func (c *boundedConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if c.position == 0 && c.remaining == 0 {
		if _, err := io.ReadFull(c.Conn, c.header[:]); err != nil {
			return 0, err
		}
		c.remaining = int(c.header[0]) | int(c.header[1])<<8 | int(c.header[2])<<16
		if c.remaining == 0 || c.remaining > 1024*1024 {
			return 0, fmt.Errorf("mysql-kv packet exceeds limit or is empty")
		}
		c.first = true
	}
	if c.position < 4 {
		n := copy(p, c.header[c.position:])
		c.position += n
		return n, nil
	}
	if len(p) > c.remaining {
		p = p[:c.remaining]
	}
	n, err := c.Conn.Read(p)
	if n > 0 && c.first {
		c.first = false
		if c.header[3] == 0 && p[0] == wire.COM_STMT_SEND_LONG_DATA {
			return 0, fmt.Errorf("streamed parameters are unsupported")
		}
	}
	c.remaining -= n
	if c.remaining == 0 {
		c.position = 0
	}
	return n, err
}
