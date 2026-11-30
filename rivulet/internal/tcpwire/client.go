package tcpwire

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type ClientOptions struct {
	TLSConfig                           *tls.Config
	Timeout, StreamTimeout, IdleTimeout time.Duration
	MaxFrameBytes, MaxConnections       int
	MaxStreamBytes                      int64
}

type idleConn struct {
	conn  net.Conn
	since time.Time
}

// Client uses a bounded pool. Each connection has at most one request in flight;
// independent connections permit concurrency without response multiplexing.
type Client struct {
	o       ClientOptions
	initErr error
	mu      sync.Mutex
	idle    map[string][]idleConn
	all     map[net.Conn]struct{}
	pending int
	slots   chan struct{}
	closed  chan struct{}
	ctx     context.Context
	cancel  context.CancelFunc
}

func NewClient(o ClientOptions) *Client {
	c := &Client{idle: map[string][]idleConn{}, all: map[net.Conn]struct{}{}, closed: make(chan struct{})}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	if o.Timeout == 0 {
		o.Timeout = 3 * time.Second
	}
	if o.StreamTimeout == 0 {
		o.StreamTimeout = 5 * time.Minute
	}
	if o.IdleTimeout == 0 {
		o.IdleTimeout = 15 * time.Second
	}
	if o.MaxFrameBytes == 0 {
		o.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if o.MaxStreamBytes == 0 {
		o.MaxStreamBytes = DefaultMaxStreamBytes
	}
	if o.MaxConnections == 0 {
		o.MaxConnections = 4
	}
	if o.Timeout < 0 || o.StreamTimeout < 0 || o.IdleTimeout < 0 || o.MaxConnections < 1 || o.MaxFrameBytes < 1024 || o.MaxFrameBytes > 1<<30 || o.MaxStreamBytes < 1 {
		c.initErr = fmt.Errorf("invalid TCP client limits")
	} else {
		o.TLSConfig, c.initErr = tlsConfig(o.TLSConfig, false)
	}
	c.o = o
	if c.initErr == nil {
		c.slots = make(chan struct{}, o.MaxConnections)
	}
	return c
}

// Close interrupts active requests and releases pooled connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.closed:
		return nil
	default:
		close(c.closed)
		c.cancel()
	}
	for conn := range c.all {
		_ = conn.Close()
	}
	c.idle = map[string][]idleConn{}
	return nil
}

type session struct {
	conn    net.Conn
	ctx     context.Context
	cancel  context.CancelFunc
	release func(bool)
}

func (c *Client) acquire(ctx context.Context, base string, streaming bool) (*session, error) {
	if c.initErr != nil {
		return nil, c.initErr
	}
	select {
	case <-c.closed:
		return nil, net.ErrClosed
	default:
	}
	timeout := c.o.Timeout
	if streaming {
		timeout = c.o.StreamTimeout
	}
	ctx, cancelTimeout := context.WithTimeout(ctx, timeout)
	stopClosed := context.AfterFunc(c.ctx, cancelTimeout)
	cancel := func() { stopClosed(); cancelTimeout() }
	address, secure, err := endpoint(base, c.o.TLSConfig)
	if err != nil {
		cancel()
		return nil, err
	}
	select {
	case <-ctx.Done():
		cancel()
		if c.ctx.Err() != nil {
			return nil, net.ErrClosed
		}
		return nil, ctx.Err()
	case <-c.closed:
		cancel()
		return nil, net.ErrClosed
	case c.slots <- struct{}{}:
	}
	var conn net.Conn
	c.mu.Lock()
	for list := c.idle[base]; len(list) > 0; list = c.idle[base] {
		last := list[len(list)-1]
		c.idle[base] = list[:len(list)-1]
		if time.Since(last.since) < c.o.IdleTimeout {
			conn = last.conn
			break
		}
		_ = last.conn.Close()
		delete(c.all, last.conn)
	}
	// Idle connections for other endpoints also count against the pool's
	// resource budget; evict one before opening a connection to a new endpoint.
	if conn == nil && len(c.all)+c.pending >= c.o.MaxConnections {
		for key, list := range c.idle {
			if len(list) > 0 {
				old := list[len(list)-1].conn
				_ = old.Close()
				delete(c.all, old)
				c.idle[key] = list[:len(list)-1]
				break
			}
		}
	}
	if conn == nil {
		c.pending++
	}
	c.mu.Unlock()
	if conn == nil {
		dialer := &net.Dialer{Timeout: c.o.Timeout, KeepAlive: 30 * time.Second}
		if secure != nil {
			conn, err = (&tls.Dialer{NetDialer: dialer, Config: secure}).DialContext(ctx, "tcp", address)
		} else {
			conn, err = dialer.DialContext(ctx, "tcp", address)
		}
		c.mu.Lock()
		c.pending--
		if err == nil {
			c.all[conn] = struct{}{}
		}
		c.mu.Unlock()
		if err != nil {
			<-c.slots
			cancel()
			return nil, err
		}
	}
	select {
	case <-c.closed:
		_ = conn.Close()
		c.mu.Lock()
		delete(c.all, conn)
		c.mu.Unlock()
		<-c.slots
		cancel()
		return nil, net.ErrClosed
	default:
	}
	deadline, _ := ctx.Deadline()
	if err = conn.SetDeadline(deadline); err != nil {
		_ = conn.Close()
		c.mu.Lock()
		delete(c.all, conn)
		c.mu.Unlock()
		<-c.slots
		cancel()
		return nil, err
	}
	var once sync.Once
	var stop func() bool
	ready := make(chan struct{})
	s := &session{conn: conn, ctx: ctx, cancel: cancel}
	s.release = func(reuse bool) {
		once.Do(func() {
			if !stop() || ctx.Err() != nil {
				reuse = false
			}
			cancel()
			c.mu.Lock()
			select {
			case <-c.closed:
				reuse = false
			default:
			}
			if reuse && conn.SetDeadline(time.Time{}) == nil {
				c.idle[base] = append(c.idle[base], idleConn{conn, time.Now()})
			} else {
				_ = conn.Close()
				delete(c.all, conn)
			}
			c.mu.Unlock()
			<-c.slots
		})
	}
	stop = context.AfterFunc(ctx, func() { <-ready; s.release(false) })
	close(ready)
	return s, nil
}

func (c *Client) Call(ctx context.Context, base, group, method string, input, output any) error {
	_, err := c.exchange(ctx, base, group, method, input, output, nil, 0, false)
	return err
}

func (c *Client) Upload(ctx context.Context, base, group, method string, input, output any, reader io.Reader, size int64) error {
	if reader == nil {
		return fmt.Errorf("upload reader required")
	}
	_, err := c.exchange(ctx, base, group, method, input, output, reader, size, true)
	return err
}

func (c *Client) Download(ctx context.Context, base, group, method string, input, output any) (io.ReadCloser, error) {
	return c.exchange(ctx, base, group, method, input, output, nil, 0, true)
}

func (c *Client) exchange(ctx context.Context, base, group, method string, input, output any, upload io.Reader, size int64, streaming bool) (body io.ReadCloser, err error) {
	if size < 0 || size > c.o.MaxStreamBytes {
		return nil, fmt.Errorf("TCP stream exceeds configured size limit")
	}
	data, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	s, err := c.acquire(ctx, base, streaming)
	if err != nil {
		return nil, err
	}
	reuse := false
	defer func() {
		contextErr := s.ctx.Err()
		if body == nil {
			s.release(reuse)
		}
		if err != nil && contextErr != nil {
			err = contextErr
		}
	}()
	deadline, _ := s.ctx.Deadline()
	req := Request{Group: group, Method: method, TimeoutNanos: time.Until(deadline).Nanoseconds(), Data: data, Upload: upload != nil, Streaming: streaming, Size: size}
	if err = writeJSON(s.conn, req, c.o.MaxFrameBytes); err != nil {
		return nil, err
	}
	var reply response
	if upload != nil {
		// Preflight avoids sending an archive to an unknown/disabled endpoint.
		if err = readJSON(s.conn, &reply, c.o.MaxFrameBytes); err != nil {
			return nil, err
		}
		if reply.Error != nil {
			reuse = true
			return nil, reply.Error
		}
		if err = writeStream(s.conn, upload, size); err != nil {
			return nil, err
		}
	}
	if err = readJSON(s.conn, &reply, c.o.MaxFrameBytes); err != nil {
		return nil, err
	}
	if reply.Error != nil {
		reuse = true
		return nil, reply.Error
	}
	if reply.Stream {
		if !streaming || upload != nil || reply.Size < 0 || reply.Size > c.o.MaxStreamBytes {
			return nil, fmt.Errorf("unexpected or oversized TCP response stream")
		}
	} else {
		reuse = true
	}
	if output != nil {
		if err = Decode(reply.Data, output); err != nil {
			reuse = false
			return nil, err
		}
	}
	if reply.Stream {
		return &streamBody{reader: &chunkReader{r: s.conn, remaining: reply.Size}, session: s}, nil
	}
	if streaming && upload == nil {
		reuse = false
		return nil, fmt.Errorf("TCP response stream required")
	}
	return nil, nil
}

// A fully consumed stream returns its connection to the pool. Closing early
// discards it so leftover bytes can never become the next RPC's response.
type streamBody struct {
	reader  *chunkReader
	session *session
	ended   atomic.Bool
	closed  atomic.Bool
}

func (b *streamBody) Read(p []byte) (int, error) {
	if b.ended.Load() {
		return 0, io.EOF
	}
	if b.closed.Load() {
		return 0, net.ErrClosed
	}
	n, err := b.reader.Read(p)
	if err != nil {
		if b.session.ctx.Err() != nil {
			err = b.session.ctx.Err()
		}
		if err == io.EOF {
			b.ended.Store(true)
		}
		b.session.release(err == io.EOF)
	}
	return n, err
}
func (b *streamBody) Close() error {
	b.closed.Store(true)
	b.session.release(b.ended.Load())
	return nil
}
