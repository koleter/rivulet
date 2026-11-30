package tcpwire

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

type Reply struct {
	Value  any
	Stream io.ReadCloser
	Size   int64
}
type Operation func(io.Reader) (Reply, error)

// Handler validates the request before its upload stream is accepted.
type Handler func(context.Context, Request) (Operation, error)

type ServerOptions struct {
	Address                                                      string
	Listener                                                     net.Listener
	TLSConfig                                                    *tls.Config
	Handler                                                      Handler
	RequestTimeout, StreamTimeout, IdleTimeout, HandshakeTimeout time.Duration
	MaxFrameBytes, MaxConnections                                int
	MaxStreamBytes                                               int64
}

type Server struct {
	o           ServerOptions
	listener    net.Listener
	ctx         context.Context
	cancel      context.CancelFunc
	mu          sync.Mutex
	connections map[net.Conn]struct{}
	wg          sync.WaitGroup
	done        chan struct{}
	Errors      chan error
}

func Start(o ServerOptions) (*Server, error) {
	if o.RequestTimeout == 0 {
		o.RequestTimeout = 30 * time.Second
	}
	if o.StreamTimeout == 0 {
		o.StreamTimeout = 5 * time.Minute
	}
	if o.IdleTimeout == 0 {
		o.IdleTimeout = 30 * time.Second
	}
	if o.HandshakeTimeout == 0 {
		o.HandshakeTimeout = 3 * time.Second
	}
	if o.MaxConnections == 0 {
		o.MaxConnections = 256
	}
	if o.MaxFrameBytes == 0 {
		o.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if o.MaxStreamBytes == 0 {
		o.MaxStreamBytes = DefaultMaxStreamBytes
	}
	if o.Handler == nil || o.RequestTimeout < 0 || o.StreamTimeout < 0 || o.IdleTimeout < 0 || o.HandshakeTimeout < 0 || o.MaxConnections < 1 || o.MaxFrameBytes < 1024 || o.MaxFrameBytes > 1<<30 || o.MaxStreamBytes < 1 {
		return nil, fmt.Errorf("invalid TCP server options")
	}
	var err error
	o.TLSConfig, err = tlsConfig(o.TLSConfig, true)
	if err != nil {
		return nil, err
	}
	l := o.Listener
	if l == nil {
		if o.Address == "" {
			o.Address = "127.0.0.1:0"
		}
		l, err = net.Listen("tcp", o.Address)
		if err != nil {
			return nil, err
		}
	}
	if o.TLSConfig != nil {
		l = tls.NewListener(l, o.TLSConfig)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{o: o, listener: l, ctx: ctx, cancel: cancel, connections: map[net.Conn]struct{}{}, done: make(chan struct{}), Errors: make(chan error, 1)}
	s.wg.Add(1)
	go s.accept()
	go func() { s.wg.Wait(); close(s.done) }()
	return s, nil
}

func (s *Server) URL() string {
	scheme := "tcp://"
	if s.o.TLSConfig != nil {
		scheme = "tls://"
	}
	return scheme + s.listener.Addr().String()
}

// Close stops accepting, cancels operations and closes all connections. It
// waits for handlers until ctx expires; interrupted writes may be in doubt.
func (s *Server) Close(ctx context.Context) error {
	s.cancel()
	_ = s.listener.Close()
	s.mu.Lock()
	for conn := range s.connections {
		_ = conn.Close()
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) accept() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if s.ctx.Err() == nil {
				s.Errors <- err
			}
			return
		}
		s.mu.Lock()
		if len(s.connections) >= s.o.MaxConnections || s.ctx.Err() != nil {
			s.mu.Unlock()
			_ = conn.Close()
			continue
		}
		s.connections[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.serve(conn)
	}
}

func (s *Server) serve(conn net.Conn) {
	defer s.wg.Done()
	defer func() { _ = conn.Close(); s.mu.Lock(); delete(s.connections, conn); s.mu.Unlock() }()
	if secure, ok := conn.(*tls.Conn); ok {
		ctx, cancel := context.WithTimeout(s.ctx, s.o.HandshakeTimeout)
		err := secure.HandshakeContext(ctx)
		cancel()
		if err != nil {
			return
		}
	}
	for s.ctx.Err() == nil {
		if conn.SetDeadline(time.Now().Add(s.o.IdleTimeout)) != nil {
			return
		}
		var req Request
		if err := readJSON(conn, &req, s.o.MaxFrameBytes); err != nil {
			return
		}
		if req.Size < 0 || req.Size > s.o.MaxStreamBytes || req.TimeoutNanos <= 0 || (req.Upload && !req.Streaming) || (!req.Upload && req.Size != 0) {
			return
		}
		timeout := s.o.RequestTimeout
		if req.Streaming {
			timeout = s.o.StreamTimeout
		}
		if budget := time.Duration(req.TimeoutNanos); budget < timeout {
			timeout = budget
		}
		deadline := time.Now().Add(timeout)
		ctx, cancel := context.WithDeadline(s.ctx, deadline)
		_ = conn.SetDeadline(deadline)
		err := s.handle(ctx, conn, req)
		cancel()
		if err != nil {
			return
		}
	}
}

func (s *Server) respond(conn net.Conn, value any, err error) error {
	out := response{}
	if err != nil {
		var coded *Error
		if !errors.As(err, &coded) {
			coded = &Error{Code: "unavailable", Message: err.Error()}
		}
		out.Error = coded
	} else {
		var encodeErr error
		out.Data, encodeErr = json.Marshal(value)
		if encodeErr != nil {
			return encodeErr
		}
	}
	return writeJSON(conn, out, s.o.MaxFrameBytes)
}

func (s *Server) handle(ctx context.Context, conn net.Conn, req Request) error {
	if err := ctx.Err(); err != nil {
		return s.respond(conn, nil, err)
	}
	op, err := s.o.Handler(ctx, req)
	if err != nil {
		return s.respond(conn, nil, err)
	}
	var input *chunkReader
	if req.Upload {
		if err = s.respond(conn, struct{}{}, nil); err != nil {
			return err
		}
		input = &chunkReader{r: conn, remaining: req.Size}
	}
	var reader io.Reader
	if input != nil {
		reader = input
	}
	reply, callErr := op(reader)
	if reply.Stream != nil {
		defer reply.Stream.Close()
	}
	if input != nil {
		// Even rejected installs must consume their bounded upload before the
		// connection can safely be reused for the next request.
		if _, err = io.Copy(io.Discard, input); err != nil {
			return err
		}
	}
	if callErr != nil {
		return s.respond(conn, nil, callErr)
	}
	if reply.Stream == nil {
		return s.respond(conn, reply.Value, nil)
	}
	if !req.Streaming || req.Upload || reply.Size < 0 || reply.Size > s.o.MaxStreamBytes {
		return s.respond(conn, nil, fmt.Errorf("invalid or oversized TCP response stream"))
	}
	b, err := json.Marshal(reply.Value)
	if err != nil {
		return err
	}
	if err = writeJSON(conn, response{Data: b, Stream: true, Size: reply.Size}, s.o.MaxFrameBytes); err != nil {
		return err
	}
	return writeStream(conn, reply.Stream, reply.Size)
}
