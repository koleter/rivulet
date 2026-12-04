package tcpwire

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/koleter/rivulet/internal/testcert"
)

func echoHandler(ctx context.Context, req Request) (Operation, error) {
	return func(reader io.Reader) (Reply, error) {
		switch req.Method {
		case "echo":
			var value string
			if err := Decode(req.Data, &value); err != nil {
				return Reply{}, err
			}
			return Reply{Value: value}, nil
		case "wait":
			<-ctx.Done()
			return Reply{}, ctx.Err()
		case "upload":
			n, err := io.Copy(io.Discard, reader)
			return Reply{Value: n}, err
		case "download":
			return Reply{Value: "archive", Stream: io.NopCloser(strings.NewReader(strings.Repeat("x", 3<<20))), Size: 3 << 20}, nil
		default:
			return Reply{}, &Error{Code: "invalid", Message: "unknown method"}
		}
	}, nil
}

func testServer(t *testing.T, options ServerOptions) *Server {
	t.Helper()
	if options.Handler == nil {
		options.Handler = echoHandler
	}
	s, err := Start(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return s
}

func TestFramingRejectsVersionOversizeAndTruncation(t *testing.T) {
	var buffer bytes.Buffer
	if err := writeFrame(&buffer, []byte("data"), 100); err != nil {
		t.Fatal(err)
	}
	valid := bytes.Clone(buffer.Bytes())
	for _, test := range []struct {
		name  string
		frame []byte
	}{
		{"version", append([]byte("BAD!"), valid[4:]...)},
		{"header", valid[:7]}, {"body", valid[:len(valid)-1]},
		{"oversize", append([]byte(wireVersion), 0x7f, 0xff, 0xff, 0xff)},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := readFrame(bytes.NewReader(test.frame), 100); err == nil {
				t.Fatal("malformed frame accepted")
			}
		})
	}
	data, err := readFrame(&oneByteReader{bytes.NewReader(valid)}, 100)
	if err != nil || string(data) != "data" {
		t.Fatal(data, err)
	}
	if err = writeFrame(&buffer, make([]byte, 101), 100); err == nil {
		t.Fatal("oversized write accepted")
	}
}

type oneByteReader struct{ io.Reader }

func (r *oneByteReader) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return r.Reader.Read(p)
}

func TestStreamingBoundaryChecks(t *testing.T) {
	for _, test := range []struct {
		name, input string
		size        int64
	}{{"short", "x", 2}, {"long", "xxx", 2}} {
		t.Run(test.name, func(t *testing.T) {
			var b bytes.Buffer
			if err := writeStream(&b, strings.NewReader(test.input), test.size); err == nil {
				t.Fatal("wrong stream size accepted")
			}
		})
	}
	var b bytes.Buffer
	if err := writeStream(&b, strings.NewReader("hello"), 5); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(&chunkReader{r: &b, remaining: 5})
	if err != nil || string(data) != "hello" {
		t.Fatal(string(data), err)
	}
	var truncated bytes.Buffer
	_ = writeFrame(&truncated, nil, chunkSize)
	if _, err = io.ReadAll(&chunkReader{r: &truncated, remaining: 1}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
}

type countingListener struct {
	net.Listener
	accepted atomic.Int32
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}
	return c, err
}

func TestConnectionReuseConcurrentCallsAndStreams(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := &countingListener{Listener: l}
	s := testServer(t, ServerOptions{Listener: listener, MaxFrameBytes: 1024})
	c := NewClient(ClientOptions{MaxConnections: 2, MaxFrameBytes: 1024})
	defer c.Close()
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		var out string
		if err = c.Call(ctx, s.URL(), "g", "echo", "reuse", &out); err != nil || out != "reuse" {
			t.Fatal(out, err)
		}
	}
	if listener.accepted.Load() != 1 {
		t.Fatal("connection not reused")
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var out string
			if err := c.Call(ctx, s.URL(), "g", "echo", "concurrent", &out); err != nil || out != "concurrent" {
				t.Errorf("%q: %v", out, err)
			}
		}()
	}
	wg.Wait()
	if listener.accepted.Load() > 2 {
		t.Fatal("pool exceeded limit", listener.accepted.Load())
	}
	var count int64
	if err = c.Upload(ctx, s.URL(), "g", "upload", nil, &count, strings.NewReader(strings.Repeat("y", 3<<20)), 3<<20); err != nil || count != 3<<20 {
		t.Fatal(count, err)
	}
	for _, early := range []bool{true, false} {
		var metadata string
		reader, err := c.Download(ctx, s.URL(), "g", "download", nil, &metadata)
		if err != nil || metadata != "archive" {
			t.Fatal(metadata, err)
		}
		if !early {
			if n, err := io.Copy(io.Discard, reader); err != nil || n != 3<<20 {
				t.Fatal(n, err)
			}
			var extra [1]byte
			if _, err := reader.Read(extra[:]); err != io.EOF {
				t.Fatal("completed stream lost EOF", err)
			}
		}
		_ = reader.Close()
		var out string
		if err := c.Call(ctx, s.URL(), "g", "echo", "after-stream", &out); err != nil || out != "after-stream" {
			t.Fatal(out, err)
		}
	}
}

func TestCloseInterruptsTLSHandshakeAndServerRequests(t *testing.T) {
	t.Run("client-handshake", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		accepted := make(chan net.Conn, 1)
		go func() {
			conn, err := listener.Accept()
			if err == nil {
				accepted <- conn
			}
		}()
		c := NewClient(ClientOptions{Timeout: time.Second})
		defer c.Close()
		result := make(chan error, 1)
		go func() {
			result <- c.Call(context.Background(), "tls://"+listener.Addr().String(), "g", "echo", "hello", nil)
		}()
		var conn net.Conn
		select {
		case conn = <-accepted:
			defer conn.Close()
		case <-time.After(time.Second):
			t.Fatal("no connection")
		}
		_ = c.Close()
		select {
		case err := <-result:
			if err == nil {
				t.Fatal("closed handshake succeeded")
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("client close did not cancel handshake")
		}
	})
	t.Run("server-operation", func(t *testing.T) {
		started := make(chan struct{})
		s := testServer(t, ServerOptions{Handler: func(ctx context.Context, _ Request) (Operation, error) {
			return func(io.Reader) (Reply, error) { close(started); <-ctx.Done(); return Reply{}, ctx.Err() }, nil
		}})
		c := NewClient(ClientOptions{})
		defer c.Close()
		result := make(chan error, 1)
		go func() { result <- c.Call(context.Background(), s.URL(), "g", "wait", nil, nil) }()
		<-started
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-result:
			if err == nil {
				t.Fatal("closed server replied successfully")
			}
		case <-time.After(time.Second):
			t.Fatal("server close did not interrupt request")
		}
	})
}

func timeoutTestExchange(ctx context.Context, c *Client, endpoint, method string) error {
	switch method {
	case "upload":
		return c.Upload(ctx, endpoint, "g", method, nil, nil, strings.NewReader("x"), 1)
	case "download":
		reader, err := c.Download(ctx, endpoint, "g", method, nil, nil)
		if err == nil {
			_ = reader.Close()
		}
		return err
	default:
		return c.Call(ctx, endpoint, "g", method, nil, nil)
	}
}

func TestClientCancellationDoesNotShortenServerDeadline(t *testing.T) {
	for _, method := range []string{"call", "upload", "download"} {
		t.Run(method, func(t *testing.T) {
			started := make(chan context.Context, 1)
			finished := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			s := testServer(t, ServerOptions{
				RequestTimeout: 10 * time.Second, StreamTimeout: 20 * time.Second,
				Handler: func(ctx context.Context, _ Request) (Operation, error) {
					return func(io.Reader) (Reply, error) {
						defer close(finished)
						started <- ctx
						select {
						case <-ctx.Done():
							return Reply{}, ctx.Err()
						case <-release:
							if method == "download" {
								return Reply{Stream: io.NopCloser(strings.NewReader("x")), Size: 1}, nil
							}
							return Reply{}, nil
						}
					}, nil
				},
			})
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			c := NewClient(ClientOptions{Timeout: time.Second, StreamTimeout: time.Second})
			defer c.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- timeoutTestExchange(ctx, c, s.URL(), method) }()
			var serverCtx context.Context
			select {
			case serverCtx = <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("server did not start operation")
			}
			deadline, ok := serverCtx.Deadline()
			minimum := 5 * time.Second
			if method != "call" {
				minimum = 15 * time.Second
			}
			if !ok || time.Until(deadline) < minimum {
				t.Fatal("client shortened the server's local deadline", deadline)
			}
			cancel()
			select {
			case err := <-result:
				if !errors.Is(err, context.Canceled) {
					t.Fatal("client cancellation did not interrupt the exchange", err)
				}
			case <-time.After(time.Second):
				t.Fatal("client cancellation blocked")
			}
			if err := serverCtx.Err(); err != nil {
				t.Fatal("client cancellation canceled server processing", err)
			}
			once.Do(func() { close(release) })
			select {
			case <-finished:
			case <-time.After(time.Second):
				t.Fatal("server operation did not complete")
			}
		})
	}
}

func TestServerEnforcesItsOwnRequestAndStreamTimeouts(t *testing.T) {
	for _, method := range []string{"call", "upload", "download"} {
		t.Run(method, func(t *testing.T) {
			result := make(chan error, 1)
			s := testServer(t, ServerOptions{
				RequestTimeout: 30 * time.Millisecond, StreamTimeout: 60 * time.Millisecond,
				Handler: func(ctx context.Context, _ Request) (Operation, error) {
					return func(io.Reader) (Reply, error) {
						<-ctx.Done()
						result <- ctx.Err()
						return Reply{}, ctx.Err()
					}, nil
				},
			})
			c := NewClient(ClientOptions{Timeout: 2 * time.Second, StreamTimeout: 2 * time.Second})
			defer c.Close()
			if err := timeoutTestExchange(context.Background(), c, s.URL(), method); err == nil {
				t.Fatal("operation succeeded after server timeout")
			}
			select {
			case err := <-result:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("server did not expire its own operation", err)
				}
			case <-time.After(time.Second):
				t.Fatal("server operation did not time out")
			}
		})
	}
}

func TestPoolEvictsIdleConnectionsAcrossEndpoints(t *testing.T) {
	a, b := testServer(t, ServerOptions{}), testServer(t, ServerOptions{})
	c := NewClient(ClientOptions{MaxConnections: 1})
	defer c.Close()
	for _, endpoint := range []string{a.URL(), b.URL(), a.URL()} {
		if err := c.Call(context.Background(), endpoint, "g", "echo", "hello", nil); err != nil {
			t.Fatal(err)
		}
		c.mu.Lock()
		count := len(c.all) + c.pending
		c.mu.Unlock()
		if count != 1 {
			t.Fatal("pool resource limit exceeded", count)
		}
	}
}

type unreadableUpload struct{}

func (unreadableUpload) Read([]byte) (int, error) { return 0, errors.New("upload must not be read") }

func TestUploadPreflightRejectsWithoutReadingPayload(t *testing.T) {
	s := testServer(t, ServerOptions{Handler: func(ctx context.Context, req Request) (Operation, error) {
		if req.Method == "disabled" {
			return nil, &Error{Code: "unavailable", Message: "disabled"}
		}
		return echoHandler(ctx, req)
	}})
	c := NewClient(ClientOptions{})
	defer c.Close()
	err := c.Upload(context.Background(), s.URL(), "g", "disabled", nil, nil, unreadableUpload{}, 1)
	var coded *Error
	if !errors.As(err, &coded) || coded.Message != "disabled" {
		t.Fatal(err)
	}
	if err = c.Call(context.Background(), s.URL(), "g", "echo", "after-preflight", nil); err != nil {
		t.Fatal("preflight poisoned connection", err)
	}
}

func TestCancelledDownloadReleasesPoolSlot(t *testing.T) {
	s := testServer(t, ServerOptions{})
	c := NewClient(ClientOptions{MaxConnections: 1})
	defer c.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader, err := c.Download(ctx, s.URL(), "g", "download", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	cancel()
	// The caller has not consumed or closed the canceled stream yet. Its
	// released slot must already be available to a subsequent request.
	next, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if err = c.Call(next, s.URL(), "g", "echo", "after-cancel", nil); err != nil {
		t.Fatal("canceled stream retained pool slot", err)
	}
}

func TestCancellationQueueCloseAndReconnect(t *testing.T) {
	s := testServer(t, ServerOptions{})
	c := NewClient(ClientOptions{MaxConnections: 1})
	defer c.Close()
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- c.Call(ctx, s.URL(), "g", "wait", nil, nil) }()
	// Acquiring the only slot makes queue cancellation deterministic.
	deadline := time.Now().Add(time.Second)
	for len(c.slots) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	queued, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()
	if err := c.Call(queued, s.URL(), "g", "echo", "queued", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("queue deadline", err)
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation blocked")
	}
	var out string
	if err := c.Call(context.Background(), s.URL(), "g", "echo", "new connection", &out); err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	go func() { result <- c.Call(ctx, s.URL(), "g", "wait", nil, nil) }()
	deadline = time.Now().Add(time.Second)
	for len(c.slots) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	_ = c.Close()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("active RPC succeeded after close")
		}
	case <-time.After(time.Second):
		t.Fatal("close did not interrupt RPC")
	}
	if err := c.Call(context.Background(), s.URL(), "g", "echo", "closed", nil); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}

func TestTLSAndMutualAuthentication(t *testing.T) {
	a := testcert.New(t)
	for _, mutual := range []bool{false, true} {
		name := "TLS"
		if mutual {
			name = "mTLS"
		}
		t.Run(name, func(t *testing.T) {
			s := testServer(t, ServerOptions{TLSConfig: a.Server(t, mutual)})
			clientConfig := a.Client(t, mutual)
			for _, test := range []struct {
				name    string
				config  *tls.Config
				success bool
			}{
				{"trusted", clientConfig, true},
				{"missing-client-certificate", a.Client(t, false), !mutual},
				{"wrong-CA", testcert.New(t).Client(t, true), false},
				{"wrong-client-CA", func() *tls.Config { c := testcert.New(t).Client(t, true); c.RootCAs = a.Pool; return c }(), !mutual},
				{"wrong-hostname", func() *tls.Config { c := clientConfig.Clone(); c.ServerName = "wrong.example"; return c }(), false},
				{"expired-client", func() *tls.Config {
					c := a.Client(t, false)
					expired := a.Issue(t, time.Now().Add(-time.Hour))
					c.Certificates = []tls.Certificate{expired.Certificate}
					return c
				}(), !mutual},
			} {
				t.Run(test.name, func(t *testing.T) {
					c := NewClient(ClientOptions{TLSConfig: test.config})
					defer c.Close()
					var out string
					err := c.Call(context.Background(), s.URL(), "g", "echo", "encrypted", &out)
					if (err == nil) != test.success || (err == nil && out != "encrypted") {
						t.Fatal(out, err)
					}
				})
			}
			plain := NewClient(ClientOptions{})
			defer plain.Close()
			if err := plain.Call(context.Background(), strings.Replace(s.URL(), "tls://", "tcp://", 1), "g", "echo", "plaintext", nil); err == nil {
				t.Fatal("TLS listener accepted plaintext")
			}
			secure := NewClient(ClientOptions{TLSConfig: clientConfig})
			defer secure.Close()
			if err := secure.Call(context.Background(), strings.Replace(s.URL(), "tls://", "tcp://", 1), "g", "echo", "downgrade", nil); err == nil {
				t.Fatal("TLS configuration downgraded to plaintext")
			}
		})
	}
	expired := a.Server(t, false)
	identity := a.Issue(t, time.Now().Add(-time.Hour))
	expired.Certificates = []tls.Certificate{identity.Certificate}
	s := testServer(t, ServerOptions{TLSConfig: expired})
	c := NewClient(ClientOptions{TLSConfig: a.Client(t, false)})
	defer c.Close()
	if err := c.Call(context.Background(), s.URL(), "g", "echo", "expired-server", nil); err == nil {
		t.Fatal("expired server accepted")
	}
}

func TestProtocolFailuresAndServerLimits(t *testing.T) {
	s := testServer(t, ServerOptions{MaxFrameBytes: 1024, MaxConnections: 1, HandshakeTimeout: 20 * time.Millisecond})
	for _, magic := range []string{"BAD!", wireVersion} {
		conn, err := net.Dial("tcp", s.listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		var h [8]byte
		copy(h[:4], magic)
		binary.BigEndian.PutUint32(h[4:], 1025)
		_, _ = conn.Write(h[:])
		var b [1]byte
		if _, err = conn.Read(b[:]); err == nil {
			t.Fatal("bad protocol accepted")
		}
		_ = conn.Close()
	}
	if _, err := Start(ServerOptions{Handler: echoHandler, TLSConfig: &tls.Config{}}); err == nil {
		t.Fatal("missing TLS server certificate accepted")
	}
	bad := NewClient(ClientOptions{TLSConfig: &tls.Config{InsecureSkipVerify: true}})
	defer bad.Close()
	if err := bad.Call(context.Background(), "tls://127.0.0.1:1", "g", "echo", "x", nil); err == nil {
		t.Fatal("insecure TLS accepted")
	}
	if _, err := Start(ServerOptions{Handler: echoHandler, MaxConnections: -1}); err == nil {
		t.Fatal("invalid connection limit accepted")
	}
}
