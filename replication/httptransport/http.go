// Package transport supplies an internal HTTP transport. Authentication/TLS can
// be injected by the application; default examples bind loopback only.
package httptransport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	rep "github.com/koleter/rivulet/replication"
)

// failure is the JSON body of an error response.
type failure struct{ Error *rep.Error }

// ClientOptions configure a replication HTTP client.
type ClientOptions struct {
	URLs  []string // candidate endpoints, tried in order by Execute
	Group string
	HTTP  *http.Client
}

// Client is an HTTP transport to one group's nodes.
type Client struct{ options ClientOptions }

// NewClient builds a client, defaulting to an HTTP client with a 3s timeout.
func NewClient(o ClientOptions) *Client {
	o.URLs = append([]string(nil), o.URLs...)
	if o.HTTP == nil {
		o.HTTP = &http.Client{Timeout: 3 * time.Second}
	}
	return &Client{o}
}

// request performs one JSON RPC, decoding a coded error body or the response.
func (c *Client) request(ctx context.Context, base, method, path string, input, output any) error {
	var b []byte
	var err error
	if input != nil {
		b, err = json.Marshal(input)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(base, "/")+"/v1/groups/"+url.PathEscape(c.options.Group)+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := c.options.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		var failure struct{ Error *rep.Error }
		if err = json.NewDecoder(io.LimitReader(response.Body, 1024*1024)).Decode(&failure); err == nil && failure.Error != nil {
			return failure.Error
		}
		return fmt.Errorf("HTTP %d", response.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(response.Body, 32*1024*1024)).Decode(output)
}

// Execute runs a command, trying each URL in order until one succeeds or a
// non-not-primary error is returned.
func (c *Client) Execute(ctx context.Context, command []byte) (rep.Result, error) {
	var result rep.Result
	var last error = rep.E(rep.Unavailable, "no endpoints")
	for _, base := range c.options.URLs {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		err := c.request(ctx, base, "POST", "/command", command, &result)
		if err == nil {
			return result, nil
		}
		last = err
		var ce *rep.Error
		if !errors.As(err, &ce) || ce.Code != rep.NotPrimary {
			return result, err
		}
	}
	return result, last
}

// Sync sends a replication frame to the single configured replica endpoint.
func (c *Client) Sync(ctx context.Context, f rep.Frame) ([]rep.Receipt, error) {
	if len(c.options.URLs) != 1 {
		return nil, fmt.Errorf("replication endpoint must identify one node")
	}
	var acks []rep.Receipt
	err := c.request(ctx, c.options.URLs[0], "POST", "/replicate", f, &acks)
	return acks, err
}

// Status fetches status from the single configured endpoint.
func (c *Client) Status(ctx context.Context) (rep.Status, error) {
	var out rep.Status
	if len(c.options.URLs) != 1 {
		return out, fmt.Errorf("one replica endpoint required")
	}
	err := c.request(ctx, c.options.URLs[0], "GET", "/status", nil, &out)
	return out, err
}

// Read runs a follower read requiring minimum LSN min on the single
// configured endpoint.
func (c *Client) Read(ctx context.Context, command []byte, min uint64) (rep.Result, error) {
	var result rep.Result
	if len(c.options.URLs) != 1 {
		return result, fmt.Errorf("one replica endpoint required")
	}
	err := c.request(ctx, c.options.URLs[0], "POST", "/read?min_lsn="+strconv.FormatUint(min, 10), command, &result)
	return result, err
}

// Snapshot downloads the whole-image snapshot from the single configured
// endpoint.
func (c *Client) Snapshot(ctx context.Context) ([]byte, error) {
	var out []byte
	if len(c.options.URLs) != 1 {
		return nil, fmt.Errorf("one endpoint required")
	}
	err := c.request(ctx, c.options.URLs[0], "GET", "/snapshot", nil, &out)
	return out, err
}

// Install uploads a whole-image snapshot to the single configured endpoint.
func (c *Client) Install(ctx context.Context, b []byte) error {
	var out struct{}
	if len(c.options.URLs) != 1 {
		return fmt.Errorf("one endpoint required")
	}
	return c.request(ctx, c.options.URLs[0], "POST", "/snapshot", b, &out)
}

// ServerOptions configure the HTTP server.
type ServerOptions struct {
	Address     string
	Listener    net.Listener
	Groups      map[string]*rep.Node
	Middleware  func(http.Handler) http.Handler
	AllowRejoin bool
}

// Server hosts group nodes over HTTP.
type Server struct {
	server   *http.Server
	listener net.Listener
	Errors   chan error // receives Serve failures
}

// Start begins serving the configured groups over HTTP.
func Start(o ServerOptions) (*Server, error) {
	listener := o.Listener
	var err error
	if listener == nil {
		if o.Address == "" {
			o.Address = "127.0.0.1:0"
		}
		listener, err = net.Listen("tcp", o.Address)
		if err != nil {
			return nil, err
		}
	}
	groups := map[string]*rep.Node{}
	for id, n := range o.Groups {
		if id == "" || n == nil {
			_ = listener.Close()
			return nil, fmt.Errorf("invalid group")
		}
		groups[id] = n
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/groups/{group}/{action}", func(w http.ResponseWriter, r *http.Request) {
		n := groups[r.PathValue("group")]
		if n == nil {
			write(w, 404, failure{Error: rep.E(rep.Invalid, "group not hosted")})
			return
		}
		fail := func(err error) {
			var ce *rep.Error
			if !errors.As(err, &ce) {
				ce = rep.E(rep.Unavailable, "%v", err)
			}
			write(w, 503, failure{Error: ce})
		}
		if strings.Contains(r.PathValue("action"), "rejoin") || strings.HasPrefix(r.PathValue("action"), "recovery-") {
			serveRejoin(w, r, n, o.AllowRejoin)
			return
		}
		switch r.Method + " " + r.PathValue("action") {
		case "POST command", "POST read", "POST query":
			var command []byte
			if err := decode(w, r, &command); err != nil {
				write(w, 400, failure{Error: rep.E(rep.Invalid, "%v", err)})
				return
			}
			var result rep.Result
			var err error
			if r.PathValue("action") == "read" {
				min, e := strconv.ParseUint(r.URL.Query().Get("min_lsn"), 10, 64)
				if e != nil {
					write(w, 400, failure{Error: rep.E(rep.Invalid, "invalid LSN")})
					return
				}
				result, err = n.Read(r.Context(), command, min)
			} else if r.PathValue("action") == "query" {
				result, err = n.Query(r.Context(), command)
			} else {
				result, err = n.Execute(r.Context(), command)
			}
			if err != nil {
				fail(err)
				return
			}
			write(w, 200, result)
		case "POST replicate":
			var frame rep.Frame
			if err := decode(w, r, &frame); err != nil {
				fail(err)
				return
			}
			acks, err := n.Sync(r.Context(), frame)
			if err != nil {
				fail(err)
				return
			}
			write(w, 200, acks)
		case "GET status":
			write(w, 200, n.Status())
		case "POST checkpoint", "POST flush":
			var err error
			if r.PathValue("action") == "checkpoint" {
				err = n.Checkpoint(r.Context())
			} else {
				err = n.Flush(r.Context())
			}
			if err != nil {
				fail(err)
				return
			}
			write(w, 200, struct{}{})
		case "GET snapshot":
			b, err := n.Snapshot()
			if err != nil {
				fail(err)
				return
			}
			write(w, 200, b)
		case "POST snapshot":
			var b []byte
			if err := decode(w, r, &b); err != nil {
				fail(err)
				return
			}
			if err := n.Install(r.Context(), b); err != nil {
				fail(err)
				return
			}
			write(w, 200, struct{}{})
		default:
			write(w, 405, failure{Error: rep.E(rep.Invalid, "unsupported method/action")})
		}
	})
	var handler http.Handler = mux
	if o.Middleware != nil {
		handler = o.Middleware(handler)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second}
	s := &Server{server: server, listener: listener, Errors: make(chan error, 1)}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.Errors <- err
		}
	}()
	return s, nil
}

// URL returns the server's base URL.
func (s *Server) URL() string { return "http://" + s.listener.Addr().String() }

// Close gracefully shuts the server down, force-closing on failure.
func (s *Server) Close(ctx context.Context) error {
	err := s.server.Shutdown(ctx)
	if err != nil {
		_ = s.server.Close()
	}
	return err
}

// decode decodes exactly one bounded JSON value from the request body.
func decode(w http.ResponseWriter, r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 16*1024*1024)
	defer r.Body.Close()
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return fmt.Errorf("one JSON value required")
	}
	return nil
}

// write writes one JSON response with the given status.
func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// Query runs a primary query on the single configured endpoint.
func (c *Client) Query(ctx context.Context, data []byte) (rep.Result, error) {
	var out rep.Result
	if len(c.options.URLs) != 1 {
		return out, fmt.Errorf("one query endpoint required")
	}
	err := c.request(ctx, c.options.URLs[0], "POST", "/query", data, &out)
	return out, err
}

// Checkpoint triggers a checkpoint on the single configured endpoint.
func (c *Client) Checkpoint(ctx context.Context) error {
	if len(c.options.URLs) != 1 {
		return fmt.Errorf("one endpoint required")
	}
	var out struct{}
	return c.request(ctx, c.options.URLs[0], "POST", "/checkpoint", nil, &out)
}

// Flush triggers a flush on the single configured endpoint.
func (c *Client) Flush(ctx context.Context) error {
	if len(c.options.URLs) != 1 {
		return fmt.Errorf("one endpoint required")
	}
	var out struct{}
	return c.request(ctx, c.options.URLs[0], "POST", "/flush", nil, &out)
}
