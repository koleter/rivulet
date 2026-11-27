// Package transport supplies an internal HTTP transport. Authentication/TLS can
// be injected by the application; default examples bind loopback only.
package transport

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

	core "dbplan/framework/api"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

type ClientOptions struct {
	URLs  []string
	Shard string
	HTTP  *http.Client
}
type Client struct{ options ClientOptions }

func NewClient(o ClientOptions) *Client {
	o.URLs = append([]string(nil), o.URLs...)
	if o.HTTP == nil {
		o.HTTP = &http.Client{Timeout: 3 * time.Second}
	}
	return &Client{o}
}
func (c *Client) request(ctx context.Context, base, method, path string, input, output any) error {
	return request(ctx, c.options.HTTP, base, method, "/v1/shards/"+url.PathEscape(c.options.Shard)+path, input, output)
}
func request(ctx context.Context, client *http.Client, base, method, path string, input, output any) error {
	if err := rivulet.CheckOwnership(ctx); err != nil {
		return err
	}
	var b []byte
	var err error
	if input != nil {
		b, err = json.Marshal(input)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(base, "/")+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token := rivulet.Token(ctx); token.Generation > 0 {
		b, _ := json.Marshal(token)
		req.Header.Set("X-DBPlan-Management", string(b))
	}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		var failure struct{ Error *core.Error }
		if err = json.NewDecoder(io.LimitReader(response.Body, 1024*1024)).Decode(&failure); err == nil && failure.Error != nil {
			return failure.Error
		}
		return fmt.Errorf("HTTP %d", response.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(response.Body, 32*1024*1024)).Decode(output)
}
func (c *Client) Execute(ctx context.Context, command core.Command) (core.Result, error) {
	var result core.Result
	var last error = core.E(core.Unavailable, "no endpoints")
	for _, base := range c.options.URLs {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		err := c.request(ctx, base, "POST", "/command", command, &result)
		if err == nil {
			return result, nil
		}
		last = err
		var ce *core.Error
		if !errors.As(err, &ce) || ce.Code != core.NotLeader {
			return result, err
		}
	}
	return result, last
}
func (c *Client) Sync(ctx context.Context, f replication.Frame) ([]replication.Receipt, error) {
	if len(c.options.URLs) != 1 {
		return nil, fmt.Errorf("replication endpoint must identify one node")
	}
	var acks []replication.Receipt
	err := c.request(ctx, c.options.URLs[0], "POST", "/replicate", f, &acks)
	return acks, err
}
func (c *Client) Status(ctx context.Context) (replication.Status, error) {
	var out replication.Status
	if len(c.options.URLs) != 1 {
		return out, fmt.Errorf("one replica endpoint required")
	}
	err := c.request(ctx, c.options.URLs[0], "GET", "/status", nil, &out)
	return out, err
}
func (c *Client) Read(ctx context.Context, command core.Command, min uint64) (core.Result, error) {
	var result core.Result
	if len(c.options.URLs) != 1 {
		return result, fmt.Errorf("one replica endpoint required")
	}
	err := c.request(ctx, c.options.URLs[0], "POST", "/read?min_lsn="+strconv.FormatUint(min, 10), command, &result)
	return result, err
}
func (c *Client) Snapshot(ctx context.Context) ([]byte, error) {
	var out []byte
	if len(c.options.URLs) != 1 {
		return nil, fmt.Errorf("one endpoint required")
	}
	err := c.request(ctx, c.options.URLs[0], "GET", "/snapshot", nil, &out)
	return out, err
}
func (c *Client) Install(ctx context.Context, b []byte) error {
	var out struct{}
	if len(c.options.URLs) != 1 {
		return fmt.Errorf("one endpoint required")
	}
	return c.request(ctx, c.options.URLs[0], "POST", "/snapshot", b, &out)
}

// Replica is the database-facing service boundary, implemented by the framework
// adapter. The generic replication module has no dependency on this package.
type Replica interface {
	core.Executor
	Sync(context.Context, replication.Frame) ([]replication.Receipt, error)
	Status() replication.Status
	Read(context.Context, core.Command, uint64) (core.Result, error)
	Snapshot() ([]byte, error)
	Install(context.Context, []byte) error
	Checkpoint(context.Context) error
	Flush(context.Context) error
	ChangeRole(uint64, replication.Role, uint64) error
	RejoinAnchor(context.Context) (replication.RecoveryAnchor, error)
	RecoverySnapshot(context.Context, replication.RecoveryAnchor) ([]byte, error)
	InstallRejoin(context.Context, replication.RecoveryAnchor, string, []byte) error
	ActivateRejoin(context.Context, string, uint64, uint64, string) error
	ReleaseSwitch(context.Context, rivulet.SwitchTicket) error
}
type ServerOptions struct {
	Address             string
	Listener            net.Listener
	Shards              map[string]Replica
	Middleware          func(http.Handler) http.Handler
	Coordinator         Coordinator
	AllowAdministration bool
	ResolveReplica      func(string) Replica
}
type Server struct {
	server   *http.Server
	listener net.Listener
	Errors   chan error
}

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
	shards := map[string]Replica{}
	for id, n := range o.Shards {
		if id == "" || n == nil {
			_ = listener.Close()
			return nil, fmt.Errorf("invalid shard")
		}
		shards[id] = n
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/shards/{shard}/{action}", func(w http.ResponseWriter, r *http.Request) {
		n := shards[r.PathValue("shard")]
		if n == nil && o.ResolveReplica != nil {
			n = o.ResolveReplica(r.PathValue("shard"))
		}
		if n == nil {
			write(w, 404, core.Result{Error: core.E(core.NotFound, "shard not hosted")})
			return
		}
		fail := func(err error) {
			var ce *core.Error
			if !errors.As(err, &ce) {
				var re *replication.Error
				if errors.As(err, &re) {
					ce = core.E(core.Code(re.Code), "%s", re.Message)
				} else {
					ce = core.E(core.Unavailable, "%v", err)
				}
			}
			write(w, 503, core.Result{Error: ce})
		}
		action := r.Method + " " + r.PathValue("action")
		if strings.HasPrefix(r.PathValue("action"), "membership-") {
			if !o.AllowAdministration {
				fail(core.E(core.Disabled, "administration is disabled"))
				return
			}
			if err := serveConfiguration(w, r, n); err != nil {
				fail(err)
			}
			return
		}
		if !o.AllowAdministration && (action == "POST snapshot" || action == "POST checkpoint" || action == "POST flush" || action == "POST role" || action == "POST switch-release" || strings.Contains(r.PathValue("action"), "rejoin") || strings.HasPrefix(r.PathValue("action"), "recovery-")) {
			fail(core.E(core.Disabled, "administration is disabled"))
			return
		}
		switch action {
		case "POST recovery-archive":
			if err := serveRecoveryArchive(w, r, n); err != nil {
				fail(err)
			}
		case "POST rejoin-archive":
			if err := receiveRecoveryArchive(w, r, n); err != nil {
				fail(err)
			}
		case "POST checkpoint-stream":
			if err := receiveCheckpoint(w, r, n); err != nil {
				fail(err)
			}
		case "POST command", "POST read":
			var command core.Command
			if err := decode(w, r, &command); err != nil {
				write(w, 400, core.Result{Error: core.E(core.Invalid, "%v", err)})
				return
			}
			var result core.Result
			var err error
			if r.PathValue("action") == "read" {
				min, e := strconv.ParseUint(r.URL.Query().Get("min_lsn"), 10, 64)
				if e != nil {
					write(w, 400, core.Result{Error: core.E(core.Invalid, "invalid LSN")})
					return
				}
				result, err = n.Read(r.Context(), command, min)
			} else {
				result, err = n.Execute(r.Context(), command)
			}
			if err != nil {
				fail(err)
				return
			}
			write(w, 200, result)
		case "POST replicate":
			var frame replication.Frame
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
		case "POST role":
			var change roleChange
			if err := decode(w, r, &change); err != nil {
				fail(err)
				return
			}
			if err := n.ChangeRole(change.Epoch, change.Role, change.Commit); err != nil {
				fail(err)
				return
			}
			write(w, 200, struct{}{})
		case "POST switch-release":
			var ticket rivulet.SwitchTicket
			if err := decode(w, r, &ticket); err != nil {
				fail(err)
				return
			}
			if err := n.ReleaseSwitch(r.Context(), ticket); err != nil {
				fail(err)
				return
			}
			write(w, 200, struct{}{})
		case "GET rejoin-anchor":
			anchor, err := n.RejoinAnchor(r.Context())
			if err != nil {
				fail(err)
				return
			}
			write(w, 200, anchor)
		case "POST recovery-snapshot":
			var anchor replication.RecoveryAnchor
			if err := decode(w, r, &anchor); err != nil {
				fail(err)
				return
			}
			b, err := n.RecoverySnapshot(r.Context(), anchor)
			if err != nil {
				fail(err)
				return
			}
			write(w, 200, b)
		case "POST rejoin-install":
			var input rejoinInstall
			if err := decode(w, r, &input); err != nil {
				fail(err)
				return
			}
			if err := n.InstallRejoin(r.Context(), input.Anchor, input.Source, input.Image); err != nil {
				fail(err)
				return
			}
			write(w, 200, struct{}{})
		case "POST rejoin-activate":
			var input rejoinActivate
			if err := decode(w, r, &input); err != nil {
				fail(err)
				return
			}
			if err := n.ActivateRejoin(r.Context(), input.Operation, input.Epoch, input.Committed, input.Digest); err != nil {
				fail(err)
				return
			}
			write(w, 200, struct{}{})
		case "GET status":
			write(w, 200, n.Status())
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
			write(w, 405, core.Result{Error: core.E(core.Invalid, "unsupported method/action")})
		}
	})
	registerCoordinator(mux, o.Coordinator, o.AllowAdministration)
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
func (s *Server) URL() string { return "http://" + s.listener.Addr().String() }
func (s *Server) Close(ctx context.Context) error {
	err := s.server.Shutdown(ctx)
	if err != nil {
		_ = s.server.Close()
	}
	return err
}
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
func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
