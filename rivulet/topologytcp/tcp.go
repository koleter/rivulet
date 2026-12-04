// Package topologytcp serves read-only runtime metadata over TCP or TLS/mTLS.
// Management writes remain with the application's single TopologyStore owner.
package topologytcp

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/internal/tcpwire"
)

type ServerOptions struct {
	Address              string
	Listener             net.Listener
	TLSConfig            *tls.Config
	Provider             rivulet.TopologyProvider
	Timeout, IdleTimeout time.Duration
	MaxConnections       int
}

type Server struct {
	server *tcpwire.Server
	Errors <-chan error
}

func (s *Server) URL() string                     { return s.server.URL() }
func (s *Server) Close(ctx context.Context) error { return s.server.Close(ctx) }

func Start(o ServerOptions) (*Server, error) {
	if o.Provider == nil {
		return nil, fmt.Errorf("topology provider required")
	}
	handler := func(ctx context.Context, req tcpwire.Request) (tcpwire.Operation, error) {
		if req.Method != "snapshot" || req.Group != "" || req.Upload || req.Streaming {
			return nil, &tcpwire.Error{Code: "invalid", Message: "only topology snapshot is supported"}
		}
		var input *struct{}
		if err := tcpwire.Decode(req.Data, &input); err != nil {
			return nil, &tcpwire.Error{Code: "invalid", Message: err.Error()}
		}
		return func(_ io.Reader) (tcpwire.Reply, error) {
			topology, err := o.Provider.Snapshot(ctx)
			if err == nil {
				err = rivulet.ValidateTopology(topology)
			}
			return tcpwire.Reply{Value: topology}, err
		}, nil
	}
	s, err := tcpwire.Start(tcpwire.ServerOptions{Address: o.Address, Listener: o.Listener, TLSConfig: o.TLSConfig, Handler: handler, RequestTimeout: o.Timeout, IdleTimeout: o.IdleTimeout, MaxConnections: o.MaxConnections, MaxFrameBytes: 8 << 20})
	if err != nil {
		return nil, err
	}
	return &Server{server: s, Errors: s.Errors}, nil
}

type ClientOptions struct {
	URL       string
	TLSConfig *tls.Config
	Timeout   time.Duration
}
type Client struct {
	url  string
	wire *tcpwire.Client
}

func NewClient(o ClientOptions) *Client {
	return &Client{url: o.URL, wire: tcpwire.NewClient(tcpwire.ClientOptions{TLSConfig: o.TLSConfig, Timeout: o.Timeout, MaxFrameBytes: 8 << 20})}
}
func (c *Client) Close() error { return c.wire.Close() }
func (c *Client) Snapshot(ctx context.Context) (rivulet.Topology, error) {
	var out rivulet.Topology
	err := c.wire.Call(ctx, c.url, "", "snapshot", nil, &out)
	if err == nil {
		err = rivulet.ValidateTopology(out)
	}
	return out, err
}

var _ rivulet.TopologyProvider = (*Client)(nil)
