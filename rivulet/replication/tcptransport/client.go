// Package tcptransport supplies versioned, framed TCP replication RPCs with
// optional TLS/mTLS, bounded connection reuse, deadlines and raw snapshot streams.
// A transport failure never automatically replays a request.
package tcptransport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/internal/tcpwire"
	r "github.com/koleter/rivulet/replication"
)

// ClientOptions configures one group's endpoints. URLs must use tcp:// or
// tls://. TLSConfig is cloned; plaintext endpoints reject a TLS configuration.
type ClientOptions struct {
	URLs                                []string
	Group                               string
	TLSConfig                           *tls.Config
	Timeout, StreamTimeout, IdleTimeout time.Duration
	MaxFrameBytes, MaxConnections       int
	MaxStreamBytes                      int64
}

type Client struct {
	options ClientOptions
	wire    *tcpwire.Client
}

// NewClient defaults to 3s RPCs, 5m streams, 15s idle reuse, four connections,
// 32 MiB JSON frames and 1 GiB raw streams. Configuration errors fail requests.
func NewClient(o ClientOptions) *Client {
	o.URLs = append([]string(nil), o.URLs...)
	return &Client{options: o, wire: tcpwire.NewClient(tcpwire.ClientOptions{TLSConfig: o.TLSConfig, Timeout: o.Timeout, StreamTimeout: o.StreamTimeout, IdleTimeout: o.IdleTimeout, MaxFrameBytes: o.MaxFrameBytes, MaxConnections: o.MaxConnections, MaxStreamBytes: o.MaxStreamBytes})}
}

// Close releases idle connections and interrupts active requests.
func (c *Client) Close() error { return c.wire.Close() }

func applicationError(err error) error {
	var coded *tcpwire.Error
	if errors.As(err, &coded) {
		return r.E(r.Code(coded.Code), "%s", coded.Message)
	}
	return err
}

func (c *Client) call(ctx context.Context, method string, input, output any) error {
	if len(c.options.URLs) != 1 {
		return fmt.Errorf("one replica endpoint required")
	}
	return applicationError(c.wire.Call(ctx, c.options.URLs[0], c.options.Group, method, input, output))
}

// Execute tries another endpoint only after an explicit NotPrimary response.
// Network failures and InDoubt replies are returned without replaying a write.
func (c *Client) Execute(ctx context.Context, command []byte) (r.Result, error) {
	var result r.Result
	var last error = r.E(r.Unavailable, "no endpoints")
	for _, base := range c.options.URLs {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		last = applicationError(c.wire.Call(ctx, base, c.options.Group, "command", command, &result))
		if last == nil {
			return result, nil
		}
		var coded *r.Error
		if !errors.As(last, &coded) || coded.Code != r.NotPrimary {
			return result, last
		}
	}
	return result, last
}

func (c *Client) Sync(ctx context.Context, f r.Frame) ([]r.Receipt, error) {
	var out []r.Receipt
	err := c.call(ctx, "replicate", f, &out)
	return out, err
}
func (c *Client) Status(ctx context.Context) (r.Status, error) {
	var out r.Status
	err := c.call(ctx, "status", nil, &out)
	return out, err
}

type readRequest struct {
	Command []byte
	MinLSN  uint64
}

func (c *Client) Read(ctx context.Context, command []byte, min uint64) (r.Result, error) {
	var out r.Result
	err := c.call(ctx, "read", readRequest{command, min}, &out)
	return out, err
}
func (c *Client) Query(ctx context.Context, command []byte) (r.Result, error) {
	var out r.Result
	err := c.call(ctx, "query", command, &out)
	return out, err
}
func (c *Client) Snapshot(ctx context.Context) ([]byte, error) {
	var out []byte
	err := c.call(ctx, "snapshot", nil, &out)
	return out, err
}
func (c *Client) Install(ctx context.Context, b []byte) error { return c.call(ctx, "install", b, nil) }
func (c *Client) Checkpoint(ctx context.Context) error        { return c.call(ctx, "checkpoint", nil, nil) }
func (c *Client) Flush(ctx context.Context) error             { return c.call(ctx, "flush", nil, nil) }
func (c *Client) RejoinAnchor(ctx context.Context) (r.RecoveryAnchor, error) {
	var out r.RecoveryAnchor
	err := c.call(ctx, "rejoin-anchor", nil, &out)
	return out, err
}
func (c *Client) RecoverySnapshot(ctx context.Context, a r.RecoveryAnchor) ([]byte, error) {
	var out []byte
	err := c.call(ctx, "recovery-snapshot", a, &out)
	return out, err
}

type recoveryInstall struct {
	Anchor r.RecoveryAnchor
	Source string
	Image  []byte
}

func (c *Client) InstallRejoin(ctx context.Context, a r.RecoveryAnchor, source string, image []byte) error {
	return c.call(ctx, "rejoin-install", recoveryInstall{a, source, image}, nil)
}

type recoveryActivate struct {
	Operation        string
	Epoch, Committed uint64
	Digest           string
}

func (c *Client) ActivateRejoin(ctx context.Context, operation string, epoch, committed uint64, digest string) error {
	return c.call(ctx, "rejoin-activate", recoveryActivate{operation, epoch, committed, digest}, nil)
}

func (c *Client) SyncCheckpoint(ctx context.Context, f r.CheckpointFrame, reader io.Reader) ([]r.Receipt, error) {
	var out []r.Receipt
	if len(c.options.URLs) != 1 {
		return nil, fmt.Errorf("one replica endpoint required")
	}
	err := c.wire.Upload(ctx, c.options.URLs[0], c.options.Group, "sync-checkpoint", f, &out, reader, f.Checkpoint.Size)
	return out, applicationError(err)
}

type archiveRequest struct {
	Anchor *r.RecoveryAnchor
	Budget r.TransferOptions
}
type archiveInstall struct {
	Archive r.Archive
	Budget  r.TransferOptions
}

func (c *Client) OpenRecoveryArchive(ctx context.Context, a *r.RecoveryAnchor, o r.TransferOptions) (r.Archive, io.ReadCloser, error) {
	var out r.Archive
	if err := rivulet.CheckOwnership(ctx); err != nil {
		return out, nil, err
	}
	if err := o.Validate(); err != nil {
		return out, nil, err
	}
	if len(c.options.URLs) != 1 {
		return out, nil, fmt.Errorf("one recovery endpoint required")
	}
	reader, err := c.wire.Download(ctx, c.options.URLs[0], c.options.Group, "recovery-archive", archiveRequest{a, o}, &out)
	if err == nil {
		err = r.ValidateArchive(out, o)
		if err != nil {
			_ = reader.Close()
			reader = nil
		}
	}
	return out, reader, applicationError(err)
}

func (c *Client) InstallRecoveryArchive(ctx context.Context, a r.Archive, reader io.Reader, o r.TransferOptions) error {
	if err := rivulet.CheckOwnership(ctx); err != nil {
		return err
	}
	if err := r.ValidateArchive(a, o); err != nil {
		return err
	}
	if len(c.options.URLs) != 1 {
		return fmt.Errorf("one recovery endpoint required")
	}
	return applicationError(c.wire.Upload(ctx, c.options.URLs[0], c.options.Group, "rejoin-archive", archiveInstall{a, o}, nil, reader, a.Checkpoint.Size))
}

var _ r.Peer = (*Client)(nil)
var _ r.CheckpointPeer = (*Client)(nil)
var _ r.RecoveryArchiver = (*Client)(nil)
