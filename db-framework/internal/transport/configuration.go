package transport

import (
	"context"
	"fmt"
	"net/http"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
)

type configurationRequest struct {
	ID           string
	Epoch        uint64
	Anchor       r.RecoveryAnchor
	Frame        r.Frame
	Ticket       rivulet.ConfigurationTicket
	Limit, Bytes int
}

func (c *Client) configuration(ctx context.Context, path string, input any, output any) error {
	if len(c.options.URLs) != 1 {
		return fmt.Errorf("one configuration endpoint required")
	}
	return c.request(ctx, c.options.URLs[0], "POST", "/membership-"+path, input, output)
}
func (c *Client) ProtectLog(ctx context.Context, id string, epoch uint64) error {
	var out struct{}
	return c.configuration(ctx, "protect", configurationRequest{ID: id, Epoch: epoch}, &out)
}
func (c *Client) ReleaseLog(ctx context.Context, id string) error {
	var out struct{}
	return c.configuration(ctx, "unprotect", configurationRequest{ID: id}, &out)
}
func (c *Client) FreezeConfiguration(ctx context.Context, id string, epoch uint64) (r.RecoveryAnchor, error) {
	var out r.RecoveryAnchor
	err := c.configuration(ctx, "freeze", configurationRequest{ID: id, Epoch: epoch}, &out)
	return out, err
}
func (c *Client) RecoveryPosition(ctx context.Context) (r.RecoveryAnchor, error) {
	var out r.RecoveryAnchor
	err := c.configuration(ctx, "position", configurationRequest{}, &out)
	return out, err
}
func (c *Client) ExportCommittedDelta(ctx context.Context, a r.RecoveryAnchor, limit, bytes int) (r.Frame, error) {
	var out r.Frame
	err := c.configuration(ctx, "delta", configurationRequest{Anchor: a, Limit: limit, Bytes: bytes}, &out)
	return out, err
}
func (c *Client) SyncConfiguration(ctx context.Context, id string, frame r.Frame) ([]r.Receipt, error) {
	var out []r.Receipt
	err := c.configuration(ctx, "sync", configurationRequest{ID: id, Frame: frame}, &out)
	return out, err
}
func (c *Client) Configure(ctx context.Context, t rivulet.ConfigurationTicket, _ *r.PrimaryOptions) error {
	var out struct{}
	return c.configuration(ctx, "configure", configurationRequest{Ticket: t}, &out)
}
func (c *Client) ReleaseConfiguration(ctx context.Context, t rivulet.ConfigurationTicket) error {
	var out struct{}
	return c.configuration(ctx, "release", configurationRequest{Ticket: t}, &out)
}
func serveConfiguration(w http.ResponseWriter, req *http.Request, n Replica) error {
	target, ok := n.(r.ConfigurationReplica)
	if !ok {
		return fmt.Errorf("configuration extension unsupported")
	}
	var input configurationRequest
	if err := decode(w, req, &input); err != nil {
		return err
	}
	var out any = struct{}{}
	var err error
	switch req.PathValue("action") {
	case "membership-protect":
		err = target.ProtectLog(req.Context(), input.ID, input.Epoch)
	case "membership-unprotect":
		err = target.ReleaseLog(req.Context(), input.ID)
	case "membership-freeze":
		out, err = target.FreezeConfiguration(req.Context(), input.ID, input.Epoch)
	case "membership-position":
		out, err = target.RecoveryPosition(req.Context())
	case "membership-delta":
		out, err = target.ExportCommittedDelta(req.Context(), input.Anchor, input.Limit, input.Bytes)
	case "membership-sync":
		out, err = target.SyncConfiguration(req.Context(), input.ID, input.Frame)
	case "membership-configure":
		err = target.Configure(req.Context(), input.Ticket, nil)
	case "membership-release":
		err = target.ReleaseConfiguration(req.Context(), input.Ticket)
	default:
		return fmt.Errorf("unknown configuration action")
	}
	if err != nil {
		return err
	}
	write(w, 200, out)
	return nil
}
