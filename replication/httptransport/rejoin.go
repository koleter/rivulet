package httptransport

import (
	"context"
	"fmt"
	"net/http"

	r "github.com/koleter/rivulet/replication"
)

// recoveryInstall is the rejoin-install request body.
type recoveryInstall struct {
	Anchor r.RecoveryAnchor
	Source string
	Image  []byte
}

// recoveryActivate is the rejoin-activate request body.
type recoveryActivate struct {
	Operation        string
	Epoch, Committed uint64
	Digest           string
}

// serveRejoin routes recovery and rejoin actions, gated by enabled.
func serveRejoin(w http.ResponseWriter, req *http.Request, n *r.Node, enabled bool) {
	fail := func(err error) { write(w, 503, failure{Error: r.E(r.Unavailable, "%v", err)}) }
	if !enabled {
		fail(fmt.Errorf("rejoin RPC is disabled"))
		return
	}
	switch req.Method + " " + req.PathValue("action") {
	case "POST recovery-archive":
		if err := serveRecoveryArchive(w, req, n); err != nil {
			fail(err)
		}
	case "POST rejoin-archive":
		if err := receiveRecoveryArchive(w, req, n); err != nil {
			fail(err)
		}
	case "GET rejoin-anchor":
		a, err := n.RejoinAnchor(req.Context())
		if err != nil {
			fail(err)
			return
		}
		write(w, 200, a)
	case "POST recovery-snapshot":
		var a r.RecoveryAnchor
		if err := decode(w, req, &a); err != nil {
			fail(err)
			return
		}
		b, err := n.RecoverySnapshot(req.Context(), a)
		if err != nil {
			fail(err)
			return
		}
		write(w, 200, b)
	case "POST rejoin-install":
		var input recoveryInstall
		if err := decode(w, req, &input); err != nil {
			fail(err)
			return
		}
		if err := n.InstallRejoin(req.Context(), input.Anchor, input.Source, input.Image); err != nil {
			fail(err)
			return
		}
		write(w, 200, struct{}{})
	case "POST rejoin-activate":
		var input recoveryActivate
		if err := decode(w, req, &input); err != nil {
			fail(err)
			return
		}
		if err := n.ActivateRejoin(req.Context(), input.Operation, input.Epoch, input.Committed, input.Digest); err != nil {
			fail(err)
			return
		}
		write(w, 200, struct{}{})
	default:
		write(w, 405, failure{Error: r.E(r.Invalid, "unknown recovery action")})
	}
}

// recoveryRequest performs a single-endpoint recovery RPC.
func (c *Client) recoveryRequest(ctx context.Context, method, path string, input, output any) error {
	if len(c.options.URLs) != 1 {
		return fmt.Errorf("one recovery endpoint required")
	}
	return c.request(ctx, c.options.URLs[0], method, path, input, output)
}

// RejoinAnchor fetches the target's rejoin anchor.
func (c *Client) RejoinAnchor(ctx context.Context) (r.RecoveryAnchor, error) {
	var a r.RecoveryAnchor
	err := c.recoveryRequest(ctx, "GET", "/rejoin-anchor", nil, &a)
	return a, err
}

// RecoverySnapshot fetches a fenced recovery snapshot for the anchor.
func (c *Client) RecoverySnapshot(ctx context.Context, a r.RecoveryAnchor) ([]byte, error) {
	var b []byte
	err := c.recoveryRequest(ctx, "POST", "/recovery-snapshot", a, &b)
	return b, err
}

// InstallRejoin uploads a recovery snapshot to the target node.
func (c *Client) InstallRejoin(ctx context.Context, a r.RecoveryAnchor, source string, b []byte) error {
	var out struct{}
	return c.recoveryRequest(ctx, "POST", "/rejoin-install", recoveryInstall{a, source, b}, &out)
}

// ActivateRejoin activates the target's completed rejoin operation.
func (c *Client) ActivateRejoin(ctx context.Context, op string, epoch, commit uint64, digest string) error {
	var out struct{}
	return c.recoveryRequest(ctx, "POST", "/rejoin-activate", recoveryActivate{op, epoch, commit, digest}, &out)
}
