package transport

import (
	"context"

	core "dbplan/framework/api"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

type rejoinInstall struct {
	Anchor replication.RecoveryAnchor
	Source string
	Image  []byte
}
type rejoinActivate struct {
	Operation        string
	Epoch, Committed uint64
	Digest           string
}

func (c *Client) RejoinAnchor(ctx context.Context) (replication.RecoveryAnchor, error) {
	var out replication.RecoveryAnchor
	if len(c.options.URLs) != 1 {
		return out, core.E(core.Invalid, "one endpoint required")
	}
	err := c.request(ctx, c.options.URLs[0], "GET", "/rejoin-anchor", nil, &out)
	return out, err
}
func (c *Client) RecoverySnapshot(ctx context.Context, a replication.RecoveryAnchor) ([]byte, error) {
	var out []byte
	if len(c.options.URLs) != 1 {
		return nil, core.E(core.Invalid, "one endpoint required")
	}
	err := c.request(ctx, c.options.URLs[0], "POST", "/recovery-snapshot", a, &out)
	return out, err
}
func (c *Client) InstallRejoin(ctx context.Context, a replication.RecoveryAnchor, source string, b []byte) error {
	return c.admin(ctx, "/rejoin-install", rejoinInstall{a, source, b})
}
func (c *Client) ActivateRejoin(ctx context.Context, op string, epoch, commit uint64, digest string) error {
	return c.admin(ctx, "/rejoin-activate", rejoinActivate{op, epoch, commit, digest})
}

func (c *Client) ReleaseSwitch(ctx context.Context, t rivulet.SwitchTicket) error {
	return c.admin(ctx, "/switch-release", t)
}
