package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/koleter/rivulet"
	"io"
	"net/http"
	"strings"
)

type Endpoint struct{ URL, Token string }
type Client struct {
	Nodes map[string]Endpoint
	HTTP  *http.Client
}

func (c *Client) call(ctx context.Context, node, action, instance string) (Status, error) {
	if err := rivulet.CheckOwnership(ctx); err != nil {
		return Status{}, err
	}
	endpoint, ok := c.Nodes[node]
	if !ok {
		return Status{}, fmt.Errorf("no agent for node")
	}
	b, _ := json.Marshal(struct{ Node, Instance string }{node, instance})
	req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(endpoint.URL, "/")+"/v1/"+action, bytes.NewReader(b))
	if err != nil {
		return Status{}, err
	}
	req.Header.Set("Authorization", "Bearer "+endpoint.Token)
	if token := rivulet.Token(ctx); token.Generation > 0 {
		b, _ := json.Marshal(token)
		req.Header.Set("X-DBPlan-Management", string(b))
	}
	client := c.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	res, err := client.Do(req)
	if err != nil {
		return Status{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return Status{}, fmt.Errorf("agent HTTP %d", res.StatusCode)
	}
	var s Status
	err = json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&s)
	if err == nil && s.Node != node {
		err = fmt.Errorf("agent returned wrong node")
	}
	return s, err
}
func (c *Client) Status(ctx context.Context, node string) (Status, error) {
	return c.call(ctx, node, "status", "")
}
func (c *Client) Start(ctx context.Context, node string) error {
	_, err := c.call(ctx, node, "start", "")
	return err
}
func (c *Client) Fence(ctx context.Context, node string, epoch uint64) error {
	s, err := c.Status(ctx, node)
	if err != nil {
		return err
	}
	if s.State == "stopped" {
		return nil
	}
	if s.State != "running" {
		return fmt.Errorf("agent instance not fenceable")
	}
	stopped, err := c.call(ctx, node, "stop", s.Instance)
	if err == nil && stopped.State != "stopped" {
		err = fmt.Errorf("fencing did not stop instance")
	}
	return err
}

// Stop is useful for controlled maintenance and debugging. It retains the same
// instance precondition as fencing; callers must first observe Status.
func (c *Client) Stop(ctx context.Context, node, instance string) (Status, error) {
	return c.call(ctx, node, "stop", instance)
}
