// Package topologyhttp serves read-only runtime metadata. Management writes
// remain with the application's single active TopologyStore owner.
package topologyhttp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"dbplan/cluster"
)

type reply struct {
	Version  int
	Topology cluster.Topology
	Error    string
}

func NewHandler(provider cluster.TopologyProvider) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != "GET" {
			w.WriteHeader(405)
			return
		}
		out := reply{Version: 1}
		var err error
		if provider == nil {
			err = fmt.Errorf("topology provider required")
		} else {
			out.Topology, err = provider.Snapshot(r.Context())
			if err == nil {
				err = cluster.ValidateTopology(out.Topology)
			}
		}
		if err != nil {
			out.Error = err.Error()
			w.WriteHeader(503)
		}
		_ = json.NewEncoder(w).Encode(out)
	})
}

type ClientOptions struct {
	URL  string
	HTTP *http.Client
}
type Client struct{ options ClientOptions }

func NewClient(o ClientOptions) *Client {
	if o.HTTP == nil {
		o.HTTP = &http.Client{Timeout: 3 * time.Second}
	}
	return &Client{options: o}
}
func (c *Client) Snapshot(ctx context.Context) (cluster.Topology, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", strings.TrimRight(c.options.URL, "/"), nil)
	if err != nil {
		return cluster.Topology{}, err
	}
	r, err := c.options.HTTP.Do(req)
	if err != nil {
		return cluster.Topology{}, err
	}
	defer r.Body.Close()
	var out reply
	if err = json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&out); err != nil {
		return out.Topology, err
	}
	if r.StatusCode != 200 || out.Error != "" || out.Version != 1 {
		return out.Topology, fmt.Errorf("topology unavailable: %s (HTTP %d)", out.Error, r.StatusCode)
	}
	return out.Topology, cluster.ValidateTopology(out.Topology)
}
